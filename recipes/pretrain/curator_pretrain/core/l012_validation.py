# SPDX-License-Identifier: Apache-2.0
"""Complete L0-L2 label, cohort, locator and lineage checks with bounded memory."""

from __future__ import annotations

from itertools import islice
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef, digest
from curator_pretrain.core.handoffs import row_fingerprint
from curator_pretrain.core.labels import BASE_LABEL_FIELDS
from curator_pretrain.core.record_index import EvidenceIndex
from curator_pretrain.core.reports import require
from curator_pretrain.infra.artifact_io import io_parameters

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from pathlib import Path

    from curator_pretrain.core.artifacts import Snapshot

LAYOUT_FIELDS = frozenset({"trace_normalize_partition", "trace_normalize_row_index", "trace_normalize_layout_sha256"})
STABLE_FIELDS = (
    (PROTECTED_COLUMNS - {"level"}) | BASE_LABEL_FIELDS - {"level"} | {"source_payload_json", "text"} | LAYOUT_FIELDS
)


def channel_rows(
    snapshot: Snapshot, folder: Path, channel: str = "data", *, columns: frozenset[str] | None = None
) -> Iterator[dict]:
    for path in sorted((folder / channel).glob("*.parquet")):
        with pq.ParquetFile(path) as parquet:
            selected = (
                [name for name in parquet.schema_arrow.names if name in columns] if columns is not None else None
            )
            for batch in parquet.iter_batches(
                columns=selected, batch_size=io_parameters(snapshot)["parquet_batch_rows"], use_threads=False
            ):
                yield from batch.to_pylist()


def _indexed(
    index: EvidenceIndex,
    name: str,
    rows: Iterable[dict],
    fields: set[str] | frozenset[str] = STABLE_FIELDS,
    *,
    flag: Callable | None = None,
) -> None:
    index.add(
        name,
        (
            (
                row["trace_record_id"],
                row_fingerprint({key: row.get(key) for key in fields}),
                flag(row) if flag else None,
            )
            for row in rows
        ),
    )


class LocatorVerifier:
    def __init__(self, snapshot: Snapshot, index: EvidenceIndex):
        self.snapshot, self.index = snapshot, index
        self.files = {}
        index.connection.execute(
            "CREATE TABLE locators (source TEXT, file_order INTEGER, policy TEXT, locator TEXT, found INTEGER, PRIMARY KEY(source,file_order,policy,locator)) WITHOUT ROWID"
        )

    def add(self, ref: ArtifactRef, _origin: dict, locator: dict, entry: dict, policies: dict, row: dict) -> None:
        policy_hash = row.get("trace_reader_policy_sha256")
        require(
            policy_hash in policies and locator.get("reader_policy_sha256", policy_hash) == policy_hash,
            "Record locator and reader labels must consume the same frozen source reader policy",
        )
        key = ref.artifact_id, entry["file_order"], policy_hash
        self.files[key] = ref, entry, policies.get(policy_hash)
        self.index.connection.execute("INSERT OR IGNORE INTO locators VALUES (?,?,?,?,0)", (*key, digest(locator)))

    def verify(self, *, full_raw_cohort: bool = False) -> None:
        from curator_pretrain.infra.partitioned import partitioned_settings
        from curator_pretrain.stages.s01_normalize.source_adapter import read_raw_records
        from curator_pretrain.stages.s01_normalize.source_readers import ReaderOptions

        config = self.snapshot.store.run_info(self.snapshot.application.pipeline_run_id)["config"]
        options = ReaderOptions(
            temp_root=self.snapshot.work.parent / "locator-replay",
            batch_rows=io_parameters(self.snapshot)["parquet_batch_rows"],
            batch_decoded_bytes=partitioned_settings(config.get("execution", {}))["batch_decoded_bytes"],
            use_threads=config.get("execution", {}).get("arrow_use_threads", False),
            enforce_file_budget=False,
        )

        for key, (ref, entry, policy) in self.files.items():
            count = 0
            for locator, _, _ in read_raw_records(
                self.snapshot.store.root / ref.relative_path,
                [entry],
                source={"source_id": "verification", **({"reader": policy} if policy else {})},
                options=options,
                extract=False,
            ):
                self.index.connection.execute(
                    "UPDATE locators SET found=1 WHERE source=? AND file_order=? AND policy=? AND locator=?",
                    (*key, digest(locator)),
                )
                count += 1
            if full_raw_cohort:
                expected = self.index.connection.execute(
                    "SELECT COUNT(*) FROM locators WHERE source=? AND file_order=? AND policy=?", key
                ).fetchone()[0]
                require(count == expected, "Normalization omitted records from its frozen raw input")
        require(
            self.index.connection.execute("SELECT 1 FROM locators WHERE found=0 LIMIT 1").fetchone() is None,
            "Record locators do not match actual sealed rows, byte offsets or archive members",
        )


def _origins(
    snapshot: Snapshot, rows: Iterable[dict], proofs: dict, verifier: LocatorVerifier, *, allow_blank: bool = False
) -> Iterator[dict]:
    from curator_pretrain.core.boundaries import _origins as check_origins

    iterator = iter(rows)
    while batch := list(islice(iterator, io_parameters(snapshot)["parquet_batch_rows"])):
        check_origins(snapshot, batch, proofs, allow_blank=allow_blank, locator_check=verifier.add)
        yield from batch


def _selection(  # noqa: PLR0913
    index: EvidenceIndex, snapshot: Snapshot, folder: Path, parent: ArtifactRef, prefix: str, *, l2: bool = False
) -> None:
    def retained(row: dict) -> int:
        if l2:
            result = row.get("trace_decon_result")
            require(
                isinstance(result, dict) and type(result.get("contaminated")) is bool,
                "Every deduplicated document needs a definite contamination decision",
            )
            keep = not result["contaminated"]
            require(row.get("trace_clean_keep") is keep, "Contamination and selection flags disagree")
        else:
            keep = row.get("trace_clean_keep")
            require(type(keep) is bool, "Selection requires an actual boolean detection decision")
        return int(keep)

    source, kept, rejected, decisions = (prefix + name for name in ("source", "kept", "rejected", "decisions"))
    parent_rows = iter(snapshot.store.iter_rows(parent))
    while batch := list(islice(parent_rows, io_parameters(snapshot)["parquet_batch_rows"])):
        _indexed(index, source, batch, flag=retained)
        _indexed(index, prefix + "source_labels", batch, BASE_LABEL_FIELDS)
    if folder == snapshot.work:
        kept, rejected = "current:data", "current:rejected"
    else:
        _indexed(index, kept, channel_rows(snapshot, folder))
        _indexed(index, rejected, channel_rows(snapshot, folder, "rejected"))
    _indexed(
        index,
        decisions,
        channel_rows(snapshot, folder, "decisions"),
        BASE_LABEL_FIELDS,
        flag=lambda row: int(row.get("decision") == "keep"),
    )
    require(
        index.count(kept) + index.count(rejected) == index.count(source)
        and not index.mismatch(kept, source)
        and not index.mismatch(rejected, source)
        and not index.mismatch(source, kept, flag=1)
        and not index.mismatch(source, rejected, flag=0)
        and index.equal(decisions, source, compare_hash=False),
        "Selection must retain/reject/decide the complete frozen cohort exactly once",
    )
    require(index.equal(decisions, prefix + "source_labels"), "Decision labels no longer match their parent records")
    for row in channel_rows(snapshot, folder, "decisions"):
        require(
            row.get("parent_artifact_id") == parent.artifact_id
            and row.get("parent_manifest_sha256") == parent.manifest_sha256
            and row.get("decision") in {"keep", "reject"}
            and bool(row.get("reason_code")),
            "Decisions require the exact parent manifest, a valid outcome and a reason",
        )
        require(
            index.contains(kept if row["decision"] == "keep" else rejected, row["trace_record_id"]),
            "Decision outcome disagrees with the retained/rejected record",
        )


def _lineage(snapshot: Snapshot, index: EvidenceIndex) -> None:
    parents = {ref.artifact_id: ref for ref in snapshot.application.inputs}
    identity_columns = frozenset({"trace_record_id", "trace_source_snapshot_id"})
    for channel in ("data", "rejected", "errors", "decisions"):
        index.add(
            "emitted",
            (
                (channel + "\0" + row["trace_record_id"], row["trace_source_snapshot_id"], None)
                for row in channel_rows(snapshot, snapshot.work, channel, columns=identity_columns)
            ),
        )
    parent_metadata = {}
    for edge in channel_rows(snapshot, snapshot.work, "lineage"):
        parent = parents.get(edge.get("input_artifact_id"))
        require(
            parent is not None
            and edge.get("output_artifact_id") == snapshot.application.artifact_id
            and edge.get("application_id") == snapshot.application.application_id
            and edge.get("input_manifest_sha256") == parent.manifest_sha256
            and edge.get("input_record_id") == edge.get("output_record_id"),
            "One-to-one lineage must bind the actual producer, record and frozen parent manifest",
        )
        if parent.artifact_id not in parent_metadata:
            manifest = snapshot.store.verify(parent)
            if manifest["metadata"]["level"] != "L0":
                index.add(
                    "parent:" + parent.artifact_id,
                    (
                        (row["trace_record_id"], row["trace_source_snapshot_id"], None)
                        for row in snapshot.store.iter_rows(parent, columns=sorted(identity_columns))
                    ),
                )
            parent_metadata[parent.artifact_id] = manifest["metadata"]
        if parent_metadata[parent.artifact_id]["level"] == "L0":
            origin = parent_metadata[parent.artifact_id]["source_snapshot_id"]
        else:
            match = index.connection.execute(
                "SELECT row_hash FROM records WHERE cohort=? AND identity=?",
                ("parent:" + parent.artifact_id, edge["input_record_id"]),
            ).fetchone()
            require(match is not None, "Lineage points to a record absent from its declared parent")
            origin = match[0]
        index.add("edges", [(str(edge.get("output_role")) + "\0" + edge["output_record_id"], origin, None)])
    require(
        index.equal("emitted", "edges"),
        "Every retained, rejected, error and decision record needs exactly one lineage edge",
    )


def _input_cohort(
    snapshot: Snapshot, metadata: dict, index: EvidenceIndex
) -> tuple[ArtifactRef, frozenset[str]] | None:
    parents = [(ref, snapshot.store.verify(ref)) for ref in snapshot.application.inputs]
    raw = [ref for ref, manifest in parents if manifest["metadata"].get("level") == "L0"]
    if raw:
        require(
            len(raw) == 1 and len(parents) == 1 and metadata.get("raw_parent_artifact_id") == raw[0].artifact_id,
            "L0 conversion must declare its actual raw parent and complete source cohort",
        )
        profile = snapshot.application.parameters.get("processing_profile")
        sublabel_policy = snapshot.application.parameters.get("sublabel_policy")
        require(
            isinstance(profile, dict) and metadata.get("processing_profile") == profile,
            "Normalization must bind its effective source profile",
        )
        for row in (
            row
            for channel in ("data", "rejected", "errors", "decisions")
            for row in channel_rows(snapshot, snapshot.work, channel)
        ):
            domain = snapshot.application.parameters.get("domain_execution")
            if domain is not None:
                require(
                    row.get("processing_domain") == domain["domain"]
                    and row.get("trace_domain_recipe_sha256") == domain["recipe"]["sha256"],
                    "Normalization Domain labels must match the executed frozen recipe",
                )
            if sublabel_policy is not None:
                from curator_pretrain.core.sublabel_contract import validate_sublabel_record

                validate_sublabel_record(row, sublabel_policy)
            require(
                row.get("trace_reader_policy_sha256") == digest(snapshot.application.parameters["reader"]),
                "Normalization reader label does not match its effective source parameters",
            )
            require(
                row.get("trace_processing_profile") == profile["name"]
                and row.get("trace_processing_profile_sha256") == profile["policy_sha256"]
                and row.get("trace_keep_fuzzy_duplicates") is profile["policy"]["dedup"]["keep_fuzzy_duplicates"],
                "Source policy/fuzzy retention labels do not match the actually consumed profile",
            )
        return None
    primary = parents[:1] if metadata.get("processing_role") == "decontamination_detection" else parents
    fields = (
        STABLE_FIELDS - {"text", "id", "trace_content_hash"}
        if metadata.get("processing_role") == "record_map"
        else STABLE_FIELDS
    )
    if metadata.get("processing_role") == "normalization_order":
        fields = fields - LAYOUT_FIELDS
    if snapshot.application.operation.startswith("nemo_domain_routes"):
        fields -= {"processing_domain", "trace_active_domain_recipe_sha256"}
    _indexed(
        index,
        "input_cohort",
        (
            row
            for ref, manifest in primary
            if manifest["metadata"].get("artifact_kind", "corpus") == "corpus"
            for row in snapshot.store.iter_rows(ref)
        ),
        fields,
    )
    _indexed(
        index,
        "output_cohort",
        (row for channel in ("data", "rejected") for row in channel_rows(snapshot, snapshot.work, channel)),
        fields,
    )
    require(
        index.equal("input_cohort", "output_cohort"),
        "A completed L1/L2 operation must account for its entire actual input; silent filtering or untracked rewriting is forbidden",
    )
    if any((snapshot.work / "decisions").glob("*.parquet")):
        _indexed(
            index,
            "decision_ids",
            channel_rows(snapshot, snapshot.work, "decisions", columns=frozenset({"trace_record_id"})),
            frozenset(),
        )
        require(
            index.equal("input_cohort", "decision_ids", compare_hash=False),
            "The decision table must cover the entire input cohort",
        )
        refs = {ref.artifact_id: ref for ref, _ in primary}
        for row in channel_rows(snapshot, snapshot.work, "decisions"):
            parent = refs.get(row.get("parent_artifact_id"))
            require(
                parent is not None
                and row.get("parent_manifest_sha256") == parent.manifest_sha256
                and row.get("decision") in {"keep", "reject"}
                and bool(row.get("reason_code")),
                "Every decision must identify its frozen parent and explicit outcome/reason",
            )
    # Only this case proves equality of data alone to the exact single map parent.
    if (
        metadata.get("processing_role") == "record_map"
        and len(parents) == 1
        and parents[0][1]["metadata"].get("level") == "L1"
        and parents[0][1]["metadata"].get("artifact_kind", "corpus") == "corpus"
        and not index.count("current:rejected")
    ):
        return parents[0][0], frozenset(fields)
    return None


def _validate_map(
    snapshot: Snapshot,
    metadata: dict,
    proofs: dict,
    index: EvidenceIndex,
    checked_map: tuple[ArtifactRef, frozenset[str]] | None,
) -> None:
    from curator_pretrain.core.boundaries import _consumed

    parent, _ = _consumed(proofs, metadata.get("map_parent_artifact_id"), "A map must consume its real parent")
    fields = (PROTECTED_COLUMNS - {"trace_content_hash", "level"}) | (
        STABLE_FIELDS - {"text", "id", "trace_content_hash", "level"}
    )
    if snapshot.application.operation.startswith("nemo_domain_routes"):
        fields -= {"processing_domain", "trace_active_domain_recipe_sha256"}
    if checked_map != (parent, fields):
        _indexed(index, "map_current", channel_rows(snapshot, snapshot.work), fields)
        _indexed(index, "map_parent", snapshot.store.iter_rows(parent), fields)
        require(index.equal("map_current", "map_parent"), "A map cannot drop records or change source labels/lineage")


def _evidence_levels(snapshot: Snapshot, metadata: dict) -> None:
    input_level = (
        "L0"
        if metadata.get("raw_parent_artifact_id") in {ref.artifact_id for ref in snapshot.application.inputs}
        else "L1"
    )
    for channel in ("rejected", "errors", "decisions"):
        require(
            all(
                row.get("level") == input_level
                for row in channel_rows(snapshot, snapshot.work, channel, columns=frozenset({"level"}))
            ),
            "Excluded records and decisions describe their input level, not the published output level",
        )


def _normalization_layout(snapshot: Snapshot, metadata: dict, proofs: dict) -> None:
    from curator_pretrain.core.normalization import content_partition, normalization_layout

    layout = metadata.get("normalization_layout")
    paths = sorted((snapshot.work / "data").glob("*.parquet"))
    if layout is None:
        require(len(paths) == 1, "Legacy bounded normalize must retain its one-partition contract")
    else:
        raw = [
            manifest["metadata"]
            for _, manifest in proofs.values()
            if manifest["metadata"].get("level") == "L0"
            and manifest["metadata"].get("source_snapshot_id") == layout.get("source_snapshot_id")
        ]
        require(len(raw) == 1, "Normalize layout must bind one consumed original source snapshot")
        require(
            layout == normalization_layout(raw[0], metadata["processing_profile"]),
            "Normalize layout changed its source bytes, policy or routing",
        )
        require(
            len(paths) == layout["partitions"],
            "Every planned logical partition needs a completed Parquet, including empty partitions",
        )
    for partition, path in enumerate(paths):
        previous, index = None, 0
        with pq.ParquetFile(path) as parquet:
            for batch in parquet.iter_batches(
                batch_size=io_parameters(snapshot)["parquet_batch_rows"], use_threads=False
            ):
                for row in batch.to_pylist():
                    current = row["id"], row["trace_record_id"]
                    require(
                        previous is None or previous <= current, "Normalized partition is not in content/trace order"
                    )
                    if layout is not None:
                        require(
                            content_partition(row["id"], layout["partitions"]) == partition
                            and row.get("trace_normalize_partition") == partition
                            and row.get("trace_normalize_row_index") == index
                            and row.get("trace_normalize_layout_sha256") == layout["layout_sha256"],
                            "Normalized record is in the wrong partition/row or belongs to another frozen layout",
                        )
                    previous, index = current, index + 1


def validate_l012(snapshot: Snapshot, metadata: dict, proofs: dict) -> None:
    from curator_pretrain.core.boundaries import _consumed, _l2_dependencies

    with EvidenceIndex(cache_kib=io_parameters(snapshot)["sqlite_cache_kib"]) as index:
        _domain_routing(snapshot)
        verifier = LocatorVerifier(snapshot, index)
        role = metadata.get("processing_role")
        if role == "corpus_view":
            from curator_pretrain.core.boundaries import _corpus_view_parent

            parent = _corpus_view_parent(snapshot, metadata, proofs)
            require(
                bool(metadata.get("view_domains")) or metadata.get("source_id") == metadata.get("view_source_id"),
                "A source view cannot change its declared source",
            )
            index.add(
                "view_parent",
                (
                    (row["trace_record_id"], row_fingerprint(row), None)
                    for row in snapshot.store.iter_rows(parent)
                    if (
                        row.get("processing_domain") in metadata["view_domains"]
                        if metadata.get("view_domains")
                        else row["trace_source_id"] == metadata["view_source_id"]
                    )
                ),
            )
            index.add(
                "view_current",
                (
                    (row["trace_record_id"], row_fingerprint(row), None)
                    for row in channel_rows(snapshot, snapshot.work)
                ),
            )
            require(
                index.equal("view_parent", "view_current"),
                "A source view must contain its exact complete parent-source cohort without changing rows",
            )
            _lineage(snapshot, index)
            return
        for channel in ("data", "rejected", "errors"):
            checked = _origins(
                snapshot,
                channel_rows(snapshot, snapshot.work, channel),
                proofs,
                verifier,
                allow_blank=channel != "data" or role == "record_map",
            )
            _indexed(index, "current:" + channel, checked)
        require(
            index.count("current:errors") == 0, "Parsing/construction errors cannot be published as completed L1/L2"
        )
        checked_map = _input_cohort(snapshot, metadata, index)
        _evidence_levels(snapshot, metadata)
        if role == "record_map":
            require(
                metadata.get("selection_status") == "pending",
                "An unselected map must retain its explicit pending state",
            )
            _validate_map(snapshot, metadata, proofs, index, checked_map)
        if role == "normalization_order":
            require(
                metadata.get("source_local_exact_status") in {"completed", "disabled_by_profile"},
                "The normalized view must complete its declared source-local exact policy",
            )
            parent, _ = _consumed(
                proofs, metadata.get("normalization_parent_artifact_id"), "Ordering must consume its actual parent"
            )
            require(parent in snapshot.application.inputs, "A record map must directly consume its declared parent")
            _indexed(index, "order_parent", snapshot.store.iter_rows(parent), STABLE_FIELDS - LAYOUT_FIELDS)
            _indexed(index, "order_current", channel_rows(snapshot, snapshot.work), STABLE_FIELDS - LAYOUT_FIELDS)
            require(index.equal("order_current", "order_parent"), "Ordering changed the normalized cohort")
            _normalization_layout(snapshot, metadata, proofs)
        if metadata.get("selection_parent_artifact_id"):
            parent, _ = _consumed(
                proofs, metadata["selection_parent_artifact_id"], "Selection must consume its actual marked parent"
            )
            require(
                parent in snapshot.application.inputs, "Selection must directly consume its declared marked parent"
            )
            _selection(index, snapshot, snapshot.work, parent, "selection:", l2=metadata["level"] == "L2")
        if metadata["level"] == "L2":
            marked, selected, decon = _l2_dependencies(snapshot, metadata, proofs)
            _selection(index, snapshot, snapshot.store.root / selected.relative_path, marked, "dedup:")
            _indexed(index, "decon", snapshot.store.iter_rows(decon))
            _indexed(index, "dedup", snapshot.store.iter_rows(selected))
            require(index.equal("decon", "dedup"), "Decontamination changed its frozen deduplicated input cohort")
            require(
                metadata.get("selection_parent_artifact_id") == decon.artifact_id,
                "L2 must select the consumed contamination result",
            )
        _lineage(snapshot, index)
        full_raw_cohort = metadata.get("raw_parent_artifact_id") in {
            ref.artifact_id for ref in snapshot.application.inputs
        }
        if full_raw_cohort:
            from curator_pretrain.stages.s01_normalize.source_readers import reader_policy

            raw, manifest = _consumed(
                proofs, metadata["raw_parent_artifact_id"], "Normalization must consume its exact raw parent"
            )
            policy = reader_policy(snapshot.application.parameters.get("reader"))
            for entry in manifest["metadata"]["files"]:
                policy_hash = digest(policy)
                verifier.files.setdefault(
                    (raw.artifact_id, entry["file_order"], policy_hash), (raw, entry, policy if policy_hash else None)
                )
        verifier.verify(full_raw_cohort=full_raw_cohort)


def _domain_routing(snapshot: Snapshot) -> None:
    if not snapshot.application.operation.startswith("nemo_domain_routes"):
        return
    frozen = snapshot.store.run_info(snapshot.application.pipeline_run_id)["config"].get("resolved_domain_plan")
    actual = snapshot.application.parameters.get("domain_plan")
    require(bool(frozen) and actual == frozen, "Routing must consume the exact frozen Domain assignment plan")
    for row in channel_rows(snapshot, snapshot.work):
        domain = frozen["source_routes"].get(row["trace_source_id"])
        require(
            domain is not None
            and row.get("processing_domain") == domain
            and row.get("trace_active_domain_recipe_sha256") == frozen["recipes"][domain]["sha256"],
            "Derived route/recipe label does not match its source assignment",
        )
