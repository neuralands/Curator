# SPDX-License-Identifier: Apache-2.0
"""Complete L0-L2 label, cohort, locator and lineage checks with bounded memory."""

from __future__ import annotations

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

LOCATOR_WRITE_ROWS = 1024
LOCATOR_MATCH_ROWS = 256
EDGE_WRITE_ROWS = 4096
LAYOUT_FIELDS = frozenset({"trace_normalize_partition", "trace_normalize_row_index", "trace_normalize_layout_sha256"})
STABLE_FIELDS = (
    (PROTECTED_COLUMNS - {"level"}) | BASE_LABEL_FIELDS - {"level"} | {"source_payload_json", "text"} | LAYOUT_FIELDS
)


def channel_rows(
    snapshot: Snapshot,
    folder: Path,
    channel: str = "data",
    *,
    columns: list[str] | set[str] | tuple[str, ...] | None = None,
) -> Iterator[dict]:
    for path in sorted((folder / channel).glob("*.parquet")):
        with pq.ParquetFile(path) as parquet:
            selected = None
            if columns is not None:
                names = parquet.schema_arrow.names
                wanted = set(columns)
                require(len(set(names)) == len(names), f"Ambiguous physical columns in {channel}/{path.name}")
                if parquet.metadata.num_rows:
                    require(
                        wanted.issubset(names),
                        f"Missing required columns in {channel}/{path.name}: {sorted(wanted - set(names))}",
                    )
                selected = [name for name in names if name in wanted]
            for batch in snapshot.store.iter_batches(parquet, selected):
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
        self.pending = []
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
        self.pending.append((*key, digest(locator)))
        if len(self.pending) >= LOCATOR_WRITE_ROWS:
            self.flush()

    def flush(self) -> None:
        self.index.connection.executemany("INSERT OR IGNORE INTO locators VALUES (?,?,?,?,0)", self.pending)
        self.pending.clear()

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

        self.flush()
        db = self.index.connection
        for key, (ref, entry, policy) in self.files.items():
            count = 0
            matched = []

            # Keep the same replay policy for compressed streams and archives.
            # Bind distinct bounded groups without issuing one query per record.
            def mark(positions: list[str], subject: tuple = key) -> None:
                if not positions:
                    return
                slots = ",".join("?" for _ in positions)
                db.execute(
                    f"UPDATE locators SET found=1 WHERE source=? AND file_order=? AND policy=? AND locator IN ({slots})",  # noqa: S608 - only bound parameter placeholders
                    (*subject, *positions),
                )
                positions.clear()

            for locator, _, _ in read_raw_records(
                self.snapshot.store.root / ref.relative_path,
                [entry],
                source={"source_id": "verification", **({"reader": policy} if policy else {})},
                options=options,
                extract=False,
            ):
                matched.append(digest(locator))
                if len(matched) >= LOCATOR_MATCH_ROWS:
                    mark(matched)
                count += 1
            mark(matched)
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
    from curator_pretrain.core.boundaries import _checked_origins

    yield from _checked_origins(snapshot, rows, proofs, allow_blank=allow_blank, locator_check=verifier.add)


def _selection(
    index: EvidenceIndex,
    snapshot: Snapshot,
    folder: Path,
    parent: ArtifactRef,
    prefix: str,
    *,
    l2: bool = False,
    ordered: bool = False,
    reuse_current: bool = False,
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
    fields = STABLE_FIELDS - LAYOUT_FIELDS if ordered else STABLE_FIELDS
    source_labels = prefix + "source_labels"

    def parent_records():
        for row in snapshot.store.iter_rows(parent):
            identity = row["trace_record_id"]
            yield source, identity, row_fingerprint({k: row.get(k) for k in fields}), retained(row)
            yield source_labels, identity, row_fingerprint({k: row.get(k) for k in BASE_LABEL_FIELDS}), None

    def decision_flag(row: dict) -> int:
        require(
            row.get("parent_artifact_id") == parent.artifact_id
            and row.get("parent_manifest_sha256") == parent.manifest_sha256
            and row.get("decision") in {"keep", "reject"}
            and bool(row.get("reason_code")),
            "Decisions require the exact parent manifest, a valid outcome and a reason",
        )
        return int(row["decision"] == "keep")

    index.add_cohorts(parent_records())
    if reuse_current and folder == snapshot.work and fields == STABLE_FIELDS:
        kept, rejected = "current:data", "current:rejected"
    else:
        _indexed(index, kept, channel_rows(snapshot, folder), fields)
        _indexed(index, rejected, channel_rows(snapshot, folder, "rejected"), fields)
    _indexed(index, decisions, channel_rows(snapshot, folder, "decisions"), BASE_LABEL_FIELDS, flag=decision_flag)
    require(
        index.count(kept) + index.count(rejected) == index.count(source)
        and not index.mismatch(kept, source)
        and not index.mismatch(rejected, source)
        and not index.mismatch(source, kept, flag=1)
        and not index.mismatch(source, rejected, flag=0)
        and index.equal(decisions, source_labels),
        "Selection must retain/reject/decide the complete frozen cohort and preserve its parent labels",
    )
    mismatch = index.connection.execute(
        "SELECT 1 FROM records s JOIN records d ON d.cohort=? AND s.identity=d.identity "
        "WHERE s.cohort=? AND s.flag IS NOT d.flag LIMIT 1",
        (decisions, source),
    ).fetchone()
    require(mismatch is None, "Decision outcome disagrees with the retained/rejected record")


def _lineage(snapshot: Snapshot, index: EvidenceIndex) -> None:
    parents = {ref.artifact_id: ref for ref in snapshot.application.inputs}
    identity_columns = ["trace_record_id", "trace_source_snapshot_id"]
    for channel in ("data", "rejected", "errors", "decisions"):
        index.add(
            "emitted",
            (
                (channel + "\0" + row["trace_record_id"], row["trace_source_snapshot_id"], None)
                for row in channel_rows(snapshot, snapshot.work, channel, columns=identity_columns)
            ),
        )
    parent_metadata = {}
    # Buffer only the narrow edge keys. Join parent identities in batches instead
    # of doing a SELECT for each emitted row, preserving (role, ID) uniqueness.
    db = index.connection
    db.execute(
        "CREATE TEMP TABLE edge_keys(output_id TEXT PRIMARY KEY,parent TEXT,identity TEXT,origin TEXT) WITHOUT ROWID"
    )
    pending = []
    for edge in channel_rows(snapshot, snapshot.work, "lineage"):
        parent = parents.get(edge.get("input_artifact_id"))
        require(
            parent is not None
            and edge.get("output_artifact_id") == snapshot.application.artifact_id
            and edge.get("application_id") == snapshot.application.application_id
            and edge.get("input_manifest_sha256") == parent.manifest_sha256
            and edge.get("input_record_id") == edge.get("output_record_id")
            and edge.get("relation") != "route_variant",
            "One-to-one lineage must bind the actual producer, record and frozen parent manifest",
        )
        if parent.artifact_id not in parent_metadata:
            manifest = snapshot.store.verify(parent)
            if manifest["metadata"]["level"] != "L0":
                index.add(
                    "parent:" + parent.artifact_id,
                    (
                        (row["trace_record_id"], row["trace_source_snapshot_id"], None)
                        for row in snapshot.store.iter_rows(parent, columns=identity_columns)
                    ),
                )
            parent_metadata[parent.artifact_id] = manifest["metadata"]
        meta = parent_metadata[parent.artifact_id]
        output = str(edge.get("output_role")) + "\0" + edge["output_record_id"]
        pending.append(
            (
                output,
                "parent:" + parent.artifact_id,
                edge["input_record_id"],
                meta["source_snapshot_id"] if meta["level"] == "L0" else None,
            )
        )
        if len(pending) >= EDGE_WRITE_ROWS:
            db.executemany("INSERT INTO edge_keys VALUES(?,?,?,?)", pending)
            pending.clear()
    db.executemany("INSERT INTO edge_keys VALUES(?,?,?,?)", pending)
    db.execute(
        "INSERT INTO records SELECT 'edges',e.output_id,coalesce(e.origin,p.row_hash),NULL FROM edge_keys e "
        "LEFT JOIN records p ON e.parent=p.cohort AND e.identity=p.identity "
        "WHERE e.origin IS NOT NULL OR p.identity IS NOT NULL"
    )
    require(
        index.count("edges") == db.execute("SELECT count(*) FROM edge_keys").fetchone()[0],
        "Lineage points to a record absent from its declared parent",
    )
    db.execute("DROP TABLE edge_keys")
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
                expected = domain["recipe"]
                if row.get("primary_domain") and row.get("trace_l0_certificate_sha256"):
                    expected = metadata["l1_plan"]["contract"]["record_recipes"][row["processing_domain"]]
                require(
                    row.get("processing_domain") == expected.get("name", row["processing_domain"])
                    and row.get("trace_domain_recipe_sha256") == expected["sha256"],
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
        if metadata.get("l1_plan"):
            _source_decisions(snapshot, index, raw[0], metadata)
        return None
    role = metadata.get("processing_role")
    if role == "decontamination_detection" and "gpu_eval_material_parent" in snapshot.application.parameters:
        params = snapshot.application.parameters
        origin = params["gpu_eval_material_parent"]
        key = params["gpu_eval_material_key"]
        require(
            metadata.get("gpu_eval_material_key") == key
            and metadata.get("gpu_eval_material_origin") == origin
            and (
                origin is None
                or any(
                    ref.to_dict() == origin and manifest["metadata"].get("gpu_eval_material_key") == key
                    for ref, manifest in parents
                )
            ),
            "Reused GPU eval and DF files must bind their producing manifest and identical material key",
        )
    if role == "independent_decision_detection":
        params = snapshot.application.parameters
        require(
            snapshot.application.operation == "nemo_independent_decision_attributes"
            and metadata.get("diagnostic_only") is True
            and metadata.get("eligible_for_training") is False
            and {r.artifact_id for r, _ in parents[1:]}
            == {params["comparison_pool"]["artifact_id"], *(v[2]["artifact_id"] for v in params["branches"])},
            "Independent decisions must bind every consumed comparison and detection proof",
        )
    primary = parents[:1] if role in {"decontamination_detection", "independent_decision_detection"} else parents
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
            channel_rows(snapshot, snapshot.work, "decisions", columns={"trace_record_id"}),
            frozenset(),
        )
        require(
            index.equal("input_cohort", "decision_ids", compare_hash=False),
            "The decision table must cover the entire input cohort",
        )
        refs = {ref.artifact_id: ref for ref, _ in primary}
        for row in channel_rows(
            snapshot,
            snapshot.work,
            "decisions",
            columns=("parent_artifact_id", "parent_manifest_sha256", "decision", "reason_code"),
        ):
            parent = refs.get(row.get("parent_artifact_id"))
            require(
                parent is not None
                and row.get("parent_manifest_sha256") == parent.manifest_sha256
                and row.get("decision") in {"keep", "reject"}
                and bool(row.get("reason_code")),
                "Every decision must identify its frozen parent and explicit outcome/reason",
            )

    if (
        role == "record_map"
        and len(primary) == 1
        and primary[0][1]["metadata"].get("level") == "L1"
        and primary[0][1]["metadata"].get("artifact_kind", "corpus") == "corpus"
        and index.count("current:rejected") == 0
    ):
        return primary[0][0], fields
    return None


def _source_decisions(snapshot: Snapshot, index: EvidenceIndex, raw: ArtifactRef, metadata: dict) -> None:
    require(snapshot.application.parameters.get("l1_plan") == metadata["l1_plan"], "L1 plan changed at publication")
    for channel, outcome in (("data", "keep"), ("rejected", "reject")):
        for row in channel_rows(snapshot, snapshot.work, channel):
            reason = row.get("reason_code") or (row.get("trace_rule_decision") or {}).get(
                "reason_code", "source_record_accepted"
            )
            index.add("raw_subjects", [(row["trace_record_id"], digest([outcome, reason]), None)])
    for row in channel_rows(snapshot, snapshot.work, "decisions"):
        require(
            row.get("parent_artifact_id") == raw.artifact_id
            and row.get("parent_manifest_sha256") == raw.manifest_sha256,
            "A source decision must identify the consumed L0",
        )
        require(not row.get("trace_route_variant"), "needs_review: obsolete primary-domain variant")
        index.add("raw_decisions", [(row["trace_record_id"], digest([row["decision"], row["reason_code"]]), None)])
    require(
        index.count("raw_decisions") == metadata["input_records"],
        "Every original subject must have exactly one decision",
    )
    require(index.equal("raw_decisions", "raw_subjects"), "Every source input requires exactly one matching decision")


def _ordered_source(snapshot: Snapshot, metadata: dict, proofs: dict) -> None:
    from curator_pretrain.registry.l1_plan import require_ordered_source

    plan = require_ordered_source({"metadata": metadata}, df_only=metadata["l1_usage"] == "df_only")
    parent = proofs[metadata["normalization_parent_artifact_id"]][1]
    duplicates = 0
    if plan["contract"]["normalize"]["dedup_mode"] == "exact":
        if metadata.get("source_local_selection") == "fused":
            duplicates = snapshot.counts["rejected"]
            marked = parent
            require(
                metadata["selection_parent_artifact_id"] == marked["artifact_id"],
                "Fused selection must bind the source Exact marks",
            )
        else:
            duplicates = parent["counts"]["rejected"]
            marked = proofs[parent["metadata"]["selection_parent_artifact_id"]][1]
        require(
            marked["metadata"].get("processing_role") == "exact_detection" and len(marked["inputs"]) == 1,
            "Source Exact needs one complete marked source and a selected result",
        )
        parent = proofs[marked["inputs"][0]["artifact_id"]][1]
    if parent["metadata"].get("processing_role") == "source_exact_keys":
        origin = parent["metadata"].get("exact_keys_parent")
        require(
            parent["inputs"] == [origin] and parent["operation"]["name"].startswith("nemo_prepare_exact_keys"),
            "Source Exact keys must come from the native hash of the actual cleaned parent",
        )
        parent = proofs[origin["artifact_id"]][1]
    require(
        parent["metadata"].get("l1_plan") == plan
        and parent["metadata"].get("l1_usage") == metadata["l1_usage"]
        and parent["metadata"]["raw_parent_artifact_id"] == metadata["raw_parent_artifact_id"]
        and parent["counts"]["errors"] == 0
        and parent["metadata"]["input_records"] == metadata["input_records"]
        and parent["counts"]["decisions"]
        == metadata["input_records"]
        == snapshot.counts["data"] + parent["counts"]["rejected"] + duplicates,
        "Final L1 must balance its actual source, exclusions and Exact removals and retain the executed plan",
    )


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
                for row in channel_rows(snapshot, snapshot.work, channel, columns={"level"})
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


def _matches_view(row: dict, metadata: dict) -> bool:
    from curator_pretrain.orchestration.domain_views import matches_domains

    mode = metadata.get("view_mode", "routes")
    if mode == "comparison_role":
        return matches_domains(row["trace_comparison_role"], set(metadata["view_domains"]), mode)
    value = (
        row["trace_exact_protection_domains"]
        if mode == "protection"
        else row.get("trace_processing_routes") or row.get("primary_domain") or row["processing_domain"]
    )
    return matches_domains(value, set(metadata["view_domains"]), mode)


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
                        _matches_view(row, metadata)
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
        map_proof = _input_cohort(snapshot, metadata, index)
        _evidence_levels(snapshot, metadata)
        if role == "record_map":
            require(
                metadata.get("selection_status") == "pending",
                "An unselected map must retain its explicit pending state",
            )
            parent, _ = _consumed(proofs, metadata.get("map_parent_artifact_id"), "A map must consume its real parent")
            fields = (PROTECTED_COLUMNS - {"trace_content_hash", "level"}) | (
                STABLE_FIELDS - {"text", "id", "trace_content_hash", "level"}
            )
            if snapshot.application.operation.startswith("nemo_domain_routes"):
                fields -= {"processing_domain", "trace_active_domain_recipe_sha256"}
            if map_proof != (parent, fields):
                _indexed(index, "map_current", channel_rows(snapshot, snapshot.work), fields)
                _indexed(index, "map_parent", snapshot.store.iter_rows(parent), fields)
                require(
                    index.equal("map_current", "map_parent"),
                    "A map cannot drop records or change source labels/lineage",
                )
        if role == "normalization_order":
            require(
                metadata.get("source_local_exact_status") in {"completed", "disabled_by_profile"},
                "The normalized view must complete its declared source-local exact policy",
            )
            parent, _ = _consumed(
                proofs, metadata.get("normalization_parent_artifact_id"), "Ordering must consume its actual parent"
            )
            require(parent in snapshot.application.inputs, "A record map must directly consume its declared parent")
            before_order = snapshot.store.iter_rows(parent)
            if metadata.get("source_local_selection") == "fused":
                before_order = (row for row in before_order if row["trace_clean_keep"] is True)
            _indexed(index, "order_parent", before_order, STABLE_FIELDS - LAYOUT_FIELDS)
            _indexed(index, "order_current", channel_rows(snapshot, snapshot.work), STABLE_FIELDS - LAYOUT_FIELDS)
            require(index.equal("order_current", "order_parent"), "Ordering changed the normalized cohort")
            _normalization_layout(snapshot, metadata, proofs)
            if metadata.get("l1_plan"):
                _ordered_source(snapshot, metadata, proofs)
        if metadata.get("selection_parent_artifact_id"):
            parent, _ = _consumed(
                proofs, metadata["selection_parent_artifact_id"], "Selection must consume its actual marked parent"
            )
            require(
                parent in snapshot.application.inputs, "Selection must directly consume its declared marked parent"
            )
            _selection(
                index,
                snapshot,
                snapshot.work,
                parent,
                "selection:",
                l2=metadata["level"] == "L2",
                ordered=role == "normalization_order" and metadata.get("source_local_selection") == "fused",
                reuse_current=True,
            )
        if metadata["level"] == "L2":
            marked, selected, decon = _l2_dependencies(snapshot, metadata, proofs)
            selection_manifest = proofs[selected.artifact_id][1]
            selected_full = selected
            if selection_manifest["metadata"].get("view_mode") == "protection":
                selected_full = ArtifactRef(**selection_manifest["inputs"][0])
            _selection(index, snapshot, snapshot.store.root / selected_full.relative_path, marked, "dedup:")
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
        routes = (
            row.get("primary_domain")
            if row.get("trace_l0_certificate_sha256")
            else [frozen["source_routes"].get(row["trace_source_id"])]
        )
        require(
            isinstance(routes, list) and len(routes) == 1 and not row.get("trace_route_variant"),
            "needs_review: expected one certified record route",
        )
        domain = routes[0]
        require(
            domain is not None
            and row.get("trace_processing_routes", routes) == routes
            and row.get("processing_domain") == domain
            and row.get("trace_active_domain_recipe_sha256") == frozen["recipes"][domain]["sha256"],
            "Derived route/recipe label does not match its source assignment",
        )
