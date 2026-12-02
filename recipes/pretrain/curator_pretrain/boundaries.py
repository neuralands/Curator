# SPDX-License-Identifier: Apache-2.0
"""Layer publication requires consumed artifacts and complete record evidence."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from .contracts import PROTECTED_COLUMNS, ArtifactRef, assert_level, digest
from .dedup import content_id
from .quality import assign_buckets, ensemble_max_buckets
from .raw_formats import raw_layout
from .raw_objects import raw_file_path, validate_raw_objects
from .reports import domain_mapping, quality_policies, require, resolve_report
from .source_readers import read_records

if TYPE_CHECKING:
    from .artifacts import Snapshot

PUBLICATION_SCHEMA_VERSION = "1.1"
ORIGIN_FIELDS = frozenset(
    {"trace_source_locator", "trace_source_record_id", "trace_source_revision", "source_payload_json"}
)
L2_EVIDENCE_FIELDS = (
    "dedup_reference_pool_artifact_id",
    "dedup_evidence_artifact_id",
    "dedup_result_artifact_id",
    "decontamination_evidence_artifact_id",
    "evaluation_manifest_sha256",
)


def rows_in(snapshot: Snapshot, channel: str = "data") -> list[dict[str, Any]]:
    return [
        row
        for path in sorted((snapshot.work / channel).glob("*.parquet"))
        for row in pq.ParquetFile(path).read().to_pylist()
    ]


def _keyed(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    result = {row["trace_record_id"]: row for row in rows}
    require(len(result) == len(rows), "Published record IDs must be unique across every output shard")
    return result


def ancestors(snapshot: Snapshot) -> dict[str, tuple[ArtifactRef, dict[str, Any]]]:
    found = {}
    pending = list(snapshot.application.inputs)
    while pending:
        ref = pending.pop()
        if ref.artifact_id in found:
            continue
        manifest = snapshot.store.verify(ref)
        found[ref.artifact_id] = ref, manifest
        pending.extend(ArtifactRef(**value) for value in manifest["inputs"])
    return found


def _consumed(proofs: dict, identity: object, message: str) -> tuple[ArtifactRef, dict[str, Any]]:
    require(isinstance(identity, str) and identity in proofs, message)
    return proofs[identity]


def _same_records(actual: dict[str, dict[str, Any]], expected: dict[str, dict[str, Any]], fields: set[str]) -> None:
    require(set(actual) == set(expected), "Publication must account for the exact frozen input cohort")
    require(
        all(all(actual[key].get(field) == expected[key].get(field) for field in fields) for key in actual),
        "Publication changed input text, origin, score or domain without reprocessing its gates",
    )


def _raw(snapshot: Snapshot, metadata: dict[str, Any]) -> None:
    assert_level("L0", metadata.get("data_types", []))
    entries = metadata.get("files", [])
    require(
        bool(entries) and metadata.get("source_snapshot_id") and metadata.get("source_id"),
        "L0 needs its original file inventory and source snapshot identity",
    )
    require(
        metadata["source_snapshot_id"]
        == "snapshot_"
        + digest({"source": metadata["source_id"], "revision": metadata.get("revision"), "files": entries}),
        "Raw-source identity must bind the actual source version and original file inventory",
    )
    if metadata.get("raw_storage") is not None:
        validate_raw_objects(
            snapshot.work, metadata, authorized_roots=snapshot.application.parameters.get("raw_object_roots", [])
        )
        return
    expected = {f"{item['file_order']:06d}-{item['name']}": item for item in entries}
    actual = {
        path.relative_to(snapshot.work / "raw").as_posix(): path
        for path in (snapshot.work / "raw").rglob("*")
        if path.is_file()
    }
    require(set(actual) == set(expected), "L0 raw bytes do not cover the declared source inventory exactly")
    from .contracts import file_sha256

    require(
        all(
            path.stat().st_size == expected[name]["bytes"] and file_sha256(path) == expected[name]["sha256"]
            for name, path in actual.items()
        ),
        "L0 original bytes or checksums changed",
    )


def _raw_origins(proofs: dict) -> dict:
    raw = {
        manifest["metadata"].get("source_snapshot_id"): (ref, manifest["metadata"])
        for ref, manifest in proofs.values()
        if manifest["metadata"].get("level") == "L0"
    }
    require(bool(raw), "A corpus must consume a real raw-source ancestry even when its output is empty")
    require(
        all(
            manifest["metadata"].get("role", "training") == "training"
            for _, manifest in proofs.values()
            if manifest["metadata"].get("level") == "L0"
        ),
        "Protected evaluation inputs cannot be consumed by a training corpus",
    )
    return raw


def _reader_policies(snapshot: Snapshot, proofs: dict) -> dict:
    policies = {}
    for parameters in [
        snapshot.application.parameters,
        *(manifest["operation"]["effective_parameters"] for _, manifest in proofs.values()),
    ]:
        if isinstance(parameters.get("reader"), dict):
            policies[digest(parameters["reader"])] = parameters["reader"]
    return policies


def _replay_locators(snapshot: Snapshot, replay: dict) -> None:
    for raw_ref, entry, policy, wanted in replay.values():
        source = raw_file_path(snapshot.store.root / raw_ref.relative_path, entry)
        remaining = set(wanted)
        for locator, _, _ in read_records(
            source, entry, {"source_id": "verification", "reader": policy}, extract=False
        ):
            remaining.discard(digest(locator))
            if not remaining:
                break
        require(
            not remaining, "Extracted locators do not match actual sealed records, archive members or decoded offsets"
        )


def _origins(snapshot: Snapshot, rows: list[dict[str, Any]], proofs: dict, *, allow_blank: bool = False) -> None:
    raw = _raw_origins(proofs)
    file_indexes = {key: {item["file_order"]: item for item in origin["files"]} for key, (_, origin) in raw.items()}
    parquet_metadata = {}
    jsonl_locators = []
    replay = {}
    policies = _reader_policies(snapshot, proofs)
    for row in rows:
        require(
            {"trace_source_locator", "data_types", "language"} <= set(row),
            "Corpus labels need source locator, data_types and an explicit language (null if unknown)",
        )
        raw_ref, origin = raw.get(row["trace_source_snapshot_id"], (None, None))
        require(
            origin is not None and origin["source_id"] == row["trace_source_id"],
            "Every normalized record must trace to an actually consumed L0 source snapshot",
        )
        require(origin.get("role", "training") == "training", "Evaluation references cannot enter a training corpus")
        locator = json.loads(row["trace_source_locator"])
        files = file_indexes[row["trace_source_snapshot_id"]]
        require(
            isinstance(locator, dict)
            and locator.get("file_order") in files
            and locator.get("file") == files[locator["file_order"]]["name"],
            "Record locator does not refer to a file in its consumed L0 inventory",
        )
        entry = files[locator["file_order"]]
        if "reader_policy_sha256" in locator:
            policy_id = locator["reader_policy_sha256"]
            require(policy_id in policies, "An extracted record must consume the exact declared reader policy")
            key = raw_ref.artifact_id, entry["file_order"], policy_id
            replay.setdefault(key, [raw_ref, entry, policies[policy_id], {}])[3][digest(locator)] = locator
        elif raw_layout(entry["name"]) == ("jsonl", None):
            source = raw_file_path(snapshot.store.root / raw_ref.relative_path, entry, origin)
            index = locator.get("row_index")
            if type(index) is int and index >= 0:
                parquet_metadata.setdefault((source, "requested_lines"), set()).add(index)
            jsonl_locators.append((raw_ref, locator, entry))
        else:
            _locator_bounds(snapshot, raw_ref, locator, entry, parquet_metadata)
        require(
            row["trace_record_id"] == digest({"snapshot": row["trace_source_snapshot_id"], "locator": locator}),
            "Business record ID no longer matches its frozen raw-source locator",
        )
        assert_level(row["level"], row.get("data_types", []))
        if "text" in row:
            require(
                isinstance(row["text"], str)
                and (allow_blank or bool(row["text"].strip()))
                and content_id(row["text"]) == row["trace_content_hash"] == row.get("id"),
                "Text records need nonblank text and an XXH3 content hash of the actual saved text",
            )
    for raw_ref, locator, entry in jsonl_locators:
        _locator_bounds(snapshot, raw_ref, locator, entry, parquet_metadata)
    _replay_locators(snapshot, replay)


def _locator_bounds(
    snapshot: Snapshot, raw_ref: ArtifactRef, locator: dict[str, Any], entry: dict[str, Any], cache: dict
) -> None:
    key = (raw_ref.artifact_id, entry["file_order"], "raw_path")
    if key not in cache:
        cache[key] = raw_file_path(snapshot.store.root / raw_ref.relative_path, entry)
    source = cache[key]
    index = locator.get("row_index")
    require(
        isinstance(index, int) and not isinstance(index, bool) and index >= 0,
        "Source row index must be a nonnegative integer",
    )
    kind, codec = raw_layout(entry["name"])
    require(
        kind in {"parquet", "jsonl"} and codec is None,
        "Container/extracted records require a frozen reader policy and replay verification",
    )
    if kind == "parquet":
        if source not in cache:
            cache[source] = pq.ParquetFile(source).metadata
        metadata = cache[source]
        group = locator.get("row_group")
        require(
            isinstance(group, int) and not isinstance(group, bool) and 0 <= group < metadata.num_row_groups,
            "Source row group lies outside the actual L0 Parquet file",
        )
        require(index < metadata.row_group(group).num_rows, "Source row lies outside the actual L0 Parquet row group")
    else:
        offset = locator.get("byte_offset")
        require(
            isinstance(offset, int) and not isinstance(offset, bool) and 0 <= offset < entry["bytes"],
            "Source byte offset lies outside the actual L0 file",
        )
        key = (source, "jsonl_offsets")
        if key not in cache:
            wanted = cache[(source, "requested_lines")]
            offsets, position = {}, 0
            last = max(wanted)
            with source.open("rb") as stream:
                for row_index, line in enumerate(stream):
                    if row_index in wanted:
                        offsets[row_index] = position
                    position += len(line)
                    if row_index >= last:
                        break
            cache[key] = offsets
        require(
            index in cache[key] and cache[key][index] == offset,
            "Source JSONL locator must name the actual physical line and its byte start",
        )


def _selection(snapshot: Snapshot, selected: ArtifactRef, marked: ArtifactRef) -> None:
    source = _keyed(snapshot.store.read_rows(marked))
    output = _keyed(snapshot.store.read_rows(selected))
    excluded = _keyed(snapshot.store.read_rows(selected, "rejected"))
    decisions = _keyed(snapshot.store.read_rows(selected, "decisions"))
    require(
        set(output).isdisjoint(excluded)
        and set(output) | set(excluded) == set(source)
        and set(decisions) == set(source),
        "Dedup selection must retain/reject/decide every detected input exactly once",
    )
    require(
        set(output) == {key for key, row in source.items() if row.get("trace_clean_keep") is True},
        "Dedup selection is inconsistent with its actual detection evidence",
    )
    _same_records(
        output,
        {key: source[key] for key in output},
        (PROTECTED_COLUMNS - {"level"}) | ORIGIN_FIELDS | {"text", "data_types", "language"},
    )


def _l2(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    pool, pool_manifest = _consumed(
        proofs, metadata.get("dedup_reference_pool_artifact_id"), "L2 requires the consumed original reference Pool"
    )
    require(
        pool_manifest["metadata"].get("level") in {"L1", "L2"}, "Reference Pool must be unscored normalized/clean data"
    )
    marked, mark_manifest = _consumed(
        proofs, metadata.get("dedup_evidence_artifact_id"), "L2 requires its actual dedup detection artifact"
    )
    selected, selection_manifest = _consumed(
        proofs, metadata.get("dedup_result_artifact_id"), "L2 requires the actual selected dedup result"
    )
    decon, decon_manifest = _consumed(
        proofs, metadata.get("decontamination_evidence_artifact_id"), "L2 requires its actual decontamination artifact"
    )
    df_ids = decon_manifest["metadata"].get("df_normalized_source_artifact_ids")
    require(
        isinstance(df_ids, list)
        and bool(df_ids)
        and len(set(df_ids)) == len(df_ids)
        and df_ids == decon_manifest["operation"]["effective_parameters"].get("df_normalized_source_artifact_ids")
        and set(df_ids) <= {value["artifact_id"] for value in decon_manifest["inputs"]},
        "Marin DF must consume and identify its actual frozen normalized source views",
    )
    for identity in df_ids:
        _, df_manifest = _consumed(proofs, identity, "A normalized DF source was not consumed")
        require(
            df_manifest["metadata"].get("normalization_order_status") == "completed"
            and df_manifest["operation"]["name"].startswith(("nemo_normalization_order:", "normalize:")),
            "DF cannot use a post-cleaning or post-dedup substitute",
        )
    require(
        mark_manifest["metadata"].get("processing_role") == "dedup_detection"
        and mark_manifest["metadata"].get("dedup_reference_pool_artifact_id") == pool.artifact_id
        and selection_manifest["metadata"].get("dedup_evidence_artifact_id") == marked.artifact_id,
        "Dedup evidence and selected result do not describe this fixed reference Pool",
    )
    _selection(snapshot, selected, marked)
    require(
        selected.artifact_id in {value["artifact_id"] for value in decon_manifest["inputs"]}
        and decon_manifest["metadata"].get("processing_role") == "decontamination_detection"
        and decon_manifest["metadata"].get("evaluation_manifest_sha256") == metadata["evaluation_manifest_sha256"],
        "Decontamination must consume this dedup result and this sealed evaluation version",
    )
    from .eval_catalog import verify_frozen_eval

    evaluation = decon_manifest["operation"]["effective_parameters"].get("eval_manifest")
    frozen = snapshot.store.run_info(decon_manifest["pipeline_run_id"])["config"].get("frozen_policy_files", {})
    verify_frozen_eval(evaluation, snapshot.store.root / decon.relative_path, frozen)
    source = _keyed(snapshot.store.read_rows(decon))
    _same_records(
        source,
        _keyed(snapshot.store.read_rows(selected)),
        (PROTECTED_COLUMNS - {"level"}) | ORIGIN_FIELDS | {"text", "data_types", "language"},
    )
    require(
        all(
            isinstance(row.get("trace_decon_result"), dict)
            and isinstance(row["trace_decon_result"].get("contaminated"), bool)
            for row in source.values()
        ),
        "Every deduplicated document needs a definite contamination decision",
    )
    expected = {key: row for key, row in source.items() if not row["trace_decon_result"]["contaminated"]}
    _same_records(data, expected, (PROTECTED_COLUMNS - {"level"}) | ORIGIN_FIELDS | {"text", "data_types", "language"})
    rejected, decisions = _keyed(rows_in(snapshot, "rejected")), _keyed(rows_in(snapshot, "decisions"))
    require(
        set(rejected) == set(source) - set(data) and set(decisions) == set(source),
        "L2 must retain all contaminated records and a complete decision table",
    )


def _l3(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    base, base_manifest = _consumed(
        proofs, metadata.get("l2_parent_artifact_id"), "L3 requires its one frozen L2 cohort"
    )
    require(
        base_manifest["metadata"].get("level") == "L2"
        and base_manifest["metadata"].get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION,
        "L3 must consume L2 that passed the current publication gates",
    )
    require(
        all(metadata.get(field) == base_manifest["metadata"].get(field) for field in L2_EVIDENCE_FIELDS),
        "L3 must inherit the actual L2 dedup/reference/eval evidence",
    )
    quality, quality_manifest = _consumed(
        proofs, metadata.get("quality_attributes_artifact_id"), "L3 requires actual quality attributes"
    )
    domains, domain_manifest = _consumed(
        proofs, metadata.get("domain_attributes_artifact_id"), "L3 requires actual domain attributes"
    )
    for manifest, role, field in (
        (quality_manifest, "quality", "quality_policy_artifact_id"),
        (domain_manifest, "domains", "domain_mapping_artifact_id"),
    ):
        attr = manifest["metadata"]
        require(
            attr.get("artifact_kind") == "attributes"
            and attr.get("attribute_kind") == role
            and attr.get("processing_state") == "completed"
            and attr.get("l2_parent_artifact_id") == base.artifact_id
            and attr.get(field) == metadata.get(field),
            "L3 attributes are partial, mismatched, or from a different L2/policy",
        )
        require(
            metadata.get(field) in {value["artifact_id"] for value in manifest["inputs"]},
            "Attributes must consume their declared policy artifact",
        )
    policy_ref, _ = _consumed(proofs, metadata.get("quality_policy_artifact_id"), "L3 quality policy was not consumed")
    mapping_ref, _ = _consumed(
        proofs, metadata.get("domain_mapping_artifact_id"), "L3 domain mapping was not consumed"
    )
    policy_manifest, _ = resolve_report(snapshot.store, policy_ref.artifact_id, "quality_policy")
    mapping_manifest, mapping_rows = resolve_report(snapshot.store, mapping_ref.artifact_id, "domain_mapping")
    qrows = _keyed(snapshot.store.read_rows(quality, "attributes"))
    drows = _keyed(snapshot.store.read_rows(domains, "attributes"))
    original = _keyed(snapshot.store.read_rows(base))
    require(
        set(qrows) == set(drows) == set(original) == set(data),
        "Scoring and clustering must cover the same complete L2 cohort",
    )
    _same_records(data, original, (PROTECTED_COLUMNS - {"level"}) | ORIGIN_FIELDS | {"text", "data_types", "language"})
    identities = list(data)
    policies = quality_policies(policy_manifest["metadata"])
    require(
        all(
            isinstance(qrows[key].get(field), (int, float)) and not isinstance(qrows[key][field], bool)
            for key in identities
            for field, _ in policies
        ),
        "Each raw quality score must be a real number, not a boolean or parsed string",
    )
    buckets = [assign_buckets([qrows[key][field] for key in identities], policy) for field, policy in policies]
    expected_buckets = buckets[0] if len(buckets) == 1 else ensemble_max_buckets(buckets)
    mapping = domain_mapping(mapping_manifest["metadata"], mapping_rows)
    for key, bucket in zip(identities, expected_buckets, strict=True):
        require(
            qrows[key].get("quality_bucket") == bucket == data[key].get("quality_bucket"),
            "Quality bucket differs from its frozen percentile policy",
        )
        cluster = drows[key].get("cluster_id")
        require(
            isinstance(cluster, int)
            and not isinstance(cluster, bool)
            and cluster in mapping
            and drows[key].get("domain_id") == mapping[cluster] == data[key].get("domain_id"),
            "Domain label is outside or inconsistent with the frozen twenty-domain mapping",
        )
        require(
            isinstance(data[key].get("cluster_id"), int)
            and not isinstance(data[key]["cluster_id"], bool)
            and data[key]["cluster_id"] == cluster,
            "L3 must retain its integer fine-cluster label as well as its domain",
        )
        require(
            all(field in data[key] and data[key][field] == qrows[key][field] for field, _ in policies),
            "L3 must retain every actual scorer's raw score unchanged",
        )


def _l4(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    parent, parent_manifest = _consumed(
        proofs, metadata.get("l3_parent_artifact_id"), "L4 requires the actual evaluated L3 corpus"
    )
    require(
        parent_manifest["metadata"].get("level") == "L3"
        and parent_manifest["metadata"].get("representation", "text") == "text"
        and parent_manifest["metadata"].get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION,
        "Specialized promotion consumes a fully published L3 text cohort",
    )
    report, _ = _consumed(
        proofs,
        metadata.get("specialized_validation_artifact_id"),
        "L4 requires the consumed specialized validation result",
    )
    report_manifest, _ = resolve_report(snapshot.store, report.artifact_id, "validation_result")
    accepted = report_manifest["metadata"]
    require(
        accepted.get("validation_kind") == "specialized_data"
        and accepted.get("validation_status") == "passed"
        and parent.artifact_id in accepted.get("subject_artifact_ids", [])
        and accepted.get("evaluation_manifest_sha256") == metadata.get("evaluation_manifest_sha256"),
        "L4 report has not passed, or evaluates a different corpus/eval version",
    )
    original = _keyed(snapshot.store.read_rows(parent))
    for field in (
        "quality_policy_artifact_id",
        "domain_mapping_artifact_id",
        "quality_attributes_artifact_id",
        "domain_attributes_artifact_id",
        "l2_parent_artifact_id",
        "dedup_reference_pool_artifact_id",
        "dedup_evidence_artifact_id",
        "dedup_result_artifact_id",
        "decontamination_evidence_artifact_id",
        "evaluation_manifest_sha256",
    ):
        require(
            metadata.get(field) == parent_manifest["metadata"].get(field),
            "L4 promotion must inherit the evaluated L3 processing evidence",
        )
    policy, _ = resolve_report(snapshot.store, metadata["quality_policy_artifact_id"], "quality_policy")
    scores = {field for field, _ in quality_policies(policy["metadata"])}
    _same_records(
        data,
        original,
        (PROTECTED_COLUMNS - {"level"})
        | ORIGIN_FIELDS
        | scores
        | {"text", "data_types", "language", "cluster_id", "quality_bucket", "domain_id"},
    )


def _normalization_order(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    parent, _ = _consumed(
        proofs, metadata.get("normalization_parent_artifact_id"), "Normalization ordering must consume its real parent"
    )
    original = _keyed(snapshot.store.read_rows(parent))
    _same_records(data, original, PROTECTED_COLUMNS | ORIGIN_FIELDS | {"id", "text", "data_types", "language"})
    order = [(row["id"], row["trace_record_id"]) for row in data.values()]
    require(
        len(list((snapshot.work / "data").glob("*.parquet"))) == 1
        and order == sorted(order)
        and metadata.get("source_local_exact_status") in {"completed", "disabled_by_profile"},
        "The bounded Marin normalized view must be one ID-sorted shard after the declared local exact policy",
    )


def _corpus_view(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    parent, manifest = _consumed(
        proofs, metadata.get("view_parent_artifact_id"), "A corpus view needs its exact parent"
    )
    require(parent in snapshot.application.inputs, "A corpus view must directly consume its parent")
    original = manifest["metadata"]
    overrides = {
        "source_id",
        "source_revision",
        "records",
        "processing_role",
        "partition_artifact_id",
        "partition_application_id",
        "partition_attempt_id",
        "coordinator_record_limit",
        "identity_index",
        "view_parent_artifact_id",
        "view_source_id",
        "artifact_io",
    }
    require(
        original.get("artifact_kind", "corpus") == "corpus"
        and original.get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION
        and all(metadata.get(key) == value for key, value in original.items() if key not in overrides)
        and isinstance(metadata.get("view_source_id"), str)
        and bool(metadata["view_source_id"]),
        "A view cannot change its parent's level, representation, policy or acceptance evidence",
    )
    schemas = [
        pq.read_schema(path).remove_metadata()
        for path in (snapshot.store.root / parent.relative_path / "data").glob("*.parquet")
    ]
    require(
        all(
            any(pq.read_schema(path).remove_metadata().equals(schema) for schema in schemas)
            for path in (snapshot.work / "data").glob("*.parquet")
        ),
        "A source view must preserve Arrow column types",
    )
    edges = rows_in(snapshot, "lineage")
    require(
        metadata.get("source_id") == metadata["view_source_id"]
        and len(edges) == len(data)
        and {edge.get("output_record_id") for edge in edges} == set(data)
        and all(
            edge.get("input_artifact_id") == parent.artifact_id
            and edge.get("output_artifact_id") == snapshot.application.artifact_id
            and edge.get("input_record_id") == edge.get("output_record_id")
            and edge.get("relation") == "derived_from"
            and edge.get("output_role") == "data"
            for edge in edges
        ),
        "A source view must preserve complete one-to-one lineage to its parent",
    )
    checker = getattr(snapshot.store, "_validate_source_view", None)
    if checker is not None:
        checker(parent, metadata["view_source_id"], data)
        return
    expected = {
        row["trace_record_id"]: row
        for row in snapshot.store.read_rows(parent)
        if row["trace_source_id"] == metadata["view_source_id"]
    }
    require(set(data) == set(expected), "A source view must contain the entire selected source exactly once")
    from .handoffs import row_fingerprint

    require(
        all(row_fingerprint(row) == row_fingerprint(expected[key]) for key, row in data.items()),
        "A corpus view cannot alter any row",
    )
    snapshot.store.verify(parent)


def validate_publication(snapshot: Snapshot, metadata: dict[str, Any]) -> None:
    require(
        metadata.get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION, "Unknown layer publication schema"
    )
    require(
        metadata.get("eligible_for_training") is False,
        "Formal training admission is not implemented; a metadata flag cannot grant training eligibility",
    )
    if metadata.get("artifact_kind", "corpus") != "corpus":
        return
    if metadata["level"] == "L0":
        _raw(snapshot, metadata)
        return
    data = _keyed(rows_in(snapshot))
    if metadata.get("processing_role") == "corpus_view":
        refs = [
            ref for ref in snapshot.application.inputs if ref.artifact_id == metadata.get("view_parent_artifact_id")
        ]
        require(len(refs) == 1, "A source view must consume its exact frozen parent")
        _corpus_view(snapshot, metadata, data, {refs[0].artifact_id: (refs[0], snapshot.store.verify(refs[0]))})
        return
    proofs = ancestors(snapshot)
    pending_map = metadata["level"] == "L1" and metadata.get("processing_role") == "record_map"
    _origins(
        snapshot,
        list(data.values()),
        proofs,
        allow_blank=pending_map and metadata.get("selection_status") == "pending",
    )
    level = metadata["level"]
    if level == "L1" and metadata.get("processing_role") == "record_map":
        require(
            metadata.get("selection_status") == "pending",
            "A map is an unselected working snapshot; final selection must run before contribution",
        )
        parent, _ = _consumed(
            proofs, metadata.get("map_parent_artifact_id"), "A record map must consume its actual parent"
        )
        _same_records(
            data,
            _keyed(snapshot.store.read_rows(parent)),
            (PROTECTED_COLUMNS - {"trace_content_hash", "level"}) | ORIGIN_FIELDS,
        )
    elif level == "L1" and metadata.get("processing_role") == "normalization_order":
        _normalization_order(snapshot, metadata, data, proofs)
    elif level == "L2":
        _l2(snapshot, metadata, data, proofs)
    elif level == "L3" and metadata.get("representation", "text") == "text":
        _l3(snapshot, metadata, data, proofs)
    elif level == "L4" and metadata.get("representation", "text") == "text":
        _l4(snapshot, metadata, data, proofs)
