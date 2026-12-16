# SPDX-License-Identifier: Apache-2.0
"""Layer publication requires consumed artifacts and complete record evidence."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef, assert_level, canonical_data_types, digest
from curator_pretrain.core.reports import domain_mapping, quality_policies, require, resolve_report
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout
from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path, validate_raw_objects
from curator_pretrain.stages.s01_normalize.source_readers import read_records
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.stages.s03_quality_domains.quality import assign_buckets, ensemble_max_buckets

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from curator_pretrain.core.artifacts import Snapshot

PUBLICATION_SCHEMA_VERSION = "1.3"
ORIGIN_FIELDS = frozenset(
    {"trace_source_locator", "trace_source_record_id", "trace_source_revision", "source_payload_json"}
)
L2_EVIDENCE_FIELDS = (
    "dedup_reference_pool_artifact_id",
    "dedup_comparison_pool_artifact_id",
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
            require(found[ref.artifact_id][0] == ref, "An ancestor artifact has conflicting manifest references")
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
    from curator_pretrain.core.labels import validate_source_file_labels

    if metadata.get("upstream_binding") is not None:
        from curator_pretrain.registry.l0_annotations import verify_binding

        verify_binding(metadata, snapshot.application.parameters)
        return
    validate_source_file_labels(snapshot.work, metadata)
    labels = snapshot.application.parameters.get("source_labels", snapshot.application.parameters)
    require(
        all(metadata.get(key) == labels.get(key) for key in ("data_types", "language", "role", "processing_domain")),
        "L0 labels must match the effective source contribution parameters",
    )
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
    from curator_pretrain.core.contracts import file_sha256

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


def _origins(
    snapshot: Snapshot,
    rows: Iterable[dict[str, Any]],
    proofs: dict,
    *,
    allow_blank: bool = False,
    locator_check: Callable | None = None,
) -> None:
    for _ in _checked_origins(snapshot, rows, proofs, allow_blank=allow_blank, locator_check=locator_check):
        pass


def _checked_origins(
    snapshot: Snapshot,
    rows: Iterable[dict[str, Any]],
    proofs: dict,
    *,
    allow_blank: bool = False,
    locator_check: Callable | None = None,
) -> Iterable[dict[str, Any]]:
    raw = _raw_origins(proofs)
    file_indexes = {key: {item["file_order"]: item for item in origin["files"]} for key, (_, origin) in raw.items()}
    parquet_metadata = {}
    jsonl_locators = []
    replay = {}
    policies = _reader_policies(snapshot, proofs)
    accepted_certificates = {}
    for parameters in (
        snapshot.application.parameters,
        *(m["operation"]["effective_parameters"] for _, m in proofs.values()),
    ):
        for pin in (parameters.get("l1_plan") or {}).get("contract", {}).get("l0_certificates", []):
            accepted_certificates.setdefault(digest(pin["raw_identity"]), set()).add(pin["certificate_sha256"])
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
        expected_labels = json.loads(row["trace_l0_labels_json"]) if row.get("trace_l0_certificate_sha256") else origin
        require(
            row.get("data_types") == canonical_data_types(expected_labels.get("data_types"))
            and row.get("language") == expected_labels.get("language")
            and row.get("trace_source_revision") == origin.get("revision"),
            "Source labels/revision must remain linked to their frozen L0 subject",
        )
        locator = json.loads(row["trace_source_locator"])
        files = file_indexes[row["trace_source_snapshot_id"]]
        require(
            isinstance(locator, dict)
            and locator.get("file_order") in files
            and locator.get("file") == files[locator["file_order"]]["name"],
            "Record locator does not refer to a file in its consumed L0 inventory",
        )
        entry = files[locator["file_order"]]
        if origin.get("upstream_binding"):
            require(bool(row.get("trace_l0_certificate_sha256")), "A certified L0 record lost its binding")
        if row.get("trace_l0_certificate_sha256"):
            from curator_pretrain.registry.l0_annotations import file_identity, record_identity, routes

            label = expected_labels
            identity = file_identity({"source_id": row["trace_source_id"]}, origin, entry)
            accepted = accepted_certificates.get(digest(identity), set())
            require(
                row["trace_l0_certificate_sha256"] in accepted
                and label.get("label_revision") == row["trace_l0_label_revision"],
                "Record annotation is not bound to a consumed L0 certificate",
            )
            rid = record_identity(file_identity({"source_id": row["trace_source_id"]}, origin, entry), locator)
            require(
                label["trace_record_id"] == rid == row["trace_l0_record_id"]
                and routes(label["primary_domain"]) == row["primary_domain"],
                "Record routing must preserve the exact original annotated subject and its label",
            )
            from curator_pretrain.core.sublabel_contract import LABEL_FIELDS

            require(
                all(row.get(k) == label.get(k) for k in LABEL_FIELDS),
                "Inherited sublabels or evidence changed after binding",
            )
        if locator_check is not None:
            locator_check(raw_ref, origin, locator, entry, policies, row)
        elif "reader_policy_sha256" in locator:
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
            not row.get("trace_route_variant")
            and not row.get("trace_route_parent_id")
            and row["trace_record_id"] == digest({"snapshot": row["trace_source_snapshot_id"], "locator": locator}),
            "Business record ID no longer matches its frozen raw-source locator",
        )
        assert_level(row["level"], row.get("data_types", []))
        if allow_blank and row["level"] == "L0" and row.get("text") is None:
            require(
                row.get("id") is None and row.get("trace_content_hash") is None,
                "An unconstructed L0 subject cannot claim a normalized content identity",
            )
        elif "text" in row:
            require(
                isinstance(row["text"], str)
                and (allow_blank or bool(row["text"].strip()))
                and content_id(row["text"]) == row["trace_content_hash"] == row.get("id"),
                "Text records need nonblank text and an XXH3 content hash of the actual saved text",
            )
        yield row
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


def _l2_dependencies(
    snapshot: Snapshot, metadata: dict[str, Any], proofs: dict
) -> tuple[ArtifactRef, ArtifactRef, ArtifactRef]:
    _global_domain_exact(snapshot, metadata, proofs)
    pool_field = (
        "dedup_comparison_pool_artifact_id"
        if metadata.get("dedup_comparison_pool_artifact_id")
        else "dedup_reference_pool_artifact_id"
    )
    pool, pool_manifest = _consumed(
        proofs, metadata.get(pool_field), "L2 requires the consumed original reference Pool"
    )
    require(
        pool_manifest["metadata"].get("level") in {"L1", "L2"}, "Reference Pool must be unscored normalized/clean data"
    )
    if pool_field == "dedup_comparison_pool_artifact_id":
        from curator_pretrain.registry.comparison_pool import attest

        attest(snapshot.store, proofs, pool, metadata["global_exact_evidence_artifact_id"])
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
    from curator_pretrain.stages.s01_normalize.df_views import check_baseline
    from curator_pretrain.stages.s02_curation.decontamination import normalized_sources

    parameters = decon_manifest["operation"]["effective_parameters"]
    sample, _ = _consumed(proofs, parameters["sample_pool"]["artifact_id"], "Missing frozen DF sample Pool")
    require(
        sample.to_dict() == parameters["sample_pool"] and sample.to_dict() in decon_manifest["inputs"],
        "DF Pool mismatch",
    )
    ordered = normalized_sources(snapshot.store, sample)
    require(len(ordered) == len(df_ids), "DF omitted a frozen normalized source")
    for source, identity in zip(ordered, df_ids, strict=True):
        _, df_manifest = _consumed(proofs, identity, "A normalized DF source was not consumed")
        original = proofs[source.artifact_id][1]
        if original["metadata"].get("l1_plan"):
            check_baseline(original, df_manifest)
        else:
            require(source.artifact_id == identity, "Legacy reference DF must use its original normalized view")
        require(
            df_manifest["metadata"].get("normalization_order_status") == "completed"
            and df_manifest["operation"]["name"].startswith(("nemo_normalization_order:", "normalize:")),
            "DF cannot use a post-cleaning or post-dedup substitute",
        )
    require(
        mark_manifest["metadata"].get("processing_role") == "dedup_detection"
        and mark_manifest["metadata"].get(pool_field) == pool.artifact_id
        and selection_manifest["metadata"].get("dedup_evidence_artifact_id") == marked.artifact_id,
        "Dedup evidence and selected result do not describe this fixed reference Pool",
    )
    require(
        selected.artifact_id in {value["artifact_id"] for value in decon_manifest["inputs"]}
        and decon_manifest["metadata"].get("processing_role") == "decontamination_detection"
        and decon_manifest["metadata"].get("evaluation_manifest_sha256") == metadata["evaluation_manifest_sha256"],
        "Decontamination must consume this dedup result and this sealed evaluation version",
    )
    from curator_pretrain.registry.eval_catalog import verify_frozen_eval

    evaluation = decon_manifest["operation"]["effective_parameters"].get("eval_manifest")
    frozen = snapshot.store.run_info(decon_manifest["pipeline_run_id"])["config"].get("frozen_policy_files", {})
    verify_frozen_eval(evaluation, snapshot.store.root / decon.relative_path, frozen)
    if evaluation.get("kind") == "domain_eval_union":
        require(
            selection_manifest["metadata"].get("view_mode") == "protection"
            and sorted(evaluation["domain_manifests"]) == selection_manifest["metadata"]["view_domains"],
            "The actual input group requires exactly the sealed union consumed by the GPU",
        )
    return marked, selected, decon


def _global_domain_exact(snapshot: Snapshot, metadata: dict, proofs: dict) -> None:
    if not snapshot.store.run_info(snapshot.application.pipeline_run_id)["config"].get("resolved_domain_plan"):
        return
    identity = metadata.get("global_exact_evidence_artifact_id")
    _, detection = _consumed(proofs, identity, "Domain L2 requires its actual whole-pool Global Exact evidence")
    require(
        detection["operation"]["name"].startswith("nemo_global_exact")
        and detection["metadata"].get("processing_role") == "exact_detection",
        "A Domain-local Exact cannot replace the common Global Exact",
    )
    require(
        any(
            manifest["operation"]["name"].startswith("nemo_global_exact_select")
            and manifest["metadata"].get("selection_parent_artifact_id") == identity
            and manifest["operation"]["effective_parameters"].get("scope") == "all_domains_candidates_and_reference"
            for _, manifest in proofs.values()
        ),
        "Global Exact attributes require actual whole-pool selection before Domain processing",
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
        "dedup_comparison_pool_artifact_id",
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


def _corpus_view_parent(snapshot: Snapshot, metadata: dict[str, Any], proofs: dict) -> ArtifactRef:
    if metadata.get("view_domains") is not None:
        from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

        domains = metadata["view_domains"]
        require(
            isinstance(domains, list)
            and bool(domains)
            and all(isinstance(d, str) for d in domains)
            and len(set(domains)) == len(domains)
            and (
                domains == ["candidate"]
                if metadata.get("view_mode") == "comparison_role"
                else set(domains) <= DOMAIN_KEYS
            ),
            "A Domain view requires complete named routes, never a template or unknown domain",
        )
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
        "view_domains",
        "view_mode",
        "artifact_io",
    }
    require(
        original.get("artifact_kind", "corpus") == "corpus"
        and original.get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION
        and all(metadata.get(key) == value for key, value in original.items() if key not in overrides)
        and (
            bool(metadata.get("view_domains"))
            or (isinstance(metadata.get("view_source_id"), str) and bool(metadata["view_source_id"]))
        ),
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
    return parent


def _corpus_view(snapshot: Snapshot, metadata: dict[str, Any], data: dict, proofs: dict) -> None:
    parent = _corpus_view_parent(snapshot, metadata, proofs)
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
    from curator_pretrain.core.handoffs import row_fingerprint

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
    if metadata.get("logical_contract") is not None:
        from curator_pretrain.streaming.publication import validate
        from curator_pretrain.streaming.contract import VERSION, V2

        require(metadata["logical_contract"] in {VERSION,V2}, "Unsupported logical L1 publication version")
        validate(snapshot, metadata)
        return
    if metadata["level"] in {"L1", "L2"}:
        from curator_pretrain.core.l012_validation import validate_l012

        validate_l012(snapshot, metadata, ancestors(snapshot))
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
    _origins(snapshot, list(data.values()), proofs)
    level = metadata["level"]
    if level == "L3" and metadata.get("representation", "text") == "text":
        _l3(snapshot, metadata, data, proofs)
    elif level == "L4" and metadata.get("representation", "text") == "text":
        _l4(snapshot, metadata, data, proofs)
