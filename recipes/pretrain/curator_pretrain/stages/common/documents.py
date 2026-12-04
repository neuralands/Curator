# SPDX-License-Identifier: Apache-2.0
"""Streaming document transforms and reference-only workflow publications."""

from __future__ import annotations

import json
import math
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import validate_tracing_columns
from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef, ContractError, file_sha256
from curator_pretrain.core.handoffs import publish_control, read_control, require_corpus, source_view_metadata
from curator_pretrain.infra.artifact_io import io_parameters

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _declared_inputs(snapshot: Snapshot, refs: tuple[ArtifactRef, ...]) -> None:
    _require(not snapshot._closed, "Cannot write a closed snapshot")
    _require(
        all(ref in snapshot.application.inputs for ref in refs),
        "Every workflow input must be declared with its exact artifact reference",
    )


def _record_bound(snapshot: Snapshot) -> int | None:
    config = snapshot.store.run_info(snapshot.application.pipeline_run_id)["config"]
    limit = config.get("limits", {}).get("max_records")
    _require(
        limit is None or (isinstance(limit, int) and not isinstance(limit, bool) and limit > 0),
        "Workflow record limit must be a positive integer or omitted",
    )
    return limit


def _inventory(store: ArtifactStore, ref: ArtifactRef) -> dict[str, dict[str, Any]]:
    result = {}
    with (store.root / ref.relative_path / "files.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            item = json.loads(line)
            _require(item["path"] not in result, "Artifact inventory contains duplicate paths")
            result[item["path"]] = item
    return result


def _data_shards(store: ArtifactStore, ref: ArtifactRef) -> list[tuple[Path, dict[str, Any]]]:
    result = []
    for name, item in sorted(_inventory(store, ref).items()):
        relative = Path(name)
        if relative.parts[0] != "data":
            continue
        _require(
            relative.parent == Path("data") and relative.suffix == ".parquet",
            "Document data must use data/*.parquet shards",
        )
        result.append((store.root / ref.relative_path / relative, item))
    _require(bool(result), "Document artifact requires a materialized data shard, including for empty output")
    return result


def _check_schema(parquet: pq.ParquetFile) -> None:
    schema = parquet.schema_arrow
    _require(
        set(schema.names).issuperset(PROTECTED_COLUMNS | {"text"}) and len(schema.names) == len(set(schema.names)),
        "Document shards need unique text and protected tracing columns",
    )
    text_type = schema.field("text").type
    if pa.types.is_dictionary(text_type):
        text_type = text_type.value_type
    _require(pa.types.is_string(text_type) or pa.types.is_large_string(text_type), "Document text must be a string")
    validate_tracing_columns(pa.Table.from_batches([], schema=schema).select(sorted(PROTECTED_COLUMNS)))


def _check_text_nulls(parquet: pq.ParquetFile, *, batch_rows: int | None = None) -> None:
    # Footer statistics avoid decoding unchanged document bodies when they prove non-nullness.
    text_index = next(index for index in range(len(parquet.schema)) if parquet.schema.column(index).path == "text")
    for group in range(parquet.num_row_groups):
        statistics = parquet.metadata.row_group(group).column(text_index).statistics
        if statistics is not None and statistics.has_null_count:
            _require(statistics.null_count == 0, "Document text must be non-null")
        else:
            for batch in parquet.iter_batches(
                columns=["text"], row_groups=[group], batch_size=batch_rows or io_parameters()["parquet_batch_rows"]
            ):
                _require(batch["text"].null_count == 0, "Document text must be non-null")


def merge_documents(snapshot: Snapshot, refs: tuple[ArtifactRef, ...]) -> dict[str, Any]:
    """Copy sealed shards without re-encoding and check global IDs in a scratch disk index."""
    from curator_pretrain.infra.workflow_partition import LineageWriter, RecordIdentityIndex

    _declared_inputs(snapshot, refs)
    _require(len({ref.artifact_id for ref in refs}) == len(refs), "Merge inputs must be distinct artifacts")
    manifests = [snapshot.store.verify(ref) for ref in refs]
    _require(
        bool(refs) and all(require_corpus(snapshot.store, ref, minimum_level="L1")["level"] == "L1" for ref in refs),
        "This corpus merge consumes L1; merging L2 requires a fresh global dedup/decontam run",
    )
    maximum = _record_bound(snapshot)
    expected = sum(manifest["counts"].get("data", 0) for manifest in manifests)
    _require(
        maximum is None or expected <= maximum, "Documents exceed the configured workflow coordinator record limit"
    )
    with RecordIdentityIndex(snapshot.work.parent, maximum) as identities:
        for ref in refs:
            with LineageWriter(snapshot, ref) as lineage:
                for path, item in _data_shards(snapshot.store, ref):
                    parquet = pq.ParquetFile(path)
                    _check_schema(parquet)
                    _check_text_nulls(parquet, batch_rows=io_parameters(snapshot)["parquet_batch_rows"])
                    snapshot.import_parquet("data", path, item["sha256"])
                    for batch in parquet.iter_batches(
                        columns=sorted(PROTECTED_COLUMNS), batch_size=io_parameters(snapshot)["parquet_batch_rows"]
                    ):
                        lineage.write(identities.add(batch))
        count = identities.count
    if not refs:
        snapshot.write_rows("data", [])
    _require(count == expected, "Merged document count differs from its sealed inputs")
    for ref in refs:
        snapshot.store.verify(ref)
    return {
        "level": "L1",
        "normalization_status": "completed",
        "normalization_order_status": "composed_views",
        "source_local_exact_status": "per_source",
        "source_parent_artifact_ids": [ref.artifact_id for ref in refs],
        "data_types": sorted({kind for manifest in manifests for kind in manifest["metadata"].get("data_types", [])}),
        "language": manifests[0]["metadata"].get("language")
        if all(
            manifest["metadata"].get("language") == manifests[0]["metadata"].get("language") for manifest in manifests
        )
        else None,
        "workflow_kind": "documents",
        "processing_role": "corpus_merge",
        "source_id": None,
        "source_revision": None,
        "records": count,
        "eligible_for_training": False,
        "coordinator_record_limit": maximum,
        "identity_index": "sqlite",
    }


def split_source(snapshot: Snapshot, parent: ArtifactRef, source_id: str) -> dict[str, Any]:
    """Compatibility single-source filter; multi-source workflows use partition_sources."""
    from curator_pretrain.infra.workflow_partition import LineageWriter, RecordIdentityIndex

    _declared_inputs(snapshot, (parent,))
    _require(isinstance(source_id, str) and bool(source_id), "Source ID must be a nonempty string")
    manifest = snapshot.store.verify(parent)
    maximum = _record_bound(snapshot)
    _require(
        maximum is None or manifest["counts"].get("data", 0) <= maximum,
        "Documents exceed the configured workflow coordinator record limit",
    )
    output_records = 0
    with RecordIdentityIndex(snapshot.work.parent, maximum) as identities, LineageWriter(snapshot, parent) as lineage:
        for path, _ in _data_shards(snapshot.store, parent):
            parquet = pq.ParquetFile(path)
            _check_schema(parquet)
            with tempfile.TemporaryDirectory(prefix="source-split-", dir=snapshot.work.parent) as temporary:
                payload = Path(temporary) / "data.parquet"
                with pq.ParquetWriter(payload, parquet.schema_arrow, compression="zstd") as writer:
                    for batch in parquet.iter_batches(batch_size=io_parameters(snapshot)["parquet_batch_rows"]):
                        identities.add(batch)
                        _require(batch["text"].null_count == 0, "Document text must be non-null")
                        selected = batch.filter(pc.equal(batch["trace_source_id"], source_id))
                        writer.write_batch(selected)
                        lineage.write(selected["trace_record_id"].to_pylist())
                        output_records += selected.num_rows
                snapshot.import_parquet("data", payload, file_sha256(payload))
        _require(
            identities.count == manifest["counts"].get("data", 0),
            "Source document count differs from its sealed input",
        )
    snapshot.store.verify(parent)
    return {
        **source_view_metadata(snapshot.store, parent, source_id),
        "workflow_kind": "documents",
        "source_id": source_id,
        "records": output_records,
        "eligible_for_training": False,
        "coordinator_record_limit": maximum,
        "identity_index": "sqlite",
    }


def _references(values: object) -> tuple[ArtifactRef, ...]:
    _require(isinstance(values, list), "Pool references must be lists")
    refs = []
    for value in values:
        _require(
            isinstance(value, dict)
            and set(value) == {"artifact_id", "relative_path", "manifest_sha256"}
            and all(isinstance(item, str) and item for item in value.values()),
            "Invalid pool artifact reference",
        )
        refs.append(ArtifactRef(**value))
    return tuple(refs)


def _verify_admission_report(
    document: ArtifactRef,
    document_manifest: dict[str, Any],
    decision_manifest: dict[str, Any],
    verify: Callable[[ArtifactRef], dict[str, Any]],
) -> ArtifactRef:
    decision = decision_manifest["metadata"]
    parents = _references(decision_manifest["inputs"])
    _require(document in parents, "Admission decision must declare the exact candidate artifact as input")
    reports = [ref for ref in parents if ref.artifact_id == decision.get("report_artifact_id")]
    _require(len(reports) == 1, "Admission decision must identify exactly one declared evaluation report")
    report = verify(reports[0])
    metadata = report["metadata"]
    eval_sha = document_manifest["metadata"].get("evaluation_manifest_sha256")
    _require(
        metadata.get("workflow_kind") == "evaluation"
        and metadata.get("candidate_artifact_id") == document.artifact_id
        and isinstance(eval_sha, str)
        and bool(eval_sha)
        and metadata.get("eval_manifest_sha256") == eval_sha
        and decision.get("eval_manifest_sha256", eval_sha) == eval_sha
        and document in _references(report["inputs"]),
        "Admission report must evaluate the exact candidate and its decontamination evaluation version",
    )
    metrics = metadata.get("metrics")
    _require(
        isinstance(metrics, dict)
        and bool(metrics)
        and all(
            isinstance(name, str) and bool(name) and type(value) in {int, float} and math.isfinite(value)
            for name, value in metrics.items()
        ),
        "Admission report requires named finite evaluation metrics",
    )
    _require(
        isinstance(decision.get("decision_policy_version"), str) and bool(decision["decision_policy_version"]),
        "Admission decision requires a versioned decision policy",
    )
    return reports[0]


def _approved_documents(
    store: ArtifactStore,
    documents: tuple[ArtifactRef, ...],
    decisions: tuple[ArtifactRef, ...],
    *,
    verify: Callable[[ArtifactRef], dict[str, Any]] | None = None,
) -> Iterator[tuple[ArtifactRef, ArtifactRef, ArtifactRef]]:
    _require(len(documents) == len(decisions), "Each pool document artifact requires one admission decision")
    verify = verify or store.verify
    for document, decision in zip(documents, decisions, strict=True):
        document_manifest = verify(document)
        require_corpus(store, document)
        decision_manifest = verify(decision)
        metadata = decision_manifest["metadata"]
        _require(
            metadata.get("decision") == "approved" and metadata.get("candidate_artifact_id") == document.artifact_id,
            "Pool admission requires an approved decision bound to the exact candidate artifact",
        )
        _require(
            document_manifest["counts"].get("data", 0) > 0
            and document_manifest["metadata"].get("decontamination_status") == "completed",
            "Pool documents must be nonempty and have completed decontamination",
        )
        _data_shards(store, document)
        report = _verify_admission_report(document, document_manifest, decision_manifest, verify)
        yield document, decision, report


def verify_pool(store: ArtifactStore, ref: ArtifactRef) -> dict[str, Any]:
    """Verify admission reports and declared ancestry for every referenced document."""
    active: set[str] = set()
    verified: dict[ArtifactRef, dict[str, Any]] = {}
    observed: dict[ArtifactRef, dict[str, Any]] = {}

    def observe(current: ArtifactRef) -> dict[str, Any]:
        if current not in observed:
            observed[current] = store.verify(current)
        return observed[current]

    def walk(current: ArtifactRef) -> dict[str, Any]:
        _require(current.artifact_id not in active, "Pool history must not contain cycles")
        if current in verified:
            return verified[current]
        active.add(current.artifact_id)
        manifest = observe(current)
        metadata = read_control(store, current)
        _require(
            metadata.get("workflow_kind") == "pool" and metadata.get("eligible_for_training") is False,
            "Expected a curation reference Pool; formal training admission remains separate",
        )
        documents, decisions = _references(metadata.get("documents")), _references(metadata.get("decisions"))
        _require(
            bool(documents) and len({document.artifact_id for document in documents}) == len(documents),
            "Pool must contain nonempty distinct document references",
        )
        parents = set(_references(manifest["inputs"]))
        inherited: dict[str, tuple[ArtifactRef, ArtifactRef]] = {}
        previous = metadata.get("previous_pool")
        if previous is not None:
            previous_ref = _references([previous])[0]
            _require(previous_ref in parents, "Previous pool must be an exact declared input")
            old = walk(previous_ref)
            inherited = {
                document.artifact_id: (document, decision)
                for document, decision in zip(
                    _references(old["documents"]), _references(old["decisions"]), strict=True
                )
            }
        for document, decision, _ in _approved_documents(store, documents, decisions, verify=observe):
            _require(
                (document in parents and decision in parents)
                or inherited.get(document.artifact_id) == (document, decision),
                "Pool document and admission decision must be declared inputs or inherited from its previous pool",
            )
        active.remove(current.artifact_id)
        verified[current] = metadata
        return metadata

    result = walk(ref)
    # History can reference the same documents many times; bound full scans to two per exact reference.
    for parent in observed:
        store.verify(parent)
    return result


def _identity_summary(snapshot: Snapshot, documents: tuple[ArtifactRef, ...]) -> dict[str, Any]:
    from curator_pretrain.infra.workflow_partition import RecordIdentityIndex

    unique = tuple(dict.fromkeys(documents))
    _require(
        bool(unique) and len({ref.artifact_id for ref in unique}) == len(unique),
        "Pool identity validation requires nonempty, nonconflicting document references",
    )
    for document in unique:
        snapshot.store.verify(document)
    with RecordIdentityIndex(snapshot.work.parent) as registry:
        for document in unique:
            for path, _ in _data_shards(snapshot.store, document):
                for batch in pq.ParquetFile(path).iter_batches(
                    batch_size=io_parameters(snapshot)["parquet_batch_rows"], columns=sorted(PROTECTED_COLUMNS)
                ):
                    registry.add(batch)
        result = {
            "workflow_kind": "pool_identity_validation",
            "status": "completed",
            "record_ids": "unique",
            "documents": [ref.to_dict() for ref in unique],
            "records": registry.count,
            "identity_index": "sqlite",
        }
    for document in unique:
        snapshot.store.verify(document)
    return result


def publish_pool_identity_validation(snapshot: Snapshot, documents: tuple[ArtifactRef, ...]) -> dict[str, Any]:
    """Seal a bounded-memory identity check for exact immutable document references."""
    _declared_inputs(snapshot, tuple(dict.fromkeys(documents)))
    return publish_control(snapshot, _identity_summary(snapshot, documents))


def _reuse_pool_identity_validation(
    snapshot: Snapshot, documents: tuple[ArtifactRef, ...], proof: ArtifactRef
) -> None:
    _declared_inputs(snapshot, (proof,))
    manifest = snapshot.store.verify(proof)
    metadata = read_control(snapshot.store, proof)
    expected = {
        "workflow_kind": "pool_identity_validation",
        "status": "completed",
        "record_ids": "unique",
        "documents": [ref.to_dict() for ref in documents],
        "records": sum(item["rows"] for ref in documents for _, item in _data_shards(snapshot.store, ref)),
        "identity_index": "sqlite",
        "eligible_for_training": False,
    }
    _require(
        _references(manifest["inputs"]) == documents and metadata == expected,
        "Pool identity validation must bind the exact final document references and record count",
    )
    snapshot.store.verify(proof)


def publish_pool(
    snapshot: Snapshot,
    documents: tuple[ArtifactRef, ...],
    decisions: tuple[ArtifactRef, ...],
    previous_pool: ArtifactRef | None = None,
    *,
    identity_validation: ArtifactRef | None = None,
) -> dict[str, Any]:
    """Publish admitted references only after the entire resulting Pool has unique record IDs."""
    _declared_inputs(snapshot, documents + decisions + ((previous_pool,) if previous_pool else ()))
    pairs: dict[str, tuple[ArtifactRef, ArtifactRef]] = {}
    verified_refs: list[ArtifactRef] = []
    if previous_pool:
        previous = verify_pool(snapshot.store, previous_pool)
        old_documents, old_decisions = _references(previous.get("documents")), _references(previous.get("decisions"))
        for document, decision in zip(old_documents, old_decisions, strict=True):
            _require(document.artifact_id not in pairs, "Previous pool contains duplicate document artifacts")
            pairs[document.artifact_id] = (document, decision)
    for document, decision, report in _approved_documents(snapshot.store, documents, decisions):
        if document.artifact_id in pairs:
            _require(
                pairs[document.artifact_id][0] == document, "Conflicting references for the same document artifact"
            )
        # An explicitly supplied new approval supersedes an old approval for the identical document.
        pairs[document.artifact_id] = (document, decision)
        verified_refs.extend((document, decision, report))
    _require(bool(pairs), "Cannot publish an empty training pool")
    for ref in set(verified_refs):
        snapshot.store.verify(ref)
    if previous_pool:
        verify_pool(snapshot.store, previous_pool)
    all_documents = tuple(document for document, _ in pairs.values())
    identity = {}
    if identity_validation is None:
        identity["identity_validation"] = _identity_summary(snapshot, all_documents)
    else:
        _reuse_pool_identity_validation(snapshot, all_documents, identity_validation)
        identity["identity_validation_artifact_id"] = identity_validation.artifact_id
    result = {
        **identity,
        "workflow_kind": "pool",
        "documents": [document.to_dict() for document, _ in pairs.values()],
        "decisions": [decision.to_dict() for _, decision in pairs.values()],
        "previous_pool": previous_pool.to_dict() if previous_pool else None,
        "eligible_for_training": False,
    }
    return publish_control(snapshot, result)
