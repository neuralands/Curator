# SPDX-License-Identifier: Apache-2.0
"""Source preparation and complete side evidence around unchanged upstream operators."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.marin_baseline.record_index import native_row_key
from curator_pretrain.registry.source_recipes import require_source_recipe
from curator_pretrain.stages.s01_normalize.source_adapter import iter_normalized_records, read_raw_records
from curator_pretrain.stages.s01_normalize.source_preparation import SourcePrepareFunction
from curator_pretrain.stages.s01_normalize.source_readers import ReaderOptions

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator


def write_rows(
    path: Path, rows: Iterable[dict[str, Any]], schema: pa.Schema | None = None, batch_rows: int = 1024
) -> int:
    """Stream Arrow batches; empty outputs retain an explicit schema."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count, pending, writer = 0, [], None
    try:
        for row in rows:
            pending.append(row)
            if len(pending) >= batch_rows:
                table = pa.Table.from_pylist(pending, schema=schema)
                if writer is None:
                    schema = table.schema
                    writer = pq.ParquetWriter(path, schema, compression="zstd")
                writer.write_table(table)
                count += len(pending)
                pending.clear()
        if pending:
            table = pa.Table.from_pylist(pending, schema=schema)
            if writer is None:
                schema = table.schema
                writer = pq.ParquetWriter(path, schema, compression="zstd")
            writer.write_table(table)
            count += len(pending)
        if writer is None:
            writer = pq.ParquetWriter(path, schema or pa.schema([("id", pa.string())]), compression="zstd")
    finally:
        if writer is not None:
            writer.close()
    return count


EVIDENCE = pa.schema(
    [
        ("raw_record_id", pa.string()),
        ("raw_file_sha256", pa.string()),
        ("raw_locator", pa.large_string()),
        ("source_id", pa.string()),
        ("content_id", pa.string()),
        ("decision", pa.string()),
        ("reason", pa.string()),
        ("payload_json", pa.large_string()),
    ]
)


def prepare_file(task: dict) -> dict:  # noqa: C901,PLR0915
    """Run the versioned one-to-one source adapter before native Normalize.

    This project adapter is the pinned Marin source-conversion port already used
    by the NeMo route. It does not import NeMo, score content or change dedup rules.
    """
    from marin.datakit.normalize import _make_normalize_fn, _make_whitespace_compactor, _text_from_value
    from zephyr.writers import write_parquet_file

    source, item = task["source"], task["file"]
    recipe = require_source_recipe(source)
    if recipe["transform"]["name"] != "marin_source_preparation":
        msg = "Custom source-preparation code is outside the pinned Marin baseline"
        raise ContractError(msg)
    transform = SourcePrepareFunction(recipe["transform"]["parameters"])
    policy = task["policy"]
    normalize = _make_normalize_fn(
        source["text_field"], source.get("id_field"), policy["bare"], tuple(policy["drop_fields"])
    )
    compact = _make_whitespace_compactor(policy["max_whitespace_run_chars"])
    evidence = Path(task["output"]) / "lineage" / f"{item['file_order']:06d}.parquet"
    prepared = Path(task["output"]) / "inputs" / f"{item['file_order']:06d}.parquet"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    pending, project_rows, count, accepted, errors = [], [], 0, 0, 0
    project_part = 0
    current = []

    def project_flush() -> None:
        nonlocal project_part
        if project_rows:
            path = Path(task["output"]) / "project-records" / f"{item['file_order']:06d}-{project_part:06d}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(table_from_rows(project_rows), path, compression="zstd")
            project_rows.clear()
            project_part += 1

    def prepared_records():  # noqa: ANN202
        for locator, payload, issue in _raw_rows(task):
            result = transform(payload, issue)
            current[:] = [locator, payload, result]
            yield locator, result, None

    with pq.ParquetWriter(evidence, EVIDENCE, compression="zstd") as writer:

        def records() -> Iterator[dict[str, Any]]:
            nonlocal count, accepted, errors
            for channel, labelled in iter_normalized_records(
                prepared_records(), source, task["provenance"], policy=policy, profile=task["profile"]
            ):
                locator, payload, result = current
                candidate = result.payload
                cid, reason, is_error = _source_decision(
                    result, source["text_field"], normalize, compact, _text_from_value
                )
                native = compact(normalize(candidate)) if reason is None else None
                if channel == "data" and (
                    native is None or native["id"] != labelled["id"] or native["text"] != labelled["text"]
                ):
                    msg = "Project labels and pinned Marin Normalize disagree on the constructed body"
                    raise ContractError(msg)
                is_error = is_error or labelled.get("normalization_outcome") == "error"
                reason = reason or (labelled.get("reason_code") if channel != "data" else None)
                project_rows.append(
                    {
                        **labelled,
                        "_marin_channel": "data" if channel == "data" else "errors" if is_error else "rejected",
                        "_marin_row_key": native_row_key(native) if native is not None else None,
                    }
                )
                count += 1
                accepted += reason is None
                errors += is_error
                pending.append(
                    {
                        "raw_record_id": labelled["trace_record_id"],
                        "raw_file_sha256": item["sha256"],
                        "raw_locator": json.dumps(locator, sort_keys=True),
                        "source_id": source["source_id"],
                        "content_id": cid,
                        "decision": "error" if is_error else "prepared" if reason is None else "rejected",
                        "reason": reason,
                        "payload_json": json.dumps(payload, ensure_ascii=True, default=str),
                    }
                )
                if len(pending) >= task["batch_rows"]:
                    writer.write_table(pa.Table.from_pylist(pending, schema=EVIDENCE))
                    pending.clear()
                    project_flush()
                if reason is None:
                    yield candidate

        # Identity inputs are read by upstream normalize directly. The extra pass
        # only records provenance; transformed sources need a materialized input.
        if task["materialize"]:
            write_parquet_file(records(), str(prepared))
        else:
            for _ in records():
                pass
        if pending:
            writer.write_table(pa.Table.from_pylist(pending, schema=EVIDENCE))
        project_flush()
    if errors:
        msg = f"Source construction produced {errors} errors; complete evidence retained at {evidence}"
        raise ContractError(msg)
    return {
        "file_order": item["file_order"],
        "rows": count,
        "prepared": accepted,
        "rejected": count - accepted,
        "lineage": str(evidence),
        "prepared_path": str(prepared) if prepared.exists() else None,
    }


def _raw_rows(task: dict) -> Iterator[tuple[dict, object, object]]:
    item = task["file"]
    yield from read_raw_records(
        Path(task["raw"]),
        [item],
        source=task["source"],
        options=ReaderOptions(batch_rows=task["batch_rows"], enforce_file_budget=False),
    )


def evidence_for_shard(task: dict) -> dict:  # noqa: C901
    """Reuse upstream sorted co-partitioned joins and decision combiners."""
    from marin.processing.classification.consolidate import FilterConfig, FilterType, _make_filter_combiner
    from zephyr.readers import load_file

    columns = pa.schema(
        [
            ("id", pa.string()),
            ("native_row_index", pa.int64()),
            ("native_row_key", pa.string()),
            ("source_id", pa.string()),
            ("decision", pa.string()),
            ("reason", pa.string()),
            ("exact_duplicate", pa.bool_()),
            ("fuzzy_duplicate", pa.bool_()),
            ("fuzzy_exempt", pa.bool_()),
            ("contaminated", pa.bool_()),
            ("matched_hashes", pa.list_(pa.uint64())),
            ("dup_cluster_id", pa.string()),
            ("dup_representative_id", pa.string()),
            ("dup_representative_source_tag", pa.string()),
            ("dup_containment", pa.float32()),
            ("dup_jaccard", pa.float32()),
            ("dup_novel_tokens", pa.int32()),
            ("dup_comparisons", pa.int32()),
        ]
    )
    attributes = []
    for entry in task["filters"]:
        path = Path(entry["attribute_path"]) / Path(task["input"]).name
        if not path.exists():
            msg = f"Missing co-partitioned attribute file: {path}"
            raise ContractError(msg)
        iterator = iter(load_file(str(path)))
        attributes.append([entry, iterator, next(iterator, None)])
    decisions, rejected = [], []
    destination = Path(task["output"])
    destination.mkdir(parents=True, exist_ok=True)
    body_schema = pq.ParquetFile(task["input"]).schema_arrow
    with (
        pq.ParquetWriter(destination / "decisions.parquet", columns, compression="zstd") as dw,
        pq.ParquetWriter(destination / "rejected.parquet", body_schema, compression="zstd") as rw,
    ):
        total, kept = 0, 0
        for native_row_index, row in enumerate(load_file(task["input"])):
            reason, marks = None, {"exact": False, "fuzzy": False, "decon": False}
            fuzzy_proof = {}
            matched = []
            for state in attributes:
                entry, iterator, right = state
                while right is not None and right["id"] < row["id"]:
                    right = next(iterator, None)
                state[2] = right
                found = right if right is not None and right["id"] == row["id"] else None
                if found is not None:
                    marks[entry["kind"]] = bool(found.get(entry["name"], False))
                    matched = found.get("matched_hashes", matched)
                    if entry["kind"] == "fuzzy":
                        from curator_pretrain.marin_baseline.record_index import FUZZY_PROOF_FIELDS

                        fuzzy_proof = {key: found.get(key) for key in FUZZY_PROOF_FIELDS}
                filt = FilterConfig(
                    type=FilterType.REMOVE_DOC,
                    attribute_path=entry["attribute_path"],
                    name=entry["name"],
                    keep_if_missing=entry["sparse"],
                )
                exempt = entry["kind"] == "fuzzy" and task["keep_fuzzy"]
                if not exempt and _make_filter_combiner(filt)(row, found) is None and reason is None:
                    reason = entry["kind"]
            total += 1
            kept += reason is None
            decisions.append(
                {
                    "id": row["id"],
                    "native_row_index": native_row_index,
                    "native_row_key": native_row_key(row),
                    "source_id": task["source_id"],
                    "decision": "retained" if reason is None else "rejected",
                    "reason": reason,
                    "exact_duplicate": marks["exact"],
                    "fuzzy_duplicate": marks["fuzzy"],
                    "fuzzy_exempt": task["keep_fuzzy"],
                    "contaminated": marks["decon"],
                    "matched_hashes": matched,
                    **fuzzy_proof,
                }
            )
            if reason is not None:
                rejected.append(row)
            if len(decisions) >= task["batch_rows"]:
                dw.write_table(pa.Table.from_pylist(decisions, schema=columns))
                rw.write_table(pa.Table.from_pylist(rejected, schema=body_schema))
                decisions.clear()
                rejected.clear()
        if decisions:
            dw.write_table(pa.Table.from_pylist(decisions, schema=columns))
            rw.write_table(pa.Table.from_pylist(rejected, schema=body_schema))
    return {"input": task["input"], "rows": total, "retained": kept, "rejected": total - kept}


def _source_decision(
    result: object, field: str, normalize: Callable, compact: Callable, text_value: Callable
) -> tuple:
    reason = getattr(result.issue, "reason", str(result.issue)) if result.issue else None
    cid = None
    if reason is None:
        value = result.payload.get(field)
        if value is None or not text_value(value).strip():
            reason = "missing_or_blank_text"
        else:
            cid = compact(normalize(result.payload))["id"]
    return cid, reason, getattr(result.issue, "outcome", "reject") == "error"


EVAL_REFERENCE_SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("text", pa.large_string()),
        ("record_id", pa.string()),
        ("reference_id", pa.string()),
        ("benchmark", pa.string()),
        ("split", pa.string()),
        ("revision", pa.string()),
    ],
    metadata={b"curator_pretrain.data_role": b"evaluation_reference"},
)


def freeze_eval_original(source: Path, entry: dict, root: Path) -> Path:
    import shutil

    from curator_pretrain.core.contracts import file_sha256

    if file_sha256(source) != entry["sha256"]:
        msg = "Eval bytes changed before extraction"
        raise ContractError(msg)
    destination = root / "originals" / f"{entry['sha256']}.parquet"
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        shutil.copyfile(source, destination)
    if file_sha256(destination) != entry["sha256"]:
        msg = "Evaluation input changed while it was being frozen"
        raise ContractError(msg)
    return destination


def protected_eval_rows(
    path: Path, entry: dict, require_match: bool, ngram: object, batch_rows: int
) -> Iterator[dict]:
    from marin.datakit.decon import _bloom_hash, _document_overlap_and_matches, _extract_features

    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(
            batch_size=batch_rows, columns=[entry["record_id_field"], entry["text_field"]]
        ):
            for row in batch.to_pylist():
                text = row[entry["text_field"]]
                hashes = {_bloom_hash(feature) for feature in _extract_features(text, ngram)}
                if require_match and (not hashes or not _document_overlap_and_matches(text, hashes, ngram)[1]):
                    msg = "A required eval record has no matchable self-feature; repair its declared extraction policy"
                    raise ContractError(msg)
                record_id = row[entry["record_id_field"]]
                yield {
                    "id": digest({"reference_id": entry["reference_id"], "record_id": record_id}),
                    "text": text,
                    "record_id": record_id,
                    "reference_id": entry["reference_id"],
                    "benchmark": entry["dataset_id"],
                    "split": entry["split"],
                    "revision": entry["revision"],
                }
