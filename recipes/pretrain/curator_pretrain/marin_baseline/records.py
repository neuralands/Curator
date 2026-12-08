# SPDX-License-Identifier: Apache-2.0
"""Source preparation and complete side evidence around unchanged upstream operators."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry.source_recipes import require_source_recipe
from curator_pretrain.stages.s01_normalize.source_preparation import SourcePrepareFunction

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


def prepare_file(task: dict) -> dict:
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
    pending, count, accepted, errors = [], 0, 0, 0
    with pq.ParquetWriter(evidence, EVIDENCE, compression="zstd") as writer:

        def records() -> Iterator[dict[str, Any]]:
            nonlocal count, accepted, errors
            for locator, payload, issue in _raw_rows(task):
                result = transform(payload, issue)
                candidate = result.payload
                cid, reason, is_error = _source_decision(
                    result, source["text_field"], normalize, compact, _text_from_value
                )
                count += 1
                accepted += reason is None
                errors += is_error
                pending.append(
                    {
                        "raw_record_id": "raw_"
                        + digest(
                            {
                                "source": source["source_id"],
                                "revision": source["revision"],
                                "file": item["sha256"],
                                "locator": locator,
                            }
                        ),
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
    from zephyr.readers import load_file

    item = task["file"]
    path = Path(task["raw"]) / "raw" / f"{item['file_order']:06d}-{item['name']}"
    if path.suffix == ".parquet":
        from curator_pretrain.stages.s01_normalize.source_readers import reject_eval_reference

        with pq.ParquetFile(path) as parquet:
            reject_eval_reference(parquet)
    for index, row in enumerate(load_file(str(path))):
        yield {"file_order": item["file_order"], "file": item["name"], "row_index": index}, row, None


def evidence_for_shard(task: dict) -> dict:  # noqa: C901
    """Reuse upstream sorted co-partitioned joins and decision combiners."""
    from marin.processing.classification.consolidate import FilterConfig, FilterType, _make_filter_combiner
    from zephyr.readers import load_file

    columns = pa.schema(
        [
            ("id", pa.string()),
            ("source_id", pa.string()),
            ("decision", pa.string()),
            ("reason", pa.string()),
            ("exact_duplicate", pa.bool_()),
            ("fuzzy_duplicate", pa.bool_()),
            ("fuzzy_exempt", pa.bool_()),
            ("contaminated", pa.bool_()),
            ("matched_hashes", pa.list_(pa.uint64())),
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
        for row in load_file(task["input"]):
            reason, marks = None, {"exact": False, "fuzzy": False, "decon": False}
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
                    "source_id": task["source_id"],
                    "decision": "retained" if reason is None else "rejected",
                    "reason": reason,
                    "exact_duplicate": marks["exact"],
                    "fuzzy_duplicate": marks["fuzzy"],
                    "fuzzy_exempt": task["keep_fuzzy"],
                    "contaminated": marks["decon"],
                    "matched_hashes": matched,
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
