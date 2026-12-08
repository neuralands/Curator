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
from curator_pretrain.stages.s01_normalize.source_adapter import read_raw_records
from curator_pretrain.stages.s01_normalize.source_preparation import SourcePrepareFunction
from curator_pretrain.stages.s01_normalize.source_readers import ReaderOptions

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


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
    transform = SourcePrepareFunction(recipe["transform"]["parameters"])
    policy = task["policy"]
    normalize = _make_normalize_fn(
        source["text_field"], source.get("id_field") or "__absent_id__", policy["bare"], tuple(policy["drop_fields"])
    )
    compact = _make_whitespace_compactor(policy["max_whitespace_run_chars"])
    evidence = Path(task["output"]) / "lineage" / f"{item['file_order']:06d}.parquet"
    prepared = Path(task["output"]) / "inputs" / f"{item['file_order']:06d}.parquet"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    pending, count, accepted = [], 0, 0
    with pq.ParquetWriter(evidence, EVIDENCE, compression="zstd") as writer:

        def records() -> Iterator[dict[str, Any]]:
            nonlocal count, accepted
            for locator, payload, issue in _raw_rows(task):
                result = transform(payload, issue)
                reason = getattr(result.issue, "reason", str(result.issue)) if result.issue else None
                candidate, cid = result.payload, None
                if reason is None:
                    value = candidate.get(source["text_field"])
                    # This is exactly upstream has_text's string-conversion rule.
                    if value is None or not _text_from_value(value).strip():
                        reason = "missing_or_blank_text"
                    else:
                        cid = compact(normalize(candidate))["id"]
                count += 1
                accepted += reason is None
                pending.append(
                    {
                        "raw_record_id": "raw_" + digest({"file": item["sha256"], "locator": locator}),
                        "raw_locator": json.dumps(locator, sort_keys=True),
                        "source_id": source["source_id"],
                        "content_id": cid,
                        "decision": "prepared" if reason is None else "rejected",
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
    return {
        "file_order": item["file_order"],
        "rows": count,
        "prepared": accepted,
        "rejected": count - accepted,
        "lineage": str(evidence),
        "prepared_path": str(prepared) if prepared.exists() else None,
    }


def _raw_rows(task: dict) -> Iterator[tuple[dict, object, object]]:
    if task["native_reader"]:
        from zephyr.readers import load_file

        item = task["file"]
        path = Path(task["raw"]) / "raw" / f"{item['file_order']:06d}-{item['name']}"
        for index, row in enumerate(load_file(str(path))):
            yield {"file_order": item["file_order"], "file": item["name"], "row_index": index}, row, None
    else:
        yield from read_raw_records(
            Path(task["raw"]),
            [task["file"]],
            source=task["source"],
            options=ReaderOptions(enforce_file_budget=False),
            extract=task["extract"],
        )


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
