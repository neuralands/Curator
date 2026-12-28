# SPDX-License-Identifier: Apache-2.0
"""Source-specific provenance adaptation shared with CPU golden comparisons."""

from __future__ import annotations

import base64
import json
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import (
    L3_ATTRIBUTE_COLUMNS,
    LEVEL_SCHEMA_VERSION,
    PROTECTED_COLUMNS,
    ContractError,
    digest,
    file_sha256,
)
from curator_pretrain.registry.label_profiles import load_sublabel_profiles, resolve_sublabel_profile
from curator_pretrain.registry.source_recipes import input_relative_name
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout, require_normalization_reader
from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
from curator_pretrain.stages.s01_normalize.source_preparation import PreparedSourceRecord
from curator_pretrain.stages.s01_normalize.source_readers import (
    ParquetRecordBudget,
    ReaderOptions,
    RecordIssue,
    check_parquet_budget,
    parse_json_line,
    read_records,
    reader_policy,
    reject_eval_reference,
)
from curator_pretrain.stages.s01_normalize.sublabels import Sublabeler
from curator_pretrain.stages.s02_curation.dedup import content_id

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


def source_inventory(source: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            "file_order": index,
            "name": Path(name).name,
            "bytes": Path(name).stat().st_size,
            "sha256": file_sha256(Path(name)),
            **({"relative_name": input_relative_name(source, name)} if source.get("input_root") else {}),
        }
        for index, name in enumerate(sorted(source["files"]))
    ]


def read_raw_records(
    folder: Path,
    files: list[dict[str, Any]],
    *,
    source: dict[str, Any] | None = None,
    options: ReaderOptions | None = None,
    extract: bool = True,
) -> Iterator[tuple[dict[str, Any], Any, RecordIssue | str | None]]:
    reader_options = options or ReaderOptions()
    for item in files:
        path = raw_file_path(folder, item)
        kind = require_normalization_reader(path)
        if kind == "parquet" and raw_layout(path)[1] is None:
            parquet = pq.ParquetFile(path)
            reject_eval_reference(parquet)
            policy = reader_policy((source or {}).get("reader"))
            if reader_options.enforce_file_budget:
                check_parquet_budget(parquet, policy)
            budget = ParquetRecordBudget(policy, enforce_file_budget=reader_options.enforce_file_budget)
            for group in range(parquet.num_row_groups):
                row_index = 0
                for batch in parquet.iter_batches(
                    batch_size=budget.batch_rows(reader_options.safe_rows(policy)),
                    row_groups=[group],
                    use_threads=reader_options.use_threads,
                ):
                    for row in batch.to_pylist():
                        budget.check(row)
                        locator = {
                            "file_order": item["file_order"],
                            "file": item["name"],
                            "row_group": group,
                            "row_index": row_index,
                        }
                        yield locator, row, None
                        row_index += 1
        elif kind == "jsonl" and raw_layout(path)[1] is None:
            yield from read_jsonl_records(
                path, item, reader=(source or {}).get("reader"), enforce_file_budget=reader_options.enforce_file_budget
            )
        else:
            yield from read_records(path, item, source or {"source_id": "reference"}, extract=extract, options=options)


def read_jsonl_records(
    path: Path,
    item: dict[str, Any],
    *,
    reader: dict[str, Any] | None = None,
    enforce_file_budget: bool = True,
) -> Iterator[tuple[dict[str, Any], Any, str | None]]:
    """Keep physical line positions and rejected bytes for the NeMo provenance reader."""
    if raw_layout(path) != ("jsonl", None):
        msg = "The line adapter requires an uncompressed JSONL/NDJSON original"
        raise ContractError(msg)
    offset = 0
    policy = reader_policy(reader)
    with path.open("rb") as stream:
        row_index = 0
        while raw := stream.readline(policy["max_record_bytes"] + 1):
            if len(raw) > policy["max_record_bytes"] or (
                enforce_file_budget and offset + len(raw) > policy["max_decoded_bytes"]
            ):
                msg = "JSONL exceeds its record or decoded byte budget; no partial L1 is published"
                raise ContractError(msg)
            locator = {
                "file_order": item["file_order"],
                "file": item["name"],
                "row_index": row_index,
                "byte_offset": offset,
            }
            offset += len(raw)
            if not raw.decode("utf-8", errors="replace").strip():
                row_index += 1
                continue
            try:
                row = parse_json_line(raw)
            except (ValueError, UnicodeDecodeError):
                yield locator, {"raw_base64": base64.b64encode(raw).decode("ascii")}, "invalid_json"
            else:
                yield locator, row, None
            row_index += 1


def normalize_records(
    records: Iterator[tuple[dict[str, Any], Any, RecordIssue | str | None]],
    source: dict[str, Any],
    provenance: dict[str, Any],
    maximum_records: int,
    *,
    policy: dict[str, Any] | None = None,
    profile: dict[str, Any] | None = None,
    transform: Callable[[list[dict]], None] | None = None,
    baseline: list[dict] | None = None,
    selected_domain: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    policy = policy or {"bare": False, "drop_fields": [], "max_whitespace_run_chars": 128}
    reader_hash = digest(reader_policy(source.get("reader")))
    store = None
    if source.get("resolved_l0_labels"):
        from curator_pretrain.registry.l0_annotations import cached_store

        store = cached_store(source["resolved_l0_labels"])
        records = store.join_records(source, provenance, records)
    sublabels = (
        None
        if store
        else Sublabeler(
            source.get("resolved_sublabel_profile") or resolve_sublabel_profile(source, load_sublabel_profiles())
        )
    )
    rows, errors, originals = [], [], []
    for locator, record_payload, record_issue in records:
        payload, error = record_payload, record_issue
        if len(rows) + len(errors) >= maximum_records:
            msg = "Bounded record limit exceeded; configure a distributed adapter for larger data"
            raise ContractError(msg)
        original = payload
        if isinstance(payload, PreparedSourceRecord):
            original, payload, error = payload.original, payload.payload, payload.issue
        identity = digest({"snapshot": provenance["source_snapshot_id"], "locator": locator})
        base = {
            "trace_record_id": identity,
            "trace_source_snapshot_id": provenance["source_snapshot_id"],
            "trace_source_id": source["source_id"],
            "trace_source_locator": json.dumps(locator, sort_keys=True),
            "trace_reader_policy_sha256": reader_hash,
            "level": "L0",
            "level_schema_version": LEVEL_SCHEMA_VERSION,
            "source_payload_json": json.dumps(original, ensure_ascii=True, default=str),
            "trace_source_revision": provenance.get("revision", source.get("revision")),
            "trace_source_record_id": (
                str(original.get(source.get("id_field", "id")))
                if isinstance(original, dict) and original.get(source.get("id_field", "id")) is not None
                else None
            ),
            "language": source.get("language"),
            "data_types": source.get("data_types", ["other"]),
            "trace_processing_profile": profile["name"] if profile else "marin_default",
            "trace_processing_profile_sha256": profile["policy_sha256"] if profile else None,
            "trace_keep_fuzzy_duplicates": profile["policy"]["dedup"]["keep_fuzzy_duplicates"] if profile else False,
            **(
                {
                    "processing_domain": source["processing_domain"],
                    "trace_domain_recipe": source["resolved_domain_recipe"]["name"],
                    "trace_domain_recipe_version": source["resolved_domain_recipe"]["version"],
                    "trace_domain_recipe_sha256": source["resolved_domain_recipe"]["sha256"],
                }
                if source.get("resolved_domain_recipe")
                else {}
            ),
        }
        if source.get("resolved_l0_labels"):
            from curator_pretrain.registry.l0_annotations import annotation, routes

            base.update(annotation(source, provenance, locator, store=store, original=original))
            domains = base["primary_domain"]
            try:
                routes(domains)
            except ContractError:
                metadata_only = domains == [] and base["trace_l0_domain_status"] == "not_applicable"
                errors.append(
                    {
                        **base,
                        "reason_code": "not_applicable" if metadata_only else "primary_domain_needs_review",
                        "normalization_outcome": "reject" if metadata_only else "error",
                    }
                )
                continue
            head = domains[0]
            if selected_domain and head!=selected_domain:
                errors.append({**base,"processing_domain":head,"reason_code":"out_of_scope","normalization_outcome":"outside"})
                continue
            recipe = source["record_recipes"][head]
            base.update(
                processing_domain=head,
                trace_processing_routes=[head],
                trace_active_domain_recipe_sha256=recipe["sha256"],
                trace_domain_recipe=head,
                trace_domain_recipe_version=recipe["version"],
                trace_domain_recipe_sha256=recipe["sha256"],
            )
        text = payload.get(source.get("text_field", "text")) if isinstance(payload, dict) else None
        text = (
            text.decode("utf-8", errors="replace")
            if isinstance(text, bytes)
            else str(text)
            if text is not None
            else None
        )
        if error or not isinstance(payload, dict):
            if sublabels is not None:
                base.update(sublabels(original, None))
            errors.append(
                {
                    **base,
                    "reason_code": error.reason if isinstance(error, RecordIssue) else error or "invalid_record",
                    "normalization_outcome": error.outcome if isinstance(error, RecordIssue) else "error",
                }
            )
            continue
        if text is None:
            if sublabels is not None:
                base.update(sublabels(original, None))
            errors.append({**base, "reason_code": "empty_text", "normalization_outcome": "reject"})
            continue
        original_value = original.get(source.get("id_field", "id")) if isinstance(original, dict) else None
        if original_value is None:
            original_value = payload.get(source.get("id_field", "id"))
        original_id = str(original_value) if original_value is not None else None
        try:
            text.encode("utf-8")
            if original_id is not None:
                original_id.encode("utf-8")
        except UnicodeEncodeError:
            base["trace_source_record_id"] = None
            if sublabels is not None:
                base.update(sublabels(original, None))
            errors.append({**base, "reason_code": "invalid_unicode_fields", "normalization_outcome": "error"})
            continue
        replaced = (
            PROTECTED_COLUMNS
            | L3_ATTRIBUTE_COLUMNS
            | {
                "primary_domain",
                "sublabels",
                "sublabel_evidence",
                "sublabel_schema_version",
                "domain",
                "cluster",
                "reason_code",
                "normalization_outcome",
                "id",
            }
            | {
                "eligible_for_training",
                "normalization_status",
                "deduplication_status",
                "decontamination_status",
                "quality_scoring_status",
                "clustering_status",
                "representation",
            }
            | {source.get("id_field", "id"), source.get("text_field", "text"), "source_id", "input_ids", "token_count"}
        )
        auxiliary = (
            {}
            if policy["bare"]
            else {
                key: value
                for key, value in payload.items()
                if key not in replaced and not key.startswith("trace_") and key not in policy["drop_fields"]
            }
        )
        originals.append(original)
        rows.append(
            {
                **auxiliary,
                **base,
                "source_id": original_value,
                "trace_source_record_id": original_id,
                "text": text,
            }
        )

    if baseline is not None:
        for row in rows:
            original_text = limit_whitespace(row["text"], policy["max_whitespace_run_chars"])
            if original_text.strip():
                baseline.append({
                    "trace_record_id": row["trace_record_id"],
                    "trace_source_locator": row["trace_source_locator"],
                    "processing_domain": row["processing_domain"],
                    "text": original_text,
                    "id": content_id(original_text),
                })
    if transform is not None:
        for row, original in zip(rows, originals, strict=True):
            row["_source_payload"] = original
        try:
            transform(rows)
        finally:
            for row in rows:
                row.pop("_source_payload", None)
    else:
        for row in rows:
            row["text"] = limit_whitespace(row["text"], policy["max_whitespace_run_chars"])
    kept = []
    for row, original in zip(rows, originals, strict=True):
        text = row["text"]
        if sublabels is not None:
            row.update(sublabels(original, text))
        row["id"] = row["trace_content_hash"] = content_id(text)
        decision = row.get("trace_rule_decision")
        reason = "empty_text" if not text.strip() else None
        if reason is None and decision and not decision["keep"]:
            reason = decision["reason_code"]
        if reason is not None:
            errors.append({**row, "normalization_outcome": "reject", "reason_code": reason})
        else:
            row["level"] = "L1"
            kept.append(row)
    return kept, errors


def limit_whitespace(text: str, cap: int) -> str:
    return re.sub(r"\s{" + str(cap + 1) + r",}", lambda match: match.group(0)[:cap], text)


def require_normalized_output(input_records: int, output_records: int, text_field: str) -> None:
    if input_records > 0 and output_records == 0:
        msg = (
            f"All {input_records} records were filtered during normalize; check missing/empty text and text_field={text_field!r}. "
            "Marin rejects this nonempty-but-all-filtered source; its L0 and failed-attempt evidence remain available."
        )
        raise ContractError(msg)


def require_normalization_partition(total_bytes: int, target_partition_bytes: int) -> None:
    partitions = max(1, total_bytes // target_partition_bytes)
    if partitions > 1:
        msg = (
            f"Marin plans {partitions} normalized partitions at target_partition_bytes={target_partition_bytes}; "
            "this bounded adapter supports its single-partition path only. Distributed Marin-equivalent repartitioning is pending."
        )
        raise ContractError(msg)
