# SPDX-License-Identifier: Apache-2.0
"""Worker receipts and coordinator-only publication for Curator text partitions."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from .artifacts import CHANNELS, _json_new, validate_tracing_columns
from .contracts import ContractError, digest, file_sha256, new_id

if TYPE_CHECKING:
    from pathlib import Path

    from .artifacts import Snapshot


@dataclass(frozen=True)
class FragmentContext:
    attempt_root: Path
    application_id: str
    attempt_id: str
    input_artifact_id: str
    channel: str = "data"


def new_fragment_folder(context: FragmentContext) -> Path:
    if context.channel not in CHANNELS or context.attempt_root.name != context.attempt_id:
        msg = "Invalid fragment attempt or channel"
        raise ContractError(msg)
    folder = context.attempt_root / "fragments" / new_id("fragment")
    folder.parent.mkdir(parents=True, exist_ok=True)
    return folder


def write_fragment(context: FragmentContext, task_id: str, table: pa.Table) -> Path:
    if context.channel not in CHANNELS or not task_id or context.attempt_root.name != context.attempt_id:
        msg = "Invalid fragment identity or channel"
        raise ContractError(msg)
    if context.channel == "data":
        validate_tracing_columns(table)
        if "text" not in table.column_names:
            msg = "A text shard cannot omit its document text"
            raise ContractError(msg)
    if "trace_record_id" not in table.column_names:
        msg = "A record fragment needs explicit business record IDs"
        raise ContractError(msg)
    identities = table["trace_record_id"].to_pylist()
    if any(not isinstance(identity, str) or not identity for identity in identities) or len(set(identities)) != len(
        identities
    ):
        msg = "Business record IDs must be nonempty and unique within the fragment"
        raise ContractError(msg)
    folder = new_fragment_folder(context)
    folder.mkdir(parents=True)
    payload = folder / "data.parquet"
    pq.write_table(table, payload, compression="zstd")
    return seal_fragment(context, task_id, payload)


def seal_fragment(
    context: FragmentContext, task_id: str, payload: Path, *, framework_task_id: str | None = None
) -> Path:
    if not task_id or context.channel not in CHANNELS or context.attempt_root.name != context.attempt_id:
        msg = "Invalid fragment identity or channel"
        raise ContractError(msg)
    folder = payload.parent.resolve(strict=True)
    if not folder.is_relative_to((context.attempt_root / "fragments").resolve(strict=True)):
        msg = "Fragment payload must belong to this attempt"
        raise ContractError(msg)
    receipt = {
        "application_id": context.application_id,
        "attempt_id": context.attempt_id,
        "input_artifact_id": context.input_artifact_id,
        "task_id": task_id,
        "framework_task_id": framework_task_id,
        "channel": context.channel,
        "payload": payload.name,
        "sha256": file_sha256(payload),
        "rows": pq.ParquetFile(payload).metadata.num_rows,
    }
    path = folder / "receipt.json"
    _json_new(path, receipt)
    return path


def _fragment_record_ids(payload: Path) -> set[str]:
    identities = pq.ParquetFile(payload).read(columns=["trace_record_id"])["trace_record_id"].to_pylist()
    distinct = set(identities)
    if any(not isinstance(identity, str) or not identity for identity in identities) or len(distinct) != len(
        identities
    ):
        msg = "Business records must be nonempty and unique within each partition"
        raise ContractError(msg)
    return distinct


def _parent_record_ids(snapshot: Snapshot, parent_id: str) -> set[str]:
    parent_ref = next(ref for ref in snapshot.application.inputs if ref.artifact_id == parent_id)
    identities: set[str] = set()
    for path in sorted((snapshot.store.root / parent_ref.relative_path / "data").glob("*.parquet")):
        for batch in pq.ParquetFile(path).iter_batches(columns=["trace_record_id"]):
            identities.update(batch["trace_record_id"].to_pylist())
    return identities


def _validate_source_records(payload: Path, provenance: dict[str, Any], files: dict[int, dict[str, Any]]) -> None:
    snapshot_id = provenance.get("source_snapshot_id")
    if not snapshot_id or not provenance.get("source_id"):
        msg = "Source normalization requires a declared raw source snapshot"
        raise ContractError(msg)
    columns = ["trace_record_id", "trace_source_snapshot_id", "trace_source_id", "trace_source_locator"]
    for batch in pq.ParquetFile(payload).iter_batches(columns=columns):
        for row in batch.to_pylist():
            locator = json.loads(row["trace_source_locator"])
            item = files.get(locator.get("file_order"))
            if (
                not item
                or locator.get("file") != item["name"]
                or not isinstance(locator.get("row_index"), int)
                or isinstance(locator.get("row_index"), bool)
                or locator["row_index"] < 0
                or row["trace_source_snapshot_id"] != snapshot_id
                or row["trace_source_id"] != provenance["source_id"]
                or row["trace_record_id"] != digest({"snapshot": snapshot_id, "locator": locator})
            ):
                msg = "Source record identity or raw locator does not match its sealed input"
                raise ContractError(msg)
            if "byte_offset" in locator and (
                not isinstance(locator["byte_offset"], int)
                or isinstance(locator["byte_offset"], bool)
                or not 0 <= locator["byte_offset"] < item["bytes"]
            ):
                msg = "Source byte locator is outside its sealed raw file"
                raise ContractError(msg)


def _cached_parent_records(snapshot: Snapshot, parent_id: str, cache: dict[str, set[str]]) -> set[str]:
    if parent_id not in cache:
        cache[parent_id] = _parent_record_ids(snapshot, parent_id)
    return cache[parent_id]


def adopt_fragments(  # noqa: C901,PLR0912,PLR0915
    snapshot: Snapshot,
    receipt_paths: list[Path],
    expected_task_ids: set[str],
    channel: str = "data",
    *,
    source_normalization: bool = False,
) -> None:
    """The caller supplies the predeclared task plan, not the set of tasks that happened to return."""
    if channel not in CHANNELS:
        msg = "Unknown fragment channel"
        raise ContractError(msg)
    seen = set()
    seen_records: set[str] = set()
    parent_records: dict[str, set[str]] = {}
    source_metadata: dict[str, tuple[dict[str, Any], dict[int, dict[str, Any]]]] = {}
    receipts = []
    attempt_root = snapshot.work.parent.resolve()
    parents = {ref.artifact_id for ref in snapshot.application.inputs}
    for receipt_path in receipt_paths:
        path = receipt_path.resolve(strict=True)
        if not path.is_relative_to(attempt_root):
            msg = "Receipt belongs to another attempt"
            raise ContractError(msg)
        receipt = json.loads(path.read_text())
        if receipt["task_id"] in seen or receipt["task_id"] not in expected_task_ids:
            msg = "Duplicate or unexpected task receipt; choose one authoritative attempt per task"
            raise ContractError(msg)
        if (
            receipt["application_id"] != snapshot.application.application_id
            or receipt["attempt_id"] != snapshot.attempt_id
            or receipt["channel"] != channel
            or receipt["input_artifact_id"] not in parents
        ):
            msg = "Fragment identity, input or output channel mismatch"
            raise ContractError(msg)
        payload = (path.parent / receipt["payload"]).resolve(strict=True)
        if not payload.is_relative_to(path.parent) or file_sha256(payload) != receipt["sha256"]:
            msg = "Fragment payload does not match its receipt"
            raise ContractError(msg)
        if pq.ParquetFile(payload).metadata.num_rows != receipt["rows"]:
            msg = "Fragment count mismatch"
            raise ContractError(msg)
        distinct = _fragment_record_ids(payload)
        if seen_records & distinct:
            msg = "Business records must be unique across all output partitions"
            raise ContractError(msg)
        parent_id = receipt["input_artifact_id"]
        if source_normalization:
            if parent_id not in source_metadata:
                parent = next(ref for ref in snapshot.application.inputs if ref.artifact_id == parent_id)
                metadata = snapshot.store.verify(parent)["metadata"]
                source_metadata[parent_id] = metadata, {item["file_order"]: item for item in metadata["files"]}
            _validate_source_records(payload, *source_metadata[parent_id])
        elif not distinct <= _cached_parent_records(snapshot, parent_id, parent_records):
            msg = "Automatic passthrough lineage requires existing records in the declared parent data"
            raise ContractError(msg)
        seen_records.update(distinct)
        seen.add(receipt["task_id"])
        receipts.append((receipt, payload))
    if seen != expected_task_ids:
        msg = "Expected partitions are missing; incomplete results cannot be committed"
        raise ContractError(msg)
    _json_new(snapshot.work / f"fragment_plan-{channel}.json", {"expected_task_ids": sorted(expected_task_ids)})
    _import_fragments(snapshot, receipts, channel, source_normalization=source_normalization)
    for parent in snapshot.application.inputs:
        if parent.artifact_id in source_metadata:
            snapshot.store.verify(parent)


def _import_fragments(
    snapshot: Snapshot, receipts: list[tuple[dict[str, Any], Path]], channel: str, *, source_normalization: bool
) -> None:
    if not receipts:
        snapshot.write_rows(channel, [])
    for receipt, payload in sorted(receipts, key=lambda item: item[0]["task_id"]):
        snapshot.import_parquet(channel, payload, receipt["sha256"])
        _json_new(snapshot.work / "receipts" / f"{new_id('receipt')}.json", receipt)
        for batch in pq.ParquetFile(payload).iter_batches(columns=["trace_record_id"]):
            snapshot.write_rows(
                "lineage",
                [
                    {
                        "input_artifact_id": receipt["input_artifact_id"],
                        "input_record_id": identity,
                        "output_artifact_id": snapshot.application.artifact_id,
                        "output_record_id": identity,
                        "output_role": channel,
                        "application_id": snapshot.application.application_id,
                        "relation": "raw_record" if source_normalization else "derived_from",
                    }
                    for identity in batch["trace_record_id"].to_pylist()
                ],
            )
