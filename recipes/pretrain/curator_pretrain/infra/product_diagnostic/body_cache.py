# SPDX-License-Identifier: Apache-2.0
"""Run-local, expendable Arrow views bound to the original two-view frame digest."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import shutil
import struct
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.frame_digest import encode, measure_body
from curator_pretrain.infra.product_schedule import MAX_FRAME
from curator_pretrain.infra.sealed_files import DigestWriter
from curator_pretrain.streaming.source import encode as encode_original
from curator_pretrain.streaming.source import text_table

if TYPE_CHECKING:
    from curator_pretrain.streaming.ledger import Ledger

SHA_LENGTH = 64
TEXT_FIELDS = ("trace_record_id", "text", "id")
BASELINE_FIELDS = (*TEXT_FIELDS, "trace_source_locator", "processing_domain")


@dataclass(frozen=True)
class Storage:
    root: Path
    capacity: int
    reserve: int


def _json_compatible(value: object) -> bool:
    if value is None or type(value) in (str, int, bool, float):
        return True
    if isinstance(value, (tuple, list)):
        return all(_json_compatible(x) for x in value)
    if isinstance(value, dict):
        return all(type(k) is str and _json_compatible(v) for k, v in value.items())
    return False


def cache_path(root: Path, block: str, pin: dict) -> Path:
    if (
        len(block) != SHA_LENGTH
        or any(c not in "0123456789abcdef" for c in block)
        or pin["block"] != block
        or pin["format"] not in {"arrow", "json"}
        or pin["view"] not in {"clean", "baseline"}
    ):
        msg = "Invalid shared body receipt"
        raise ContractError(msg)
    suffix = ".baseline" if pin["view"] == "baseline" else ""
    extension = ".arrow" if pin["format"] == "arrow" else ".zst"
    path = root / (block + suffix + extension)
    if path.is_symlink():
        msg = "Shared body cache file is a symlink"
        raise ContractError(msg)
    return path


def _encode_view(path: Path, rows: list[dict]) -> tuple[tuple[str, int, str] | None, pa.Table | None]:
    canonical = [row if _json_compatible(row) else json.loads(encode_original(row)) for row in rows]
    try:
        table = table_from_rows(canonical)
    except (pa.ArrowException, TypeError, ValueError, OverflowError):
        table = None
    if table is not None:
        size = table.get_total_buffer_size()
        if size > MAX_FRAME:
            return None, None
        with path.open("wb") as stream:
            sink = DigestWriter(stream)
            with pa.ipc.new_file(sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as writer:
                writer.write_table(table)
            sink.flush()
            if sink.position != stream.tell():
                msg = "Arrow cache digest length changed"
                raise ContractError(msg)
            return ("arrow", size, sink.hasher.hexdigest()), table

    # Preserve heterogeneous JSON without forcing a common Arrow schema.
    try:
        import zstandard as zstd
    except ImportError:
        return None, None
    digest = hashlib.sha256()
    size = 0
    with path.open("w+b") as stream:
        stream.write(bytes(8))
        with zstd.ZstdCompressor(level=1).stream_writer(stream, closefd=False) as writer:

            def put(data: bytes) -> None:
                nonlocal size
                size += len(data)
                digest.update(data)
                writer.write(data)

            put(b"[")
            for index, row in enumerate(rows):
                if index:
                    put(b",")
                literal = encode(row)
                if size + len(literal) + 1 > MAX_FRAME:
                    return None, None
                put(literal)
            put(b"]")
        stream.seek(0)
        stream.write(struct.pack(">Q", size))
    return ("json", size, digest.hexdigest()), None


def _capture_view(storage: Storage, block: str, view: str, rows: list[dict]) -> tuple[dict | None, pa.Table | None]:
    if not rows or storage.capacity <= 0:
        return None, None
    root = storage.root
    if shutil.disk_usage(root).free < storage.reserve + MAX_FRAME:
        return None, None
    with (root / "quota").open("a+b") as quota:
        fcntl.flock(quota, fcntl.LOCK_SH)
        quota.seek(0)
        if int(quota.read() or b"0") >= storage.capacity:
            return None, None
    try:
        return _commit_view(storage, block, view, rows)
    except OSError as exc:
        if exc.errno not in {errno.ENOSPC, errno.EDQUOT}:
            raise
        return None, None


def _commit_view(storage: Storage, block: str, view: str, rows: list[dict]) -> tuple[dict | None, pa.Table | None]:
    root = storage.root
    with tempfile.TemporaryDirectory(dir=root, prefix=".frame-") as directory:
        temp = Path(directory) / "body"
        proof, table = _encode_view(temp, rows)
        if proof is None:
            return None, None
        fmt, size, sha = proof
        compressed = temp.stat().st_size
        pin = {
            "block": block,
            "view": view,
            "clean_bytes": size,
            "clean_sha256": sha,
            "cache_bytes": compressed,
            "format": fmt,
            "rows": len(rows),
        }
        target = cache_path(root, block, pin)
        # Only account and rename here. Compression and decoding never hold the quota lock.
        with (root / "quota").open("a+b") as quota:
            fcntl.flock(quota, fcntl.LOCK_EX)
            quota.seek(0)
            used = int(quota.read() or b"0")
            if not target.exists():
                if used + compressed > storage.capacity or shutil.disk_usage(root).free < storage.reserve:
                    return None, table
                quota.seek(0)
                quota.truncate()
                quota.write(str(used + compressed).encode("ascii"))
                quota.flush()
                temp.rename(target)
        return pin, table


def capture(
    clean: list[dict], baseline: list[dict], storage: Storage
) -> tuple[int, str, dict | None, dict | None, pa.Table | None]:
    size, block = measure_body(clean, baseline)
    clean_pin, table = _capture_view(storage, block, "clean", clean)
    shared = (
        clean_pin is not None
        and len(clean) == len(baseline)
        and all(
            original.keys() == set(BASELINE_FIELDS)
            and all(key in current and current[key] == original[key] for key in BASELINE_FIELDS)
            for current, original in zip(clean, baseline, strict=True)
        )
    )
    if shared:
        base_pin = dict(clean_pin, projected_baseline=True)
    else:
        base_pin, _ = _capture_view(storage, block, "baseline", baseline)
    return size, block, clean_pin, base_pin, table


def read_table(root: Path, block: str, pin: dict, columns: tuple[str, ...] | None = None) -> pa.Table:
    path = cache_path(root, block, pin)
    with path.open("rb") as stream:
        if (
            pin["format"] != "arrow"
            or os.fstat(stream.fileno()).st_size != pin["cache_bytes"]
            or hashlib.file_digest(stream, "sha256").hexdigest() != pin["clean_sha256"]
        ):
            msg = "Arrow cache receipt mismatch"
            raise ContractError(msg)
        stream.seek(0)
        source = pa.PythonFile(stream)
        reader = pa.ipc.open_file(source)
        if columns is not None:
            indices = sorted(reader.schema.get_field_index(name) for name in columns)
            if -1 in indices:
                msg = "Missing shared body projection field"
                raise ContractError(msg)
            reader = pa.ipc.open_file(source, options=pa.ipc.IpcReadOptions(included_fields=indices))
        table = reader.read_all()
    if table.num_rows != pin["rows"] or table.get_total_buffer_size() > MAX_FRAME:
        msg = "Arrow cache frame row or byte mismatch"
        raise ContractError(msg)
    return table if columns is None else table.select(columns)


def read_clean(root: Path, block: str, pin: dict) -> list[dict]:
    if pin["format"] == "arrow":
        return read_table(root, block, pin).to_pylist()
    import zstandard as zstd

    with cache_path(root, block, pin).open("rb") as stream:
        if os.fstat(stream.fileno()).st_size != pin["cache_bytes"]:
            msg = "JSON cache size mismatch"
            raise ContractError(msg)
        (size,) = struct.unpack(">Q", stream.read(8))
        if size > MAX_FRAME or size != pin["clean_bytes"]:
            msg = "JSON cache receipt mismatch"
            raise ContractError(msg)
        with zstd.ZstdDecompressor().stream_reader(stream) as reader:
            body = reader.read(size + 1)
    if len(body) != size or hashlib.sha256(body).hexdigest() != pin["clean_sha256"]:
        msg = "JSON cache receipt mismatch"
        raise ContractError(msg)
    rows = json.loads(body)
    if not isinstance(rows, list) or len(rows) != pin["rows"]:
        msg = "JSON cache row coverage mismatch"
        raise ContractError(msg)
    return rows


class SharedBodies:
    """Read immutable receipts only for the producing source, block and side."""

    def __init__(self, log: Ledger, storage: Storage) -> None:
        self.log = log
        self.storage = storage
        self.pins = {}

    def bind(self, sid: str, block: str, clean: dict | None, baseline: dict | None) -> None:
        if not clean and not baseline:
            return
        if (clean and clean["view"] != "clean") or (
            baseline and (baseline["view"] == "clean") != bool(baseline.get("projected_baseline"))
        ):
            msg = "Body receipt has the wrong view"
            raise ContractError(msg)
        if any(p and p["block"] != block for p in (clean, baseline)):
            msg = "Body receipt has the wrong block"
            raise ContractError(msg)
        with self.log.lock:
            if self.pins.setdefault((sid, block), (clean, baseline)) != (clean, baseline):
                msg = "Conflicting body receipts"
                raise ContractError(msg)
        self.log.count(
            shared_body_bytes=sum(p["cache_bytes"] for p in (clean, baseline) if p and not p.get("projected_baseline"))
        )

    def _read(
        self, block: str, pin: dict | None, columns: tuple[str, ...] | None = None
    ) -> pa.Table | list[dict] | None:
        if pin is None:
            return None
        try:
            with self.log.access("shared_body_read"):
                if columns and pin["format"] == "arrow":
                    result = read_table(self.storage.root, block, pin, columns)
                else:
                    result = read_clean(self.storage.root, block, pin)
        except FileNotFoundError:
            self.log.count(shared_body_lost=1)
            return None
        self.log.count(shared_body_reads=1, shared_body_read_bytes=pin["cache_bytes"])
        return result

    def recover(self, sid: str, block: str) -> tuple[list[dict], list[dict]] | None:
        pins = self.pins.get((sid, block))
        if not pins or not all(pins):
            return None
        clean = self._read(block, pins[0])
        if clean is None:
            return None
        if pins[1].get("projected_baseline"):
            baseline = [{key: row[key] for key in BASELINE_FIELDS} for row in clean]
        else:
            baseline = self._read(block, pins[1])
        if baseline is None:
            return None
        if measure_body(clean, baseline)[1] != block:
            # Schema unification can fill absent optional fields with nulls. Replay the exact native rows.
            self.log.count(shared_body_noncanonical=1)
            return None
        return clean, baseline

    def project(self, sid: str, block: str, side: int) -> pa.Table | None:
        pins = self.pins.get((sid, block))
        if not pins:
            return None
        rows = self._read(block, pins[side], TEXT_FIELDS)
        if rows is None:
            return None
        if not isinstance(rows, pa.Table):
            return text_table(rows)
        return pa.table(
            {
                "trace_record_id": rows["trace_record_id"].cast(pa.string()),
                "text": rows["text"].cast(pa.large_string()),
                "trace_content_hash": rows["id"].cast(pa.string()),
            }
        )

    def verification_rows(self, sid: str, block: str) -> list[dict] | None:
        pins = self.pins.get((sid, block))
        if not pins:
            return None
        rows = self._read(block, pins[0], (*TEXT_FIELDS, "source_payload_json"))
        return rows.to_pylist() if isinstance(rows, pa.Table) else rows
