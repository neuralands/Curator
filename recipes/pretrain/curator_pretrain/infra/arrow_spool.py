# SPDX-License-Identifier: Apache-2.0
"""Task-local, lossless Arrow frames; this is scratch, never an artifact store."""

from __future__ import annotations

import struct
from typing import TYPE_CHECKING

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

_LENGTH = struct.Struct("<Q")


def align_table(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Fill absent physical fields without stringifying structured payloads."""
    return pa.table(
        {
            field.name: table[field.name].cast(field.type)
            if field.name in table.column_names
            else pa.nulls(table.num_rows, type=field.type)
            for field in schema
        },
        schema=schema,
    )


def bounded_tables(table: pa.Table, maximum_bytes: int) -> Iterator[pa.Table]:
    """Preserve order while bounding logical Arrow frame bytes, never rows' text."""
    if not table.num_rows or table.nbytes <= maximum_bytes:
        yield table
    elif table.num_rows > 1:
        middle = table.num_rows // 2
        yield from bounded_tables(table.slice(0, middle), maximum_bytes)
        yield from bounded_tables(table.slice(middle), maximum_bytes)
    else:
        msg = "A single expanded record exceeds its frame budget; no truncation or partial publication"
        raise ContractError(msg)


class ArrowSpool:
    """Bounded frames in one scratch file; schemas, not records, stay in memory.

    Each frame is a complete IPC stream with a length prefix. A failed producer
    has no receipt; truncated frames are errors, never silently skipped. The
    quota is for this task's scratch bytes, not an RSS or cluster disk promise.
    """

    def __init__(self, path: Path, *, quota_bytes: int, frame_bytes: int):
        if quota_bytes < 1 or frame_bytes < 1:
            msg = "Spool quotas must be positive bytes"
            raise ValueError(msg)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.quota_bytes, self.frame_bytes = quota_bytes, frame_bytes
        self.schemas: dict[bytes, pa.Schema] = {}
        self.rows = self.bytes = 0
        self.stream = path.open("xb")

    def append(self, table: pa.Table) -> None:
        if not table.num_rows:
            return
        if table.nbytes > self.frame_bytes:
            for piece in bounded_tables(table, self.frame_bytes):
                self.append(piece)
            return
        schema = table.schema.remove_metadata()
        key = schema.serialize().to_pybytes()
        self.schemas.setdefault(key, schema)
        output = pa.BufferOutputStream()
        with pa.ipc.new_stream(output, schema) as writer:
            writer.write_table(table.replace_schema_metadata(None))
        payload = output.getvalue()
        size = _LENGTH.size + payload.size
        if self.bytes + size > self.quota_bytes:
            msg = "Task scratch quota exhausted; keep the failed attempt and request capacity before retrying"
            raise ContractError(msg)
        self.stream.write(_LENGTH.pack(payload.size))
        self.stream.write(payload)
        self.bytes += size
        self.rows += table.num_rows

    def close(self) -> None:
        self.stream.close()

    def schema(self, empty: pa.Schema) -> pa.Schema:
        try:
            return (
                pa.unify_schemas(list(self.schemas.values()), promote_options="permissive") if self.schemas else empty
            )
        except pa.ArrowInvalid as exc:
            msg = "Source batches have incompatible physical field types; declare an explicit source schema"
            raise ContractError(msg) from exc

    def read_frame(self, offset: int) -> pa.Table:
        """Read a bounded indexed frame without loading the rest of the spool."""
        if not self.stream.closed or type(offset) is not int or not 0 <= offset < self.bytes:
            msg = "Indexed spool reads require a closed stream and an actual frame offset"
            raise ContractError(msg)
        with self.path.open("rb") as reader:
            reader.seek(offset)
            header = reader.read(_LENGTH.size)
            if len(header) != _LENGTH.size:
                msg = "Truncated indexed Arrow frame header"
                raise ContractError(msg)
            length = _LENGTH.unpack(header)[0]
            if length < 1 or offset + _LENGTH.size + length > self.bytes:
                msg = "Indexed Arrow frame lies outside the completed spool"
                raise ContractError(msg)
            payload = reader.read(length)
        if len(payload) != length:
            msg = "Truncated indexed Arrow frame payload"
            raise ContractError(msg)
        with pa.ipc.open_stream(payload) as stream:
            return stream.read_all()

    def tables(self, schema: pa.Schema) -> Iterator[pa.Table]:
        if not self.stream.closed:
            msg = "Only closed scratch streams can be consumed"
            raise ContractError(msg)
        count = 0
        with self.path.open("rb") as reader:
            while header := reader.read(_LENGTH.size):
                if len(header) != _LENGTH.size:
                    msg = "Truncated Arrow frame header"
                    raise ContractError(msg)
                length = _LENGTH.unpack(header)[0]
                if length > self.bytes or length < 1:
                    msg = "Invalid Arrow frame length"
                    raise ContractError(msg)
                payload = reader.read(length)
                if len(payload) != length:
                    msg = "Truncated Arrow frame payload"
                    raise ContractError(msg)
                with pa.ipc.open_stream(payload) as stream:
                    table = align_table(stream.read_all(), schema)
                count += table.num_rows
                yield table
        if count != self.rows:
            msg = "Arrow scratch record count changed"
            raise ContractError(msg)
