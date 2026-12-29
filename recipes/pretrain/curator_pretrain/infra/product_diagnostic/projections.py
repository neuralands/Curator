# SPDX-License-Identifier: Apache-2.0
"""Diagnostic-only bounded reuse of immutable text and verifier field projections."""

from __future__ import annotations

import json
import re
import sys
import threading
from collections import OrderedDict
from typing import TYPE_CHECKING

import msgspec
import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import encode, text_table

if TYPE_CHECKING:
    from curator_pretrain.streaming.ledger import Ledger
    from curator_pretrain.streaming.source import Source


class FieldCache:
    """One bounded shelf for narrow verifier fields, independent of text eviction."""

    def __init__(self, limit: int, names: tuple[str, ...]) -> None:
        self.limit = limit
        self.names = names
        self.held = 0
        self.lock = threading.Lock()
        self.entries = OrderedDict()

    def get(self, sid: str, block: str) -> pa.Table | None:
        key = sid, block
        with self.lock:
            if key not in self.entries:
                return None
            self.entries.move_to_end(key)
            return self.entries[key][0]

    def remember(self, sid: str, block: str, fields: pa.Table) -> int:
        # Count backing buffers, including slices, plus an allowance for each
        # wrapper/key. The latter bounds the number of tiny frames as well.
        charge = fields.get_total_buffer_size() + 1024
        key = sid, block
        evicted = 0
        if charge <= self.limit:
            with self.lock:
                if key not in self.entries:
                    while self.held + charge > self.limit:
                        self.held -= self.entries.popitem(last=False)[1][1]
                        evicted += 1
                    self.entries[key] = fields, charge
                    self.held += charge
                self.entries.move_to_end(key)
        return evicted


def _field_key(reader: Source, block: str, names: tuple[str, ...]) -> tuple:
    return block, 2, getattr(reader, "sid", None), names


def remember_fields(reader: Source, block: str, fields: pa.Table, *, names: tuple[str, ...] | None = None) -> pa.Table:
    shelf = getattr(reader, "verification_fields", None)
    if shelf is None:
        if names is None:
            names = field_names(reader.log.run.config["domain_hooks"])
        return reader.cache.remember(_field_key(reader, block, names), fields)
    if names is not None and names != shelf.names:
        return fields
    evicted = shelf.remember(reader.sid, block, fields)
    if evicted:
        reader.log.count(p0_verify_field_evictions=evicted)
    return fields


class VerificationRows:
    """The same indexed fields consumed by the original directional verifier."""

    def __init__(self, table: pa.Table, fields: pa.Table) -> None:
        if len(table) != len(fields):
            msg = "Fuzzy field projection and text row counts differ"
            raise ContractError(msg)
        self.table, self.fields = table, fields

    def __len__(self) -> int:
        return len(self.table)

    def __getitem__(self, i: int) -> dict:
        if not 0 <= i < len(self):
            raise IndexError(i)
        return {
            "trace_record_id": self.table["trace_record_id"][i].as_py(),
            "id": self.table["trace_content_hash"][i].as_py(),
            "text": self.table["text"][i].as_py(),
            "source_payload_json": self.fields["fields"][i].as_py().decode("ascii"),
        }


_LAZY_JSON_CHARS = 4096
_DIGIT_SAMPLE = re.compile(r"[0-9]{8}")


def _possible_long_integer(payload: str) -> bool:
    # Raw JSON skips conversion of unused integers. Any run above Python's
    # limit contains at least eight consecutive digits on this stride, even
    # under a duplicate key. False positives just use the original decoder.
    limit = sys.get_int_max_str_digits()
    return bool(limit and len(payload) > limit and _DIGIT_SAMPLE.search(payload[:: max(1, limit // 8)]))


def _fields(payload: object, names: tuple[str, ...], decoder: msgspec.json.Decoder | None) -> bytes:
    if (
        decoder is not None
        and type(payload) is str
        and len(payload) >= _LAZY_JSON_CHARS
        and payload.isascii()
        and not _possible_long_integer(payload)
    ):
        try:
            # Scan the original object once. Decode selected values with the same
            # stdlib rules for numbers, escapes and nested objects as the slow path.
            viewed = decoder.decode(payload)
        except msgspec.DecodeError:
            # Source JSON can contain stdlib extensions such as NaN or a lone surrogate.
            pass
        else:
            return encode({k: json.loads(bytes(viewed[k])) if k in viewed else None for k in names})
    data = json.loads(payload) if isinstance(payload, str) else payload
    return encode({name: data.get(name) if isinstance(data, dict) else None for name in names})


def verification_fields(
    rows: list[dict], names: tuple[str, ...], *, max_bytes: int | None = None, native: bool = False
) -> pa.Table | None:
    selected = []
    size = 8
    decoder = msgspec.json.Decoder(type=dict[str, msgspec.Raw]) if native else None
    for row in rows:
        value = _fields(row.get("source_payload_json") or "{}", names, decoder)
        if max_bytes is not None:
            size += len(value) + 8  # large_binary offsets and payload
            if size > max_bytes:
                return None
        selected.append(value)
    return pa.table({"fields": pa.array(selected, pa.large_binary())})


class VerificationReader:
    def __init__(self, reader: Source, log: Ledger, names: tuple[str, ...]) -> None:
        self.reader, self.log, self.names = reader, log, names
        self.shelf = getattr(reader, "verification_fields", None)

    def __getattr__(self, name: str) -> object:
        return getattr(self.reader, name)

    def resident(self, block: str) -> VerificationRows | None:
        """Borrow both live buffers without a second full-block admission."""
        cache = self.reader.cache
        text_key = block, 0
        with cache.lock:
            table = cache.columns.get(text_key)
            if table is None:
                return None
            cache.columns.move_to_end(text_key)
            if self.shelf is None:
                key = _field_key(self.reader, block, self.names)
                fields = cache.columns.get(key)
                if fields is not None:
                    cache.columns.move_to_end(key)
                    return VerificationRows(table, fields)
        if self.shelf is not None and self.names == self.shelf.names:
            fields = self.shelf.get(self.reader.sid, block)
            if fields is not None:
                return VerificationRows(table, fields)
        return None

    def recover(self, block: str) -> tuple[VerificationRows | list[dict]]:
        rows = self.resident(block)
        if rows is not None:
            self.log.count(p0_verify_projection_hits=1)
            return (rows,)
        cache = self.reader.cache
        if self.shelf is not None and self.names == self.shelf.names:
            fields = self.shelf.get(self.reader.sid, block)
            if fields is not None:
                # Source.project verifies the same receipt and reads only ID,
                # version and text. Missing files retain the normal raw fallback.
                table = self.reader.project(block, 0)
                self.log.count(p0_verify_field_reuses=1, p0_verify_projection_misses=1)
                return (VerificationRows(table, fields),)
        shared = getattr(self.reader, "shared_bodies", None)
        clean = shared.verification_rows(self.reader.sid, block) if shared is not None else None
        if clean is None:
            clean = self.reader.recover(block)[0]
        try:
            fields = verification_fields(clean, self.names)
        except (ValueError, TypeError):
            # Preserve the original lazy validation for unusual or malformed payloads.
            return (clean,)
        table = cache.remember((block, 0), text_table(clean))
        fields = remember_fields(self.reader, block, fields, names=self.names)
        self.log.count(p0_verify_projection_misses=1)
        return (VerificationRows(table, fields),)


def field_names(policies: dict) -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                k
                for policy in policies.values()
                for k in (
                    *policy["protect_fields"],
                    *policy.get("compare_if_present", []),
                    *policy.get("context_fields", []),
                )
            }
        )
    )


def projected_readers(log: Ledger, readers: dict[str, Source]) -> dict[str, VerificationReader | Source]:
    names = field_names(log.run.config["domain_hooks"])
    return {
        sid: VerificationReader(reader, log, names)
        if isinstance(getattr(reader, "cache", None), BodyCache) and not hasattr(reader, "base")
        else reader
        for sid, reader in readers.items()
    }
