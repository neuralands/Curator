# SPDX-License-Identifier: Apache-2.0
"""Diagnostic-only bounded reuse of immutable text and verifier field projections."""

import json

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import encode, text_table


class VerificationRows:
    """The same indexed fields consumed by the original directional verifier."""

    def __init__(self, table, fields):
        if len(table) != len(fields):
            msg = "Fuzzy field projection and text row counts differ"
            raise ContractError(msg)
        self.table, self.fields = table, fields

    def __len__(self):
        return len(self.table)

    def __getitem__(self, i):
        if not 0 <= i < len(self):
            raise IndexError(i)
        return dict(
            trace_record_id=self.table["trace_record_id"][i].as_py(),
            id=self.table["trace_content_hash"][i].as_py(),
            text=self.table["text"][i].as_py(),
            source_payload_json=self.fields["fields"][i].as_py().decode("ascii"),
        )


def verification_fields(rows, names, *, max_bytes=None):
    selected = []
    size = 8
    for row in rows:
        payload = row.get("source_payload_json") or "{}"
        data = json.loads(payload) if isinstance(payload, str) else payload
        value = encode({name: data.get(name) if isinstance(data, dict) else None for name in names})
        if max_bytes is not None:
            size += len(value) + 8  # large_binary offsets and payload
            if size > max_bytes:
                return None
        selected.append(value)
    return pa.table({"fields": pa.array(selected, pa.large_binary())})


class VerificationReader:
    def __init__(self, reader, log, names):
        self.reader, self.log, self.names = reader, log, names

    def __getattr__(self, name):
        return getattr(self.reader, name)

    def recover(self, block):
        cache = self.reader.cache
        # A cached table keeps its backing buffers alive after an LRU eviction.
        # Retain both references while the original verifier examines this block.
        text_key, fields_key = (block, 0), (block, 2, getattr(self.reader, "sid", None), self.names)
        with cache.lock:
            table, fields = cache.columns.get(text_key), cache.columns.get(fields_key)
            if table is not None and fields is not None:
                cache.columns.move_to_end(text_key)
                cache.columns.move_to_end(fields_key)
                self.log.count(p0_verify_projection_hits=1)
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
        table = cache.remember(text_key, text_table(clean))
        fields = cache.remember(fields_key, fields)
        self.log.count(p0_verify_projection_misses=1)
        return (VerificationRows(table, fields),)


def field_names(policies):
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


def projected_readers(log, readers):
    names = field_names(log.run.config["domain_hooks"])
    return {
        sid: VerificationReader(reader, log, names)
        if isinstance(getattr(reader, "cache", None), BodyCache) and not hasattr(reader, "base")
        else reader
        for sid, reader in readers.items()
    }
