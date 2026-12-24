# SPDX-License-Identifier: Apache-2.0
"""Diagnostic-only bounded reuse of immutable text and verifier field projections."""

import json
from functools import wraps

import pyarrow as pa

from curator_pretrain.infra import fuzzy_pool
from curator_pretrain.streaming import verification
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import encode, text_table


class VerificationRows:
    """The same indexed fields consumed by the original directional verifier."""

    def __init__(self, table, fields):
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
        text_key, fields_key = (block, 0), (block, 2)
        with cache.lock:
            table, fields = cache.columns.get(text_key), cache.columns.get(fields_key)
            if table is not None and fields is not None:
                cache.columns.move_to_end(text_key)
                cache.columns.move_to_end(fields_key)
                self.log.count(p0_verify_projection_hits=1)
                return (VerificationRows(table, fields),)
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
                for k in (*policy["protect_fields"], *policy.get("compare_if_present", []))
            }
        )
    )


def projected_readers(log, readers):
    if any(not isinstance(r.cache, BodyCache) or hasattr(r, "base") for r in readers.values()):
        raise ValueError("candidate cache requires native Product readers")
    names = field_names(log.run.config["domain_hooks"])
    return {sid: VerificationReader(reader, log, names) for sid, reader in readers.items()}


def install(column_fraction=2):
    original_init = BodyCache.__init__

    @wraps(original_init)
    def init(self, log):
        original_init(self, log)
        if (
            log.run.config.get("pipeline_mode") != "product"
            or log.run.config["evaluation"]["mode"] != "diagnostic"
            or log.run.resuming
        ):
            raise ValueError("cache candidate is restricted to fresh Product diagnostics")
        self.column_limit = log.settings["memory_bytes"] // column_fraction
        log.event(
            "p0_projection_cache", limit=self.column_limit, body_limit=log.settings["memory_bytes"] - self.column_limit
        )

    BodyCache.__init__ = init

    initial = fuzzy_pool.verify_initial

    @wraps(initial)
    def verify_initial(log, db, readers, folder, domain):
        return initial(log, db, projected_readers(log, readers), folder, domain)

    fuzzy_pool.verify_initial = verify_initial

    original = verification.verify

    @wraps(original)
    def verify(log, db, readers, folder, *, final=False):
        if final:
            readers = projected_readers(log, readers)
        return original(log, db, readers, folder, final=final)

    verification.verify = verify
