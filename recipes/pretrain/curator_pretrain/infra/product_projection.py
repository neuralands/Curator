# SPDX-License-Identifier: Apache-2.0
"""Run-local projections for Product's initial and final directional verification."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pyarrow as pa

if TYPE_CHECKING:
    from collections.abc import Sequence

    from curator_pretrain.streaming.ledger import BodyCache
    from curator_pretrain.streaming.source import Source


def configure(cache: BodyCache) -> None:
    """Use only the existing cache budget. Do this before opening any sources."""
    if os.getenv("CURATOR_PRODUCT_PROJECTIONS") != "1":
        return
    log = cache.log
    run = log.run
    config = run.config
    if (
        config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config.get("automation", {}).get("cache_mode") != "off"
        or run.resuming
    ):
        log.event("product_projection_fallback", reason="requires fresh uncached Product diagnostics")
        return
    policies = config["domain_hooks"].values()
    cache.verification_fields = tuple(
        sorted(
            {
                name
                for policy in policies
                for name in (*policy["protect_fields"], *policy.get("compare_if_present", []))
            }
        )
    )
    cache.column_limit = log.settings["memory_bytes"] // 2
    log.event("product_projection_cache", column_bytes=cache.column_limit)


def field_table(rows: Sequence[dict], names: tuple[str, ...], limit: int) -> pa.Table | None:
    """Keep only the verifier's domain-wide field union, including explicit nulls."""
    selected = []
    size = 8
    for row in rows:
        payload = row.get("source_payload_json") or "{}"
        try:
            data = json.loads(payload) if isinstance(payload, str) else payload
            fields = {name: data.get(name) if isinstance(data, dict) else None for name in names}
            encoded = json.dumps(fields, separators=(",", ":"), ensure_ascii=True).encode("ascii")
        except (ValueError, TypeError, RecursionError):
            # The verifier decides whether an individual record needs decoding.
            return None
        size += len(encoded) + 8
        if size > limit:
            return None
        selected.append(encoded)
    return pa.table({"fields": pa.array(selected, pa.large_binary())})


@dataclass(frozen=True)
class VerificationRows:
    table: pa.Table
    fields: pa.Table

    def __len__(self) -> int:
        return len(self.table)

    def __getitem__(self, index: int) -> dict:
        if not 0 <= index < len(self):
            raise IndexError(index)
        return {
            "trace_record_id": self.table["trace_record_id"][index].as_py(),
            "id": self.table["trace_content_hash"][index].as_py(),
            "text": self.table["text"][index].as_py(),
            "source_payload_json": self.fields["fields"][index].as_py().decode("ascii"),
        }


@dataclass(frozen=True)
class VerificationReader:
    """Only passed to verification. Other consumers may need the entire source record."""

    source: Source
    names: tuple[str, ...]

    def recover(self, block: str) -> tuple:
        from curator_pretrain.streaming.source import text_table

        cache = self.source.cache
        text_key = (block, 0)
        fields_key = (block, "verification", self.names)
        # Strong references keep Arrow buffers alive if another producer evicts the pair.
        pair = cache.lookup_columns(text_key, fields_key)
        if pair is not None:
            cache.log.count(verification_projection_hits=1)
            return (VerificationRows(*pair),)
        cache.log.count(verification_projection_misses=1)
        rows = self.source.recover(block)[0]
        fields = field_table(rows, self.names, cache.column_limit)
        if fields is None:
            cache.log.count(verification_projection_fallbacks=1)
            return (rows,)
        table = cache.remember(text_key, text_table(rows))
        return (VerificationRows(table, cache.remember(fields_key, fields)),)


def verification_readers(readers: dict[str, Source]) -> dict:
    """Keep historical sources and readers without an enabled cache on their native path."""
    projected = {}
    for sid, reader in readers.items():
        names = getattr(getattr(reader, "cache", None), "verification_fields", None)
        if names is not None and not hasattr(reader, "base"):
            projected[sid] = VerificationReader(reader, names)
        else:
            projected[sid] = reader
    return projected
