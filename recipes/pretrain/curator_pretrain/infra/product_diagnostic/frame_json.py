# SPDX-License-Identifier: Apache-2.0
"""Byte-exact, frame-local JSON strings for the Product Parquet reader."""

from __future__ import annotations

import hashlib
import json
import sys
from typing import TYPE_CHECKING

from curator_pretrain.infra.fast_json import literal

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

_MIN_CHARS = 4096
_MAX_RETAINED = 64 << 20


def _ordinary(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, default=str).encode("ascii")


class FrameJSON:
    """Only plain immutable strings survive between two independent walks of one frame."""

    def __init__(self, decoded_limit: int) -> None:
        self.limit = min(_MAX_RETAINED, decoded_limit)
        self._literals: dict[int, tuple[str, bytes]] = {}
        self.held = self.hits = self.reused = 0

    def release(self) -> tuple[int, int]:
        stats = self.hits, self.reused
        self._literals.clear()
        self.held = self.hits = self.reused = 0
        return stats

    def _string(self, value: str) -> bytes:
        cached = self._literals.get(id(value))
        if cached is not None and cached[0] is value:
            self.hits += 1
            self.reused += len(cached[1])
            return cached[1]
        encoded = literal(value)
        # Charge the strong reference as well as the bytes and the dict entry.
        charge = sys.getsizeof(value) + sys.getsizeof(encoded) + 256
        if self.held + charge <= self.limit:
            self._literals[id(value)] = value, encoded
            self.held += charge
        return encoded

    def _parts(self, value: object) -> Iterator[bytes]:
        if (
            type(value) is not dict
            or not all(type(k) is str for k in value)
            or not any(type(v) is str and len(v) >= _MIN_CHARS for v in value.values())
        ):
            yield _ordinary(value)
            return
        pending = [b"{"]
        for pos, key in enumerate(sorted(value)):
            if pos:
                pending.append(b", ")
            pending.extend((literal(key), b": "))
            item = value[key]
            if type(item) is str and len(item) >= _MIN_CHARS:
                yield b"".join(pending)
                pending.clear()
                yield self._string(item)
            else:
                pending.append(_ordinary(item))
        pending.append(b"}")
        yield b"".join(pending)

    def size(self, row: dict) -> int:
        # Let the reference encoder account for the complete structure in insertion
        # order. Each long literal replaces exactly one four-byte JSON null.
        sparse = None
        extra = 0
        for name, item in row.items():
            if type(item) is str and len(item) >= _MIN_CHARS:
                if sparse is None:
                    sparse = row.copy()
                sparse[name] = None
                extra += len(self._string(item)) - 4
        return len(json.dumps(row if sparse is None else sparse, ensure_ascii=True, default=str)) + extra

    def cohort(self, records: Iterable[tuple]) -> dict:
        """Match source_cohort, including all separators. Never reuse a row or a previous digest."""
        digest = hashlib.sha256()
        count = 0
        for locator, payload, issue in records:
            digest.update(_ordinary(locator))
            digest.update(b"\x00")
            for part in self._parts(payload):
                digest.update(part)
            digest.update(b"\x00")
            digest.update(_ordinary(issue))
            digest.update(b"\x00")
            count += 1
        return {"count": count, "sha256": digest.hexdigest()}
