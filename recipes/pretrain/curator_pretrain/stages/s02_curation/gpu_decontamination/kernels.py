# SPDX-License-Identifier: Apache-2.0
"""Lazy NVRTC compilation and Python-version-specific Unicode tables."""

from __future__ import annotations

import hashlib
import unicodedata
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import cupy as cp


@lru_cache(maxsize=2)
def unicode_ranges(kind: str) -> tuple[tuple[int, int], ...]:
    predicate = {"alpha": str.isalpha, "space": str.isspace}[kind]
    ranges, start = [], None
    for value in range(0x110000):
        yes = predicate(chr(value))
        if yes and start is None:
            start = value
        elif not yes and start is not None:
            ranges.append((start, value - 1))
            start = None
    if start is not None:
        ranges.append((start, 0x10FFFF))
    return tuple(ranges)


def identity() -> dict:
    files = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in Path(__file__).parent.glob("*.cu*")}
    return {
        "kernel_version": "marin-decon-cuda-v1",
        "unicode_version": unicodedata.unidata_version,
        "unicode_tables_sha256": hashlib.sha256(
            repr((unicode_ranges("alpha"), unicode_ranges("space"))).encode()
        ).hexdigest(),
        "sources": files,
    }


@lru_cache(maxsize=1)
def module() -> cp.RawModule:
    import cupy as cp

    here = Path(__file__).parent
    source = (here / "helpers.cuh").read_text() + "\n" + (here / "compute.cu").read_text()
    return cp.RawModule(code=source, options=("--std=c++17",))


@lru_cache(maxsize=1)
def device_unicode() -> tuple[cp.ndarray, cp.ndarray]:
    import cupy as cp
    import numpy as np

    return tuple(cp.asarray(np.asarray(unicode_ranges(kind), dtype="uint32")) for kind in ("alpha", "space"))
