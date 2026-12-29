# SPDX-License-Identifier: Apache-2.0
"""Schedule the original per-shard L2 body and inherited-label checks on bounded CPU workers."""

import multiprocessing as mp
import os
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.streaming import publication

from .write import _init

_context = None


def _setup(root, read_rows, row_cap, byte_cap, sources, raw, logical):
    global _context
    _init()
    store = ArtifactStore(root, create=False, read_batch_rows=read_rows, share_file_checks=True)
    store.read_row_cap = row_cap
    store.read_byte_cap = byte_cap
    _context = store, sources, raw, logical


def _check(path):
    publication._validate_body_shard(path, *_context)
    return str(path)


def _check_with_context(path, root, read_rows, row_cap, byte_cap, sources, raw, logical):
    if _context is None:
        _setup(root, read_rows, row_cap, byte_cap, sources, raw, logical)
    return _check(path)


def audit(snapshot, sources, raw, logical, *, pool=None, workers: int | None = None):
    store = snapshot.store
    workers = workers or min(11, max(1, len(os.sched_getaffinity(0)) - 1))
    pending = deque()
    with (
        nullcontext(pool)
        if pool is not None
        else ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init)
    ) as pool:
        for path in sorted((snapshot.work / "data").glob("*.parquet")):
            if len(pending) == workers:
                pending.popleft().result()
            pending.append(
                pool.submit(
                    _check_with_context,
                    path,
                    store.root,
                    store.read_batch_rows,
                    store.read_row_cap,
                    store.read_byte_cap,
                    sources,
                    raw,
                    logical,
                )
            )
        while pending:
            pending.popleft().result()
