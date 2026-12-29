# SPDX-License-Identifier: Apache-2.0
"""Return idle branch CPU capacity to the sole remaining Product consumer."""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import FIRST_COMPLETED, wait
from contextlib import contextmanager
from typing import TYPE_CHECKING

from curator_pretrain.infra.product_schedule import local_cpus

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from concurrent.futures import Executor, Future

    from duckdb import DuckDBPyConnection

    from curator_pretrain.streaming.ledger import Ledger

_MIB = 1 << 20


def install(log: Ledger) -> None:
    """Only the fresh, opt-in private Product driver owns this node's CPU allowance."""
    if os.environ.get("CURATOR_P0_LEND_TAIL_CPUS") != "1" or getattr(log.run, "private_export", None) is None:
        return
    plan = log.schedule_plan
    prerequisites = {
        "fresh_run": not log.run.resuming,
        "parallel_feed": bool(plan.feed_workers),
        "native_batches": plan.request.native_batches,
        "fuzzy_pool": plan.request.fuzzy_pool,
        "single_gpu": log.settings["gpu_workers"] == 1,
    }
    missing = [name for name, available in prerequisites.items() if not available]
    if missing:
        log.event("product_tail_cpu_plan", admitted=False, missing=missing)
        return
    cpus = min(plan.cpus, log.global_fuzzy_cpus, local_cpus())
    log.private_late_cpu = LateCPU(cpus, plan.request.sql_threads)
    log.event("product_tail_cpu_plan", admitted=True, max_workers=log.private_late_cpu.workers)


class LateCPU:
    """The parent observes completed dependencies. Children never share an input lease."""

    def __init__(self, cpus: int, requested: int) -> None:
        self.workers = max(1, cpus - 1)
        self.requested = requested
        self.marks_done = threading.Event()
        self.votes_done = threading.Event()
        self._parent_pool: Executor | None = None

    def release_branches(self, log: Ledger, results: list) -> None:
        if (
            getattr(log, "p0_feed_drained", False)
            and results
            and not any(isinstance(r, BaseException) for r in results)
        ):
            self.marks_done.set()
            log.event("product_idle_branches", available=self.workers)

    def release_votes(self, log: Ledger, tasks: list) -> None:
        # A pending checkpoint, logical seal or staging task keeps its original grant.
        if self.marks_done.is_set() and all(t.done() and not t.cancelled() and t.exception() is None for t in tasks):
            # Range checks are finished. Their pool is separate from nested L0 checks.
            # Leave enough CPU for both pools, even if the driver finishes a slow file last.
            width = log.schedule_plan.check_workers
            if 1 < width <= self.workers // 2:
                self._parent_pool = getattr(log, "p0_range_checks", None)
            self.votes_done.set()
            log.event("product_solo_reducer", available=self.workers, parent_workers=width if self._parent_pool else 0)

    def parent_checks(self, operation: str) -> Executor | None:
        if self.votes_done.is_set() and operation.startswith(("stream:decisions:", "stream:diagnostic:")):
            return self._parent_pool
        return None

    def ceiling(self, limits: dict[str, int]) -> int:
        return min(self.workers, *(v for k, v in limits.items() if k != "cpu"))

    def reconcile(self, log: Ledger, db: DuckDBPyConnection) -> int:
        previous = _threads(db)
        if not self.votes_done.is_set():
            return previous
        # Avoid subdividing a small reducer's memory across many hash-join threads.
        memory_lanes = max(1, log.settings["reducer_memory_bytes"] // (256 * _MIB))
        threads = min(self.workers, self.requested, memory_lanes)
        if threads > previous:
            db.execute(f"SET threads = {threads}")
        actual = _threads(db)
        log.event("product_solo_sql", before=previous, actual=actual, requested=self.requested)
        return actual

    @contextmanager
    def verification(self, db: DuckDBPyConnection, *, final: bool) -> Iterator[None]:
        """Keep the parent query on one CPU while children run the original verifier."""
        original = _threads(db) if final and self.votes_done.is_set() else 1
        if original > 1:
            db.execute("SET threads = 1")
        try:
            yield
        finally:
            if original > 1:
                db.execute(f"SET threads = {original}")


def _threads(db: DuckDBPyConnection) -> int:
    return int(db.execute("SELECT current_setting('threads')").fetchone()[0])


class FuzzySlots:
    """Separate the pool's capacity from the number of jobs admitted before Mark finishes."""

    def __init__(
        self, option: dict, floor: int, maximum: int | None = None, released: threading.Event | None = None
    ) -> None:
        self.released = released
        self.floor = floor
        maximum = floor if maximum is None or released is None else maximum
        self.base_depth = min(floor + 1, option["ready_batches"], option["max_requests"])
        self.budget = min(
            16 * _MIB, option["ready_bytes"] // (8 * self.base_depth), option["writer_bytes"] // self.base_depth
        )
        # Keep the original byte cap and cluster boundaries for every in-flight batch.
        max_depth = min(
            maximum + 1,
            option["ready_batches"],
            option["max_requests"],
            option["ready_bytes"] // (8 * max(1, self.budget)),
            option["writer_bytes"] // max(1, self.budget),
        )
        self.depth = max(self.base_depth, max_depth)
        self.capacity = max(floor, min(maximum, self.depth))
        self.post_release_jobs = 0
        self.admit_wait = 0.0
        self.peak_before = 0
        self.peak_after = 0

    def window(self) -> int:
        return self.depth if self.released is not None and self.released.is_set() else self.base_depth

    def admit(self, pending: Iterable[tuple[Future, object]]) -> None:
        if self.released is None or self.capacity <= self.floor:
            return
        live = [job for job, _ in pending if not job.done()]
        if self.released.is_set():
            self.peak_after = max(self.peak_after, len(live) + 1)
            self.post_release_jobs += 1
        else:
            while len(live) >= self.floor:
                start = time.monotonic()
                _, remaining = wait(live, return_when=FIRST_COMPLETED)
                self.admit_wait += time.monotonic() - start
                live = list(remaining)
            self.peak_before = max(self.peak_before, len(live) + 1)

    def metrics(self) -> dict:
        if self.released is None:
            return {}
        return {
            "base_workers": self.floor,
            "post_release_jobs": self.post_release_jobs,
            "admission_wait_s": self.admit_wait,
            "peak_pending_before_release": self.peak_before,
            "peak_pending_after_release": self.peak_after,
        }
