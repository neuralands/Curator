# SPDX-License-Identifier: Apache-2.0
"""Backpressure at Product's ordered dispatch boundary, keeping one global population."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from itertools import zip_longest
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path

    from curator_pretrain.infra.product_schedule import Options
    from curator_pretrain.streaming.graph import Engine
    from curator_pretrain.streaming.ledger import Ledger
    from curator_pretrain.streaming.source import Source


@dataclass(frozen=True)
class Weight:
    rows: int
    decoded: int


def describe_tasks(tasks: dict) -> list[Weight]:
    """The byte estimate is uncompressed Parquet size. Enforce real frame limits at decode time."""
    result = []
    current = metadata = None
    for task in tasks.values():
        path = task.data[0]
        if current != path:
            metadata = pq.read_metadata(path)
            current = path
        groups = task._metadata.get("project_raw_row_groups")
        ids = range(metadata.num_row_groups) if groups is None else groups
        selected = [metadata.row_group(i) for i in ids]
        result.append(Weight(sum(g.num_rows for g in selected), sum(g.total_byte_size for g in selected)))
    return result


def _ordered(inputs: dict[str, list[Weight]]) -> Iterator[tuple[str, Weight]]:
    sources = sorted(inputs)
    for stripe in zip_longest(*(inputs[sid] for sid in sources)):
        for sid, item in zip(sources, stripe, strict=True):
            if item is not None:
                yield sid, item


def split(inputs: dict[str, list[Weight]], request: Options) -> list[dict[str, int]]:
    """Each count consumes a contiguous prefix of the remaining tasks of its source."""
    n = sum(len(v) for v in inputs.values())
    if not n:
        return []
    waves = min(n, request.waves)
    total_rows = max(1, sum(w.rows for items in inputs.values() for w in items))
    total_bytes = max(1, sum(w.decoded for items in inputs.values() for w in items))
    result: list[dict[str, int]] = [{}]
    rows = size = weight = 0
    for idx, (sid, item) in enumerate(_ordered(inputs)):
        if waves > 1:
            boundary = len(result) < waves and (
                n - idx == waves - len(result) or weight * waves >= 2 * total_bytes * total_rows * len(result)
            )
        else:
            boundary = (request.wave_rows and rows + item.rows > request.wave_rows) or (
                request.wave_bytes and size + item.decoded > request.wave_bytes
            )
        if boundary and result[-1]:
            result.append({})
            rows = size = 0
        result[-1][sid] = result[-1].get(sid, 0) + 1
        rows += item.rows
        size += item.decoded
        weight += item.rows * total_bytes + item.decoded * total_rows
    return result


class Waves:
    """All state transitions run on the driver event loop. No worker slot waits for the next wave."""

    def __init__(self, sources: set[str], log: Ledger) -> None:
        self.log = log
        self.sources = sources.copy()
        self.tasks: dict[str, list[Weight] | None] = {}
        self.changed = asyncio.Event()
        self.error: BaseException | None = None
        self.plan: list[dict[str, int]] | None = None
        self.current = 0
        self.active: set[str] = set()
        self.frames = self.size = self.commits = 0
        self.max_frames = log.settings["ready_batches"]
        self.max_bytes = log.settings["ready_bytes"]

    def abort(self, exc: BaseException) -> None:
        if self.error is None:
            self.error = exc
        self.changed.set()

    async def _wait(self, ready: Callable[[], bool]) -> None:
        while not self.error and not ready():
            self.changed.clear()
            await self.changed.wait()
        if self.error is not None:
            msg = "Aborted Product feed"
            raise ContractError(msg) from self.error

    async def register(self, sid: str, weights: list[Weight] | None) -> list[tuple[int, int]] | None:
        if sid not in self.sources or sid in self.tasks:
            msg = f"Unexpected or repeated candidate source {sid}"
            raise ContractError(msg)
        self.tasks[sid] = weights
        if self.tasks.keys() == self.sources:
            supported = {name: tasks for name, tasks in self.tasks.items() if tasks}
            if supported.keys() == self.sources:
                self.plan = split(supported, self.log.schedule_plan.request)
                self._open()
            else:
                self.log.event("feed_fallback", reason="non_parquet_or_empty_source")
                self.plan = []
            self.changed.set()
        await self._wait(lambda: self.plan is not None)
        if not self.plan:
            return None
        return [(i, wave[sid]) for i, wave in enumerate(self.plan) if sid in wave]

    def _open(self) -> None:
        wave = self.plan[self.current]
        self.active = set(wave)
        self.log.event(
            "feed_wave_open", wave=self.current + 1, waves=len(self.plan), sources=wave, tasks=sum(wave.values())
        )

    def _advance(self) -> None:
        if not self.error and not self.active and not self.frames and not self.commits:
            self.log.event("feed_wave_sealed", wave=self.current + 1)
            self.current += 1
            if self.current < len(self.plan):
                self._open()
        self.changed.set()

    async def enter(self, wave: int) -> None:
        await self._wait(lambda: self.current >= wave)
        if wave != self.current:
            msg = "Late Product wave request"
            raise ContractError(msg)

    def finish(self, sid: str) -> None:
        self.active.remove(sid)
        self._advance()

    def _watch(self, futures: list, charge: int | None) -> None:
        def done(future: asyncio.Future) -> None:
            if future.cancelled():
                self.abort(asyncio.CancelledError())
            else:
                for result in future.result():
                    if isinstance(result, BaseException):
                        self.abort(result)
            if charge is None:
                self.commits -= 1
            else:
                self.frames -= 1
                self.size -= charge
            self._advance()

        asyncio.gather(*futures, return_exceptions=True).add_done_callback(done)

    def checkpoint(self, future: asyncio.Future) -> None:
        self.commits += 1
        self._watch([future], None)

    def _observe(self, role: str, future: asyncio.Future) -> None:
        private = getattr(getattr(self.log, "run", None), "private_export", None)
        if private is None:
            return
        start = time.monotonic()
        private.report("consumer_queued", role=role)

        def record(task: asyncio.Future) -> None:
            if not task.cancelled() and task.exception() is None:
                try:
                    private.report("consumer_sealed", role=role, dispatch_to_seal_s=time.monotonic() - start)
                except OSError as exc:
                    self.abort(exc)

        future.add_done_callback(record)

    async def dispatch(self, engine: Engine, reader: Source, sequence: int, part: Path, charge: int) -> None:
        if not 0 <= charge <= self.max_bytes:
            msg = "Frame outside the admitted decoded window"
            raise ContractError(msg)
        start = time.monotonic()
        await self._wait(lambda: self.frames < self.max_frames and self.size + charge <= self.max_bytes)
        sid = reader.sid
        engine.dispatch_range(reader, sequence, part)
        consumers = list({engine.assigned[sid, side][part] for side in ("clean", "baseline")})
        for domain in reader.range_domains[part]:
            signature = engine.signatures[sid, domain][-1]
            self._observe("minhash", signature)
            consumers.append(signature)
        with self.log.lock:
            probe = self.log.block_probes.get((sid, reader.range_blocks[part]))
        if probe is not None:
            consumers.append(asyncio.wrap_future(probe))
            self._observe("c1", consumers[-1])
        self.frames += 1
        self.size += charge
        self.log.count(feed_dispatched_frames=1, feed_backpressure_s=time.monotonic() - start)
        self._watch(consumers, charge)

    async def drained(self) -> None:
        await self._wait(lambda: self.current == len(self.plan))
