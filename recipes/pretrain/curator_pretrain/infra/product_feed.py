# SPDX-License-Identifier: Apache-2.0
"""A Product-local pool. Workers pull one frame per credit, with ordered driver dispatch."""

from __future__ import annotations

import asyncio
import multiprocessing as mp
import os
import time
import traceback
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_frames import frames as task_frames
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from multiprocessing.connection import Connection

    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.infra.product_frames import Packet
    from curator_pretrain.streaming.graph import Engine
    from curator_pretrain.streaming.ledger import Ledger
    from curator_pretrain.streaming.source import Source


def _serve(pipe: Connection) -> None:
    try:
        _drive(pipe)
    except Exception:
        with suppress(EOFError, OSError):
            pipe.send(("error", traceback.format_exc()))
        raise
    finally:
        pipe.close()


def _drive(pipe: Connection) -> None:
    frames = None
    try:
        os.environ["CUDA_VISIBLE_DEVICES"] = ""
        from threadpoolctl import threadpool_limits

        pa.set_cpu_count(1)
        pa.set_io_thread_count(1)
        threadpool_limits(1)
        while True:
            command = pipe.recv()
            if command == "stop":
                break
            if command != "next":
                if frames is not None:
                    msg = "unfinished feed task"
                    raise RuntimeError(msg)
                frames = task_frames(*command)
            try:
                packet = next(frames)
            except StopIteration as end:
                frames = None
                pipe.send(("eof", end.value))
            else:
                pipe.send(("frame", packet))
                del packet
    finally:
        if frames is not None:
            frames.close()


class _FeedActor:
    """One pull request owns one frame. EOF and worker failure are distinct replies."""

    def __init__(self, index: int, timeout: float) -> None:
        ctx = mp.get_context("spawn")
        self.pipe, child = ctx.Pipe()
        self.timeout = timeout
        self.proc = ctx.Process(target=_serve, args=(child,), name=f"product-feed-{index}", daemon=True)
        try:
            self.proc.start()
        finally:
            child.close()

    def pull(self, command: str | tuple) -> tuple:
        try:
            self.pipe.send(command)
            if not self.pipe.poll(self.timeout):
                msg = f"{self.proc.name} did not return a frame"
                raise TimeoutError(msg)
            kind, value = self.pipe.recv()
        except (EOFError, OSError) as exc:
            msg = f"{self.proc.name} lost, exit={self.proc.exitcode}"
            raise RuntimeError(msg) from exc
        if kind == "error":
            raise RuntimeError(value)
        return kind, value


class _FeedPool:
    def __init__(self, workers: int, timeout: float, log: Ledger, sources: list[str], reserve: int) -> None:
        self.log = log
        self.remaining = set(sources)
        self.reserve = reserve
        self.failed = False
        self.slots = 0
        self.actors = []
        self.available = asyncio.Queue()
        try:
            for i in range(workers):
                self._reserve_slot()
                actor = _FeedActor(i, timeout)
                self.actors.append(actor)
                self.available.put_nowait(actor)
        except BaseException:
            self.close()
            raise

    def _reserve_slot(self) -> None:
        if not self.log.io_slots.acquire(blocking=False):
            msg = "Product reader file capacity changed during admission"
            raise ContractError(msg)
        self.slots += 1

    def accepts(self, reader: Source) -> bool:
        return (
            reader.sid in self.remaining
            and bool(reader.tasks)
            and all(
                len(task.data) == 1 and raw_layout(Path(task.data[0])) == ("parquet", None)
                for task in reader.tasks.values()
            )
        )

    def finished(self, sid: str, openings: dict) -> None:
        # Reopening only a subset of L0 references may omit configured sources.
        self.remaining.intersection_update(openings)
        self.remaining.discard(sid)
        if not self.remaining:
            self.close()

    def abort(self) -> None:
        if self.failed:
            return
        self.failed = True
        # A source can still be waiting for its first lease after another source failed.
        self.available.put_nowait(None)
        for actor in self.actors:
            if actor.proc.is_alive():
                actor.proc.terminate()

    async def acquire(self) -> _FeedActor:
        actor = await self.available.get()
        if self.failed or actor is None:
            self.available.put_nowait(None)
            msg = "Shared Product feed pool failed"
            raise RuntimeError(msg)
        return actor

    def close(self) -> None:
        for actor in self.actors:
            with suppress(EOFError, OSError):
                actor.pipe.send("stop")
        deadline = time.monotonic() + 3
        for actor in self.actors:
            actor.proc.join(max(0, deadline - time.monotonic()))
            if actor.proc.is_alive():
                actor.proc.kill()
                actor.proc.join(2)
            actor.pipe.close()
            actor.proc.close()
        self.actors.clear()
        while self.slots:
            self.log.io_slots.release()
            self.slots -= 1

    async def read(self, engine: Engine, reader: Source) -> list[Path]:
        config = engine.pipeline.config
        spec = {
            "options": reader.options,
            "layout": reader.layout,
            "priority": reader.priority,
            "settings": engine.opts,
            "names": engine.cache.verification_fields,
            "field_bytes": min(4 << 20, self.reserve // 16),
            "ipc_limit": 3 * self.reserve,
            "reserve": self.reserve,
            "config": {
                k: config[k]
                for k in ("pipeline_mode", "domain_hooks", "test_domain", "df_view", "execution")
                if k in config
            },
        }
        return await _OrderedSource(engine, reader, self, spec).run()


@asynccontextmanager
async def _frame_credit(engine: Engine, reserve: int) -> AsyncIterator[None]:
    async with engine.credits:
        await engine.credits.wait_for(
            lambda: engine.live_count < engine.opts["ready_batches"]
            and engine.live_bytes + reserve <= engine.opts["ready_bytes"]
        )
        engine.live_count += 1
        engine.live_bytes += reserve
    try:
        yield
    finally:
        async with engine.credits:
            engine.live_count -= 1
            engine.live_bytes -= reserve
            engine.credits.notify_all()


def _admit(engine: Engine, packet: Packet) -> None:
    count = packet.span[2]
    if (
        count != packet.stats.clean + packet.stats.rejected
        or count < 0
        or engine.raw_count + count > engine.pipeline.max_records
    ):
        msg = "Declared candidate record admission quota exceeded"
        raise ContractError(msg)
    engine.raw_count += count


class _OrderedSource:
    """Stage bounded file windows out of order, but dispatch only contiguous receipts."""

    def __init__(self, engine: Engine, reader: Source, pool: _FeedPool, spec: dict) -> None:
        self.engine, self.reader, self.pool, self.spec = engine, reader, pool, spec
        self.frontier = self.sequence = 0
        self.changed = asyncio.Condition()
        self.lease_order = asyncio.Lock()
        self.parts = []
        self.checkpoints = []
        self.staged = {}
        self.closed = {}

    async def flush(self) -> None:
        async with self.changed:
            while self.frontier in self.staged:
                ready = self.staged[self.frontier]
                for part in ready:
                    self.engine.dispatch_range(self.reader, self.sequence, part)
                    self.parts.append(part)
                    self.sequence += 1
                ready.clear()
                if self.frontier not in self.closed:
                    break
                key, count, file_parts = self.closed.pop(self.frontier)
                self.reader.eof[key] = count
                self.checkpoints.append(
                    self.engine.schedule(self.engine.call("commit", self.reader.checkpoint, key, file_parts))
                )
                del self.staged[self.frontier]
                self.frontier += 1
            self.changed.notify_all()

    async def process(self, index: int, key: str, task: FileGroupTask) -> None:
        # Later tasks cannot hold every lease while waiting for an earlier file's EOF.
        async with self.lease_order:
            actor = await self.pool.acquire()
        self.engine.log.count(read_tasks=1, planned_read_bytes=int(task._metadata.get("task_weight") or 0))
        command = (key, task, self.spec)
        offset = 0
        self.staged[index] = []
        file_parts = []
        while True:
            async with self.changed:
                await self.changed.wait_for(
                    lambda: index == self.frontier or len(self.staged[index]) < self.engine.opts["prefetch_depth"]
                )
            async with _frame_credit(self.engine, self.pool.reserve):
                kind, packet = await asyncio.wait_for(asyncio.to_thread(actor.pull, command), actor.timeout)
                command = "next"
                if kind == "eof":
                    if packet != offset or not file_parts:
                        msg = f"Missing Product frame at EOF for {key}"
                        raise ContractError(msg)
                    self.closed[index] = (key, packet, file_parts)
                    await self.flush()
                    break
                if kind != "frame" or packet.span[:2] != (key, offset) or (file_parts and not packet.span[2]):
                    msg = f"Out-of-order Product frame for {key}"
                    raise ContractError(msg)
                _admit(self.engine, packet)
                offset += packet.span[2]
                self.engine.log.count(read_packages=1, input_ranges=1)
                part = await self.engine.call(
                    "transform", packet.publish, self.reader, self.engine.devices, self.engine.policies
                )
                del packet
                self.staged[index].append(part)
                file_parts.append(part)
                await self.flush()
        self.pool.available.put_nowait(actor)

    async def run(self) -> list[Path]:
        # Refilling by frontier also bounds empty and short files. Never hold credits waiting for EOF.
        active = set()
        tasks = iter(self.reader.tasks.items())
        total = len(self.reader.tasks)
        launched = 0
        try:
            while active or launched < total:
                while launched < min(total, self.frontier + len(self.pool.actors)):
                    key, task = next(tasks)
                    active.add(asyncio.create_task(self.process(launched, key, task)))
                    launched += 1
                done, pending = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
                for future in done:
                    future.result()
                active = pending
        except BaseException:
            self.pool.abort()
            for future in active:
                future.cancel()
            await asyncio.gather(*active, return_exceptions=True)
            raise
        if self.frontier != total or self.staged or self.closed:
            msg = f"Direct feed closed before ordered EOF for {self.reader.sid}"
            raise ContractError(msg)
        self.engine.checkpoints.extend(self.checkpoints)
        return self.parts


def open_feed(engine: Engine) -> _FeedPool | None:
    if os.getenv("CURATOR_PRODUCT_FEED") != "1":
        return None
    log = engine.log
    if engine.cache.verification_fields is None:
        log.event("product_feed_fallback", reason="requires Product diagnostic projections")
        return None
    opts = engine.opts
    lanes, room = engine.feed_capacity
    reserve = min(opts["ready_bytes"], engine.pipeline.config["execution"]["batch_decoded_bytes"])
    # Process runtime, decoded rows, transformation workspace, IPC and temporary copies.
    per_worker = (1 << 30) + 12 * reserve
    workers = min(
        3,
        lanes // 3,
        opts["transform_workers"],
        opts["ready_batches"],
        opts["ready_bytes"] // reserve,
        opts["prefetch_depth"],
        opts["open_files"] // 2,
        room // per_worker,
    )
    if workers <= 1:
        log.event("product_feed_fallback", reason="capacity", workers=workers, headroom=room)
        return None
    sources = [s["source_id"] for s in engine.pipeline.config["sources"]]
    pool = _FeedPool(workers, opts["stall_timeout_s"], log, sources, reserve)
    engine.stack.callback(pool.close)
    # Avoid double admission if the parallel Global Fuzzy worker pool is installed.
    if hasattr(log, "global_fuzzy_headroom"):
        log.global_fuzzy_headroom -= workers * per_worker
    memory = opts["memory_bytes"]
    engine.cache.column_limit = memory - min(1 << 30, memory // 4)
    log.event(
        "product_feed_pool",
        workers=workers,
        reserved_bytes=workers * per_worker,
        ipc_limit=3 * reserve,
        column_bytes=engine.cache.column_limit,
    )
    return pool
