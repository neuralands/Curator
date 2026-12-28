# SPDX-License-Identifier: Apache-2.0
# Standard-library runner on the minimal CPU and GPU images.
# ruff: noqa: PT009, PT027
"""Validate per-source order, consumer barriers, failure propagation and credit return."""

import asyncio
import tempfile
import threading
import time
import unittest
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.feed_waves import Waves, Weight, describe_tasks, split
from curator_pretrain.infra.product_diagnostic.feed import _FeedPool, _read_direct
from curator_pretrain.infra.product_schedule import Options


class PlanTests(unittest.TestCase):
    def test_native_task_order_and_adaptive_limits(self) -> None:
        source = {"x": [Weight(2, 3), Weight(4, 3), Weight(6, 3), Weight(4, 11), Weight(1, 1)]}
        self.assertEqual(split(source, Options(wave_rows=6, wave_bytes=9)), [{"x": 2}, {"x": 1}, {"x": 1}, {"x": 1}])
        for n in (1, 3, 9):
            planned = split(source, Options(waves=n))
            self.assertEqual(len(planned), min(n, 5))
            self.assertEqual(sum(row["x"] for row in planned), 5)
        self.assertEqual(split({"a": [Weight(0, 0)] * 5}, Options(waves=3)), [{"a": 3}, {"a": 1}, {"a": 1}])

    def test_parquet_row_groups(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "a.parquet"
            pq.write_table(pa.table({"id": range(11)}), path, row_group_size=4)
            tasks = {
                k: SimpleNamespace(data=[path], _metadata={"project_raw_row_groups": v})
                for k, v in enumerate(([0, 1], [2], None))
            }
            weights = describe_tasks(tasks)
            self.assertEqual([t.rows for t in weights], [8, 3, 11])
            self.assertEqual(sum(w.decoded for w in weights[:2]), weights[2].decoded)


class Actor:
    def pull(self, command: str | tuple) -> tuple:
        if command != "next":
            self.key, task, *_ = command
            self.index = 0
            self.count = task.rows
            if self.key == "s0/0":
                time.sleep(0.03)
        if self.index == max(1, self.count):
            return "eof", self.count
        start = self.index
        self.index += 1
        return "frame", {
            "span": (self.key, start, int(bool(self.count))),
            "raw_rows": int(bool(self.count)),
            "measured_bytes": 4,
            "worker_decode_s": 0.0,
            "worker_transform_s": 0.0,
        }


class GateTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.events = []
        self.counter = Counter()
        self.log = SimpleNamespace(
            count=lambda **kw: self.counter.update(kw),
            event=lambda name, **kw: self.events.append((name, kw)),
            lock=threading.Lock(),
            block_probes={},
            settings={"ready_batches": 2, "ready_bytes": 8, "prefetch_depth": 3},
            schedule_plan=SimpleNamespace(request=Options(waves=3)),
        )
        self.sources = {f"s{i}" for i in range(5)}
        self.gate = Waves(self.sources, self.log)

    async def test_aborted_registration_wakes_waiters(self) -> None:
        pending = asyncio.create_task(self.gate.register("s1", [Weight(1, 4)]))
        await asyncio.sleep(0)
        self.gate.abort(RuntimeError("injected"))
        with self.assertRaisesRegex(ContractError, "Aborted Product feed"):
            await asyncio.wait_for(pending, 1)

    async def test_mixed_sources_use_native(self) -> None:
        result = await asyncio.gather(
            *(self.gate.register(s, None if s == "s1" else [Weight(1, 4)]) for s in self.sources)
        )
        self.assertEqual(result, [None] * 5)

    async def test_cancelled_checkpoint_blocks_next_wave(self) -> None:
        await asyncio.gather(*(self.gate.register(s, [Weight(1, 4)] * 3) for s in self.sources))
        future = asyncio.get_running_loop().create_future()
        self.gate.checkpoint(future)
        for sid in self.sources:
            self.gate.finish(sid)
        pending = asyncio.create_task(self.gate.enter(1))
        await asyncio.sleep(0)
        self.assertFalse(pending.done())
        future.cancel()
        with self.assertRaises(ContractError):
            await asyncio.wait_for(pending, 1)
        self.assertEqual(self.gate.commits, 0)

    async def test_delayed_probe_and_failed_consumer(self) -> None:
        gate = Waves({"a"}, self.log)
        await gate.register("a", [Weight(1, 4)] * 3)
        reader = SimpleNamespace(sid="a", range_blocks={"p": "block"}, range_domains={"p": ["general"]})
        loop = asyncio.get_running_loop()
        probe = Future()
        self.log.block_probes["a", "block"] = probe
        ready = loop.create_future()
        ready.set_result("done")
        engine = SimpleNamespace(
            dispatch_range=lambda *_: None,
            assigned={("a", side): {"p": ready} for side in ("clean", "baseline")},
            signatures={("a", "general"): [ready]},
        )
        await gate.dispatch(engine, reader, 0, "p", 8)
        gate.finish("a")
        pending = asyncio.create_task(gate.enter(1))
        await asyncio.sleep(0)
        self.assertFalse(pending.done())
        probe.set_exception(ValueError("failed C1"))
        with self.assertRaises(ContractError):
            await asyncio.wait_for(pending, 1)
        self.assertEqual((gate.size, gate.frames), (0, 0))
        self.assertEqual(gate.current, 0)

    async def test_five_sources_slow_frontier_and_empty_frames(self) -> None:
        pool = _FeedPool(0, 2)
        pool.actors = [Actor() for _ in range(3)]
        for actor in pool.actors:
            pool.available.put_nowait(actor)
        received = defaultdict(list)
        outstanding = []

        def dispatched(reader: SimpleNamespace, seq: int, part: tuple) -> None:
            received[reader.sid].append((seq, part))
            pending = asyncio.create_task(asyncio.sleep(0.001))
            outstanding.append(pending)
            for side in ("clean", "baseline"):
                engine.assigned[reader.sid, side][part] = pending
            reader.range_domains[part] = ("general",)
            reader.range_blocks[part] = str(part)
            engine.signatures[reader.sid, "general"].append(pending)
            self.assertLess(self.gate.frames, 2)
            self.assertLessEqual(self.gate.size + 4, 8)

        async def call(lane: str, fn: Callable, *args: object) -> object:
            if lane == "transform":
                return args[1]["span"]
            return fn(*args)

        engine = SimpleNamespace(
            log=self.log,
            raw_count=0,
            live_count=0,
            live_bytes=0,
            credits=asyncio.Condition(),
            opts=self.log.settings,
            assigned=defaultdict(dict),
            signatures=defaultdict(list),
            policies={},
            devices=None,
            dispatch_range=dispatched,
            call=call,
            checkpoints=[],
            pipeline=SimpleNamespace(max_records=10000),
            schedule=asyncio.create_task,
        )
        spec = {"config": {"execution": {"batch_decoded_bytes": 4}}}
        sizes = [8, 0, 2, 3, 4, 2, 0, 1, 7]

        async def source(sid: str) -> None:
            tasks = [(f"{sid}/{i}", SimpleNamespace(_metadata={}, rows=n)) for i, n in enumerate(sizes)]
            reader = SimpleNamespace(sid=sid, eof={}, range_blocks={}, range_domains={})

            def checkpoint(key: str, parts: list[tuple]) -> None:
                self.assertEqual(sum(p[-1] for p in parts), reader.eof[key])

            reader.checkpoint = checkpoint
            waves = await self.gate.register(sid, [Weight(1, 4)] * len(tasks))
            pos = offset = 0
            for wave, count in waves:
                await self.gate.enter(wave)
                parts = await _read_direct(engine, reader, pool, spec, tasks[pos : pos + count], offset, self.gate)
                pos += count
                offset += len(parts)
                self.gate.finish(sid)
            self.assertEqual(len(reader.eof), len(tasks))

        await asyncio.wait_for(asyncio.gather(*(source(sid) for sid in sorted(self.sources))), 10)
        await asyncio.wait_for(self.gate.drained(), 1)
        self.assertEqual(self.gate.current, 3)
        self.assertTrue(all(f.done() for f in outstanding))
        self.assertEqual(len(engine.checkpoints), 5 * len(sizes))
        self.assertEqual((self.gate.size, self.gate.frames, engine.live_bytes, engine.live_count), (0, 0, 0, 0))
        self.assertEqual(engine.raw_count, 5 * sum(sizes))
        for sid, rows in received.items():
            expected = [(f"{sid}/{i}", j, int(bool(n))) for i, n in enumerate(sizes) for j in range(max(1, n))]
            self.assertEqual(rows, list(enumerate(expected)))
