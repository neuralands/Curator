# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Admission, failure and memory checks against a live SQL connection and real futures."""

import hashlib
import os
import tempfile
import threading
import unittest
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic import late_cpu

MiB = 1 << 20


class TailTests(unittest.TestCase):
    def setUp(self) -> None:
        self.events = []
        self.log = SimpleNamespace(
            global_fuzzy_cpus=8,
            run=SimpleNamespace(private_export=object(), resuming=False),
            settings={"gpu_workers": 1, "reducer_memory_bytes": 8192 * MiB},
            schedule_plan=SimpleNamespace(
                cpus=8,
                feed_workers=5,
                check_workers=2,
                request=SimpleNamespace(native_batches=True, fuzzy_pool=True, sql_threads=4),
            ),
            event=lambda k, **kw: self.events.append((k, kw)),
        )
        self.opts = {"ready_bytes": 1024 * MiB, "writer_bytes": 768 * MiB, "ready_batches": 24, "max_requests": 12}
        self.tail = late_cpu.LateCPU(6, 4)
        self.db = self.enterContext(duckdb.connect(config={"threads": 1, "memory_limit": "512MB"}))

    def threads(self) -> int:
        return self.db.sql("SELECT current_setting('threads')").fetchone()[0]

    def test_private_only_and_effective_cpu_limit(self) -> None:
        self.enterContext(patch.dict(os.environ, {"CURATOR_P0_LEND_TAIL_CPUS": "0"}))
        late_cpu.install(self.log)
        self.assertFalse(hasattr(self.log, "private_late_cpu"))
        os.environ["CURATOR_P0_LEND_TAIL_CPUS"] = "1"
        self.log.run.private_export = None
        late_cpu.install(self.log)
        self.assertFalse(hasattr(self.log, "private_late_cpu"))
        self.log.run.private_export = object()
        self.log.run.resuming = True
        late_cpu.install(self.log)
        self.assertFalse(hasattr(self.log, "private_late_cpu"))
        self.log.run.resuming = False
        self.log.settings["gpu_workers"] = 2
        late_cpu.install(self.log)
        self.assertFalse(hasattr(self.log, "private_late_cpu"))
        self.log.settings["gpu_workers"] = 1
        with patch.object(late_cpu, "local_cpus", return_value=6):
            late_cpu.install(self.log)
        self.assertEqual(self.log.private_late_cpu.workers, 5)
        self.assertEqual(self.events[-1], ("product_tail_cpu_plan", {"admitted": True, "max_workers": 5}))

    def test_requested_tail_lending_reports_missing_prerequisites(self) -> None:
        self.log.schedule_plan.request.native_batches = False
        self.log.schedule_plan.feed_workers = 0
        with patch.dict(os.environ, {"CURATOR_P0_LEND_TAIL_CPUS": "1"}):
            late_cpu.install(self.log)
        self.assertFalse(hasattr(self.log, "private_late_cpu"))
        self.assertEqual(
            self.events,
            [("product_tail_cpu_plan", {"admitted": False, "missing": ["parallel_feed", "native_batches"]})],
        )

    def test_failed_branches_and_outstanding_checkpoints(self) -> None:
        self.tail.release_branches(self.log, ["complete"])
        self.assertFalse(self.tail.marks_done.is_set())
        self.log.p0_feed_drained = True
        self.tail.release_branches(self.log, ["complete", ValueError("failed")])
        self.tail.release_votes(self.log, [])
        self.assertFalse(self.tail.votes_done.is_set())
        self.tail.release_branches(self.log, ["complete", "also complete"])
        self.assertTrue(self.tail.marks_done.is_set())
        later, error, cancelled = Future(), Future(), Future()
        error.set_exception(ValueError("checkpoint failure"))
        cancelled.cancel()
        for item in (later, error, cancelled):
            self.tail.release_votes(self.log, [item])
            self.tail.reconcile(self.log, self.db)
            self.assertEqual(self.threads(), 1)
        later.set_result(None)
        self.tail.release_votes(self.log, [later])
        self.assertTrue(self.tail.votes_done.is_set())

    def test_one_parent_thread_during_verification_and_restore_on_error(self) -> None:
        self.log.p0_feed_drained = True
        self.tail.release_branches(self.log, ["done"])
        self.tail.release_votes(self.log, [])
        self.log.settings["reducer_memory_bytes"] = 512 * MiB
        self.tail.reconcile(self.log, self.db)
        self.assertEqual(self.threads(), 2)
        self.log.settings["reducer_memory_bytes"] = 8192 * MiB
        self.tail.reconcile(self.log, self.db)
        self.assertEqual(self.threads(), 4)
        expected = self.db.sql("SELECT sum(i) FROM range(100000) t(i)").fetchone()
        with self.assertRaisesRegex(RuntimeError, "intentional"), self.tail.verification(self.db, final=True):
            self.assertEqual(self.threads(), 1)
            self.assertEqual(self.db.sql("SELECT sum(i) FROM range(100000) t(i)").fetchone(), expected)
            msg = "intentional"
            raise RuntimeError(msg)
        self.assertEqual(self.threads(), 4)

    def test_final_parent_audits_reuse_only_the_drained_range_executor(self) -> None:
        pool = self.log.p0_range_checks = self.enterContext(ThreadPoolExecutor(max_workers=2))
        self.log.p0_feed_drained = True
        self.tail.release_branches(self.log, ["ok"])
        self.assertIsNone(self.tail.parent_checks("stream:decisions:other"))
        self.tail.release_votes(self.log, [])
        self.assertIsNone(self.tail.parent_checks("stream:mark:unrelated"))
        self.assertIs(self.tail.parent_checks("stream:decisions:test"), pool)
        self.assertIs(self.tail.parent_checks("stream:diagnostic:test"), pool)
        small = late_cpu.LateCPU(4, 2)
        small.release_branches(self.log, ["ok"])
        small.release_votes(self.log, [])
        self.assertIsNone(small.parent_checks("stream:diagnostic:test"))

    def test_fresh_audit_rejects_corruption_and_drains_both_workers(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        refs = (root / "a", root / "b")
        for p in refs:
            p.write_bytes(p.name.encode())
        pins = {p: hashlib.sha256(p.read_bytes()).hexdigest() for p in refs}
        pool = self.log.p0_range_checks = self.enterContext(ThreadPoolExecutor(max_workers=2))
        self.log.p0_feed_drained = True
        self.tail.release_branches(self.log, ["ok"])
        self.tail.release_votes(self.log, [])
        store = ArtifactStore.__new__(ArtifactStore)
        store._operation_inputs = threading.local()
        store._verification_lock = threading.Lock()
        store.verification_metrics = Counter()
        auditing = threading.Barrier(2, timeout=10)
        finished = []

        def read(path: Path, *, fresh: bool = False) -> dict:
            self.assertIsNone(getattr(store._operation_inputs, "parents", None))
            if fresh:
                auditing.wait()
            pin = hashlib.sha256(path.read_bytes()).hexdigest()
            if fresh:
                finished.append(path)
            if pin != pins[path]:
                msg = "file changed"
                raise ContractError(msg)
            return {"metadata": {}, "pin": pin}

        with (
            patch.object(store, "_verify_full", side_effect=read),
            store.verified_inputs(refs, executor=self.tail.parent_checks("stream:decisions:test")) as recheck,
        ):
            self.assertEqual(store.verify(refs[0]), pool.submit(store.verify, refs[0]).result(timeout=5))
            self.assertEqual(store.verification_metrics["operation_manifest_hits"], 1)
            refs[0].write_bytes(b"corrupt")
            with self.assertRaisesRegex(ContractError, "file changed"):
                recheck()
            self.assertCountEqual(finished, refs)
        self.assertIsNone(store._operation_inputs.parents)

    def test_worker_and_inflight_ceilings_remain_distinct(self) -> None:
        limits = {"cpu": 3, "pool": 9, "memory": 7, "files": 20, "inflight": 12}
        self.assertEqual(self.tail.ceiling(limits), 5)
        self.assertEqual(self.tail.ceiling({**limits, "memory": 3}), 3)
        self.assertEqual(self.tail.ceiling({**limits, "files": 4}), 4)
        slots = late_cpu.FuzzySlots(self.opts, 3, 5, self.tail.marks_done)
        self.assertEqual((slots.capacity, slots.window(), slots.budget), (5, 4, 16 * MiB))
        tight = late_cpu.FuzzySlots({**self.opts, "ready_bytes": 512 * MiB}, 3, 5, self.tail.marks_done)
        self.assertEqual((tight.capacity, tight.depth, tight.budget), (4, 4, 16 * MiB))
        self.tail.marks_done.set()
        self.assertEqual(slots.window(), 6)
        self.assertEqual(tight.window(), 4)
        self.assertLessEqual(8 * tight.budget * tight.depth, 512 * MiB)

    def test_regular_window_never_borrows_and_keeps_batch_boundaries(self) -> None:
        for option in (self.opts, {**self.opts, "ready_bytes": 97 * MiB}, {**self.opts, "max_requests": 2}):
            active = min(3, option["max_requests"])
            depth = min(active + 1, option["max_requests"])
            regular = late_cpu.FuzzySlots(option, active)
            variable = late_cpu.FuzzySlots(option, active, 5, self.tail.marks_done)
            self.assertEqual(regular.capacity, active)
            self.assertEqual(regular.window(), depth)
            self.assertEqual(regular.metrics(), {})
            self.assertEqual(regular.budget, min(16 * MiB, option["ready_bytes"] // (8 * depth)))
            self.assertEqual(variable.budget, regular.budget)
            self.assertLessEqual(variable.depth, option["max_requests"])
            self.assertLessEqual(variable.depth * variable.budget * 8, option["ready_bytes"])

    def test_pre_release_blocks_at_floor_but_consumes_out_of_order_completions(self) -> None:
        pending = [(Future(), None) for _ in range(3)]
        entered = threading.Event()
        slots = late_cpu.FuzzySlots(self.opts, 3, 5, self.tail.marks_done)

        def admit() -> None:
            entered.set()
            slots.admit(pending)

        with ThreadPoolExecutor(max_workers=1) as pool:
            work = pool.submit(admit)
            try:
                self.assertTrue(entered.wait(timeout=5))
                self.assertFalse(work.done())
                pending[2][0].set_result(True)
                work.result(timeout=5)
                self.assertFalse(pending[0][0].done())
                self.assertEqual(slots.peak_before, 3)
                self.tail.marks_done.set()
                slots.admit([*pending, (Future(), None), (Future(), None)])
                self.assertEqual((slots.peak_after, slots.post_release_jobs), (5, 1))
            finally:
                for job, _ in pending:
                    if not job.done():
                        job.set_result(True)
