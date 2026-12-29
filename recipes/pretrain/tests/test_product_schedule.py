# SPDX-License-Identifier: Apache-2.0
# Standard-library runner on the minimal CPU and GPU images.
# ruff: noqa: PT009, PT027
"""Exercise actual driver budgets, DuckDB concurrency and storage selection."""

import json
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_schedule import GIB, MIB, options, plan
from curator_pretrain.streaming.join import _resolve
from curator_pretrain.streaming.ledger import Ledger


class ScheduleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        defaults = Path(__file__).parents[1] / "configs/execution/streaming.json"
        self.opts = json.loads(defaults.read_text())
        self.config = {
            "pipeline_mode": "product",
            "candidate_backend": "duckdb",
            "tracking_root": str(self.root),
            "streaming": self.opts,
            "execution": {"batch_decoded_bytes": 64 * MIB},
            "resolved_domain_plan": {"policies": {"general": {"decontamination": {"gpu": {"batch_bytes": 32 * MIB}}}}},
        }

    def large(self) -> None:
        self.opts.update(
            ray_cpus=12,
            host_budget_bytes=104 * GIB,
            open_files=144,
            ready_bytes=GIB,
            prefetch_depth=28,
            ready_batches=24,
            max_requests=12,
            transform_workers=11,
            writer_bytes=768 * MIB,
            reducer_memory_bytes=8 * GIB,
            reducer_spill_bytes=24 * GIB,
            reducer_workers=3,
            memory_bytes=32 * GIB,
        )
        self.config["product_execution"] = {
            "parallel_feed": True,
            "waves": 3,
            "body_cache_bytes": 128 * GIB,
            "check_workers": 3,
            "sql_threads": 4,
            "local_join": True,
        }

    def test_defaults_and_small_quota_fallback(self) -> None:
        native = plan(self.config, check_host=False)
        self.assertEqual(
            (native.feed_workers, native.sql_threads, native.check_workers, native.writer_workers), (0, 1, 1, 0)
        )
        self.config["product_execution"] = {"parallel_feed": True, "body_cache_bytes": GIB}
        limited = plan(self.config, check_host=False, private_l2=True)
        self.assertEqual((limited.feed_workers, limited.writer_workers, limited.cache_bytes), (0, 1, 0))
        self.assertTrue(any("native reader" in s for s in limited.reasons))
        self.assertTrue(any("native L2" in s for s in limited.reasons))

    def test_large_phase_limits_and_resume(self) -> None:
        self.large()
        schedule = plan(self.config, check_host=False, private_l2=True)
        self.assertEqual(schedule.feed_workers, 11)
        self.assertGreater(schedule.writer_workers, 1)
        self.assertLessEqual(schedule.sql_threads * self.opts["reducer_workers"] + schedule.check_workers, 11)
        self.assertEqual(schedule.feed_sql_threads, 1)
        self.assertEqual(schedule.cache_bytes, 128 * GIB)
        self.assertEqual(plan(self.config, check_host=False, resuming=True).feed_workers, 0)
        self.assertEqual(plan(self.config, check_host=False, ray_cpus=4).feed_workers, 3)
        self.opts["max_requests"] = 8
        self.assertEqual(plan(self.config, check_host=False).feed_workers, 8)
        self.opts["max_requests"] = 12
        self.opts["gpu_workers"] = 3
        self.assertLessEqual(plan(self.config, check_host=False).feed_workers, 9)

    def test_single_gpu_with_six_cpus(self) -> None:
        self.large()
        self.opts.update(ray_cpus=6, transform_workers=5)
        schedule = plan(self.config, check_host=False, private_l2=True)
        self.assertEqual((schedule.feed_workers, schedule.writer_workers), (5, 5))
        self.assertEqual((schedule.check_workers, schedule.sql_threads), (2, 1))
        self.assertEqual(schedule.sql_threads * self.opts["reducer_workers"] + schedule.check_workers, 5)
        self.opts["ray_cpus"] = 4
        self.assertEqual(plan(self.config, check_host=False).check_workers, 1)

    def test_field_cache_is_one_driver_reservation_with_no_worker_displacement(self) -> None:
        self.large()
        base = plan(self.config, check_host=False)
        self.assertEqual(base.field_cache_bytes, 0)
        self.config["product_execution"]["fuzzy_pool"] = True
        plan_one = plan(self.config, check_host=False)
        self.assertGreater(plan_one.field_cache_bytes, 0)
        self.assertEqual(plan_one.feed_workers, base.feed_workers)
        self.assertEqual(
            plan_one.projection_reserved_bytes, base.projection_reserved_bytes + plan_one.field_cache_bytes
        )
        self.opts["gpu_workers"] = 3
        plan_many = plan(self.config, check_host=False)
        self.assertEqual(plan_many.field_cache_bytes, plan_one.field_cache_bytes)
        self.assertEqual(plan(self.config, check_host=False, resuming=True).field_cache_bytes, 0)
        self.opts["gpu_workers"] = 1
        budget = {
            "scratch_free_bytes": None,
            "effective_driver_host_budget_bytes": base.feed_reserved_bytes + base.projection_reserved_bytes,
            "driver_host_windows_bytes": 0,
        }
        tight = plan(self.config, check_host=False, budget=budget)
        self.assertEqual((tight.feed_workers, tight.field_cache_bytes), (base.feed_workers, 0))

    def test_effective_cpu_disk_and_file_limits(self) -> None:
        self.large()
        with (
            patch("curator_pretrain.infra.product_schedule.local_cpus", return_value=4),
            patch("curator_pretrain.infra.product_schedule.file_limit", return_value=200),
            patch(
                "curator_pretrain.infra.stream_resources.shutil.disk_usage",
                return_value=SimpleNamespace(free=74 * GIB),
            ),
        ):
            schedule = plan(self.config, check_host=True, private_l2=True)
            self.assertEqual((schedule.feed_workers, schedule.cache_bytes, schedule.writer_workers), (3, 0, 1))
        with (
            patch("curator_pretrain.infra.product_schedule.file_limit", return_value=4),
            self.assertRaisesRegex(ContractError, "file descriptors"),
        ):
            plan(self.config, check_host=True, budget={})

    def test_modes_are_explicit(self) -> None:
        for invalid in [
            {"unknown": True},
            {"check_workers": True},
            {"parallel_feed": 1},
            {"waves": 2},
            {"parallel_feed": True, "waves": 2, "wave_rows": 100},
            {"local_join": "yes"},
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ContractError):
                options(self.config | {"product_execution": invalid})
        with self.assertRaises(ContractError):
            options(self.config | {"pipeline_mode": "test", "product_execution": {"local_join": True}})

    def test_duckdb_uses_current_phase_threads(self) -> None:
        self.large()
        run = SimpleNamespace(config=self.config, store=SimpleNamespace(root=self.root), run_id="trial")
        log = Ledger(run, ["trial"])
        log.dependencies = SimpleNamespace(blocking=lambda *_a, **_kw: nullcontext())
        for active in ("default", "feed", "tail"):
            if active == "feed":
                log.schedule_plan = plan(self.config, check_host=False)
            if active == "tail":
                log.p0_feed_drained = True
            with log.sql(threads=4) as db:
                self.assertEqual(
                    db.execute("SELECT current_setting('threads')").fetchone()[0],
                    1 if active != "tail" else log.schedule_plan.sql_threads,
                )

    def test_join_paths_have_identical_output(self) -> None:
        self.opts.update(join_partition_rows=3, reducer_workers=1)

        def drive(rows: int, enabled: bool) -> object:
            cfg = self.config | {"product_execution": {"local_join": enabled}}
            events = []
            log = SimpleNamespace(
                settings=self.opts,
                schedule_plan=plan(cfg, check_host=False),
                event=lambda name, **kw: events.append((name, kw)),
            )
            with tempfile.TemporaryDirectory(dir=self.root) as folder, duckdb.connect(config={"threads": 1}) as db:
                scratch = Path(folder)
                dst = scratch / "output.parquet"
                db.execute(
                    """CREATE TABLE votes AS SELECT * FROM (VALUES
                   ('a','keep','a',1,true,'candidate'), ('b','duplicate','a',2,true,'candidate'),
                   ('c','duplicate','b',3,true,'candidate'), ('d','keep','d',4,true,'candidate'))
                   AS v(rid,state,next_id,priority,safe,role) LIMIT ?""",
                    [rows],
                )
                db.execute("""CREATE TABLE selected AS SELECT rid,'v' AS version,'src' AS source,'sig' AS snapshot,
                              'general' AS domain,'ref' AS block,0 AS pos,'pin' AS label_pin,
                              'mode' AS label_mode,'loc' AS locator FROM votes""")
                _resolve(log, db, scratch, dst)
                result = pq.read_table(dst).sort_by("rid")
                self.assertEqual(
                    events[0][1]["storage"],
                    "duckdb_temp" if enabled and rows <= self.opts["join_partition_rows"] else "parquet",
                )
                return result

        for rows in (0, 1, 3, 4):
            with self.subTest(rows=rows):
                self.assertTrue(drive(rows, True).equals(drive(rows, False)))
