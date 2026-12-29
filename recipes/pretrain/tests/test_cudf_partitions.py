# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""CPU checks for the real spill, request, vote and fragment paths."""

import tempfile
import unittest
from collections.abc import Iterator
from contextlib import AbstractContextManager
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra import cudf_partitions as cu
from curator_pretrain.streaming.candidates import unpack
from curator_pretrain.streaming.dependencies import Dependencies
from curator_pretrain.streaming.join import _decide
from curator_pretrain.streaming.ledger import Ledger


class PartitionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.events = []
        settings = {
            "max_rows": 16,
            "gpu_workers": 2,
            "join_max_partitions": 4,
            "audit_mode": "inline",
            "reducer_workers": 1,
            "ready_batches": 2,
            "open_files": 32,
            "free_reserve_bytes": 0,
            "reducer_memory_bytes": 256 << 20,
            "reducer_spill_bytes": 128 << 20,
        }
        run = SimpleNamespace(
            run_id="cpu",
            store=SimpleNamespace(root=self.root, event=lambda _, name, **v: self.events.append((name, v))),
            config={"streaming": settings},
            coordinator_guard=lambda: None,
        )
        self.log = Ledger(run, ["cpu"])
        self.log.dependencies = Dependencies(self.log)
        self.log.candidate_devices = SimpleNamespace(limit=32 << 20, result_limit=16 << 20)
        self.db = self.enterContext(self.log.sql())
        self.window = cu.Window.for_operator(self.log, "vote")

    def sources(self, bins: int = 8) -> None:
        # Exact bucket sizes with different physical orders and an empty Mark shard.
        self.db.execute(
            """CREATE TABLE ids AS WITH data AS (SELECT i, 'd' || i AS rid FROM range(5000) t(i))
               SELECT *, 'v' || i AS version,hash(rid,0) % ? AS slot FROM data
               QUALIFY row_number() OVER (PARTITION BY slot ORDER BY i) <= 10""",
            [bins],
        )
        self.db.execute("""
            CREATE VIEW selected AS SELECT rid,version,'general' AS domain,'train' AS role FROM ids;
            CREATE VIEW exacts AS SELECT rid,version,i AS global_id,'general' AS protection,
                IF(i%5=0,'other',rid) AS exact_rep FROM ids ORDER BY i DESC;
            CREATE VIEW fuzzy AS SELECT rid,version,'general' AS domain, IF(i%7=0,'alt',rid) AS fuzzy_rep,
                i%11=0 AS retained,i%23=0 AS removed FROM ids ORDER BY i;
            CREATE VIEW marks AS SELECT rid,version,'general' AS scope,
                struct_pack(contaminated := i%3=0, evidence := [i, i+1]) AS result FROM ids WHERE slot>0
            """)

    def partition(self) -> AbstractContextManager[Iterator[cu.Partition]]:
        return cu.partitions(self.log, self.db, cu.VOTE_QUERIES, "selected", "rid", self.window.rows)

    def test_vote_uses_new_digits_and_keeps_all_joins_and_evidence(self) -> None:
        self.sources()
        expected = self.root / "direct.parquet"
        _decide(self.db, expected, self.window.rows, "union")
        self.db.execute("DROP VIEW vote_input")
        with self.partition() as it:
            leaves = list(it)
            self.assertEqual(sorted(p.rows for p in leaves), [10] * 8)
            self.assertEqual({p.fanouts for p in leaves}, {(4, 2)})
            votes = []
            # Exercise independent completion order on CPU, including full SQL evidence and sealing.
            for p in reversed(leaves):
                p.bind(self.db, "cu_part_")
                request, spec = cu._vote_request(self.log, self.db, self.window, "union", p)
                tables = {k: unpack(request[k][0].as_py()) for k in cu.VOTE_QUERIES}
                ids = sorted(tables["selected"]["rid"].to_pylist())
                for key in ("exacts", "fuzzy"):
                    self.assertEqual(ids, sorted(tables[key]["rid"].to_pylist()))
                self.assertEqual([] if p.key == (0, 0) else ids, sorted(tables["marks"]["rid"].to_pylist()))
                self.assertEqual(spec["partition_return_bytes"], self.window.return_bytes)
                self.assertLessEqual(request.nbytes, self.window.request_bytes)
                self.assertNotIn("result", tables["marks"].column_names)
                path, _ = cu._seal_vote(self.log, self.db, p, None, None, "union", ["inputs"])
                receipt = self.log.verify(path.parent, fresh=True)
                self.assertEqual(receipt["key"][3:], [list(p.key), [4, 2]])
                votes.append(pq.read_table(path))
                p.discard()
            self.assertEqual(
                pa.concat_tables(votes).sort_by("rid").to_pylist(), pq.read_table(expected).sort_by("rid").to_pylist()
            )
        self.assertFalse(list(self.log.temp.glob("cudf-*")))

    def test_non_binary_bucket_radices(self) -> None:
        self.sources(bins=18)
        self.log.settings["join_max_partitions"] = 3
        with self.partition() as it:
            leaves = list(it)
            self.assertEqual(len({p.key for p in leaves}), 18)
            self.assertEqual({p.fanouts for p in leaves}, {(3, 3, 2)})
            self.assertEqual({p.rows for p in leaves}, {10})

    def test_stalled_split_stops_and_retains_fallback(self) -> None:
        query = {"selected": "SELECT 'one-key' AS rid FROM range(70)"}
        with cu.partitions(self.log, self.db, query, "selected", "rid", 16) as it:
            (part,) = it
            self.assertEqual(part.rows, 70)
            self.assertEqual(len(part.key), 1)
            self.assertIsNone(cu._vote_request(self.log, self.db, self.window, "union", part))
            self.assertEqual(self.events[-1][1]["reason"], "row_limit")
            self.assertEqual(self.log.counters["cudf_vote_stalled_splits"], 1)

    def test_small_path_and_unchanged_byte_and_null_limits(self) -> None:
        self.sources(bins=1)
        with self.partition() as it:
            (part,) = it
            self.assertEqual(part.fanouts, ())
            part.bind(self.db, "cu_part_")
            self.assertIsNone(cu._vote_request(self.log, self.db, cu.Window(16, 32, 64), "union", part))
            self.assertEqual(self.events[-1][1]["reason"], "row_or_byte_limit")
            self.db.execute(
                "CREATE OR REPLACE VIEW cu_part_selected AS SELECT NULL::VARCHAR AS rid,* EXCLUDE(rid) FROM selected"
            )
            self.assertIsNone(cu._vote_request(self.log, self.db, self.window, "union", part))
            self.assertEqual(self.events[-1][1]["reason"], "sql_null_semantics")

    def test_empty_and_interrupted_cleanup(self) -> None:
        with cu.partitions(self.log, self.db, {"a": "SELECT 'key' rid WHERE false"}, "a", "rid", 1) as it:
            self.assertEqual(list(it), [])
        self.sources()
        with self.assertRaisesRegex(ContractError, "injected"), self.partition() as it:
            next(it).bind(self.db, "cu_part_")
            msg = "injected"
            raise ContractError(msg)
        self.assertFalse(list(self.log.temp.glob("cudf-*")))
        self.assertEqual(self.log.io_active, 0)

    def test_cpu_fallback_merges_reverse_completions_and_audits_receipts(self) -> None:
        self.sources()
        self.log.settings["audit_mode"] = "deferred"
        # A null scope forces SQL semantics in every leaf. Keep ordinary
        # valid Mark evidence, too, to exercise real joins on the fallback.
        self.db.execute("""
            CREATE TABLE original_marks AS SELECT * FROM marks;
            CREATE OR REPLACE VIEW marks AS SELECT * FROM original_marks UNION ALL
                SELECT rid,version,NULL::VARCHAR,struct_pack(contaminated := false,evidence := [i])
                FROM ids QUALIFY row_number() OVER(PARTITION BY slot ORDER BY i)=1
            """)
        expected = self.root / "direct.parquet"
        _decide(self.db, expected, self.window.rows, "union")
        self.db.execute("DROP VIEW vote_input")

        def cpu_only(operator: str, requests: Iterator[tuple]) -> Iterator[tuple]:
            self.assertEqual(operator, "trial_vote")
            for request, _, part in reversed(list(requests)):
                self.assertIsNone(request)
                yield None, part, None

        self.log.candidate_devices.map_batches = cpu_only
        destination = self.root / "fallback"
        destination.mkdir()
        cu.vote(self.log, self.db, destination, "union", ["inputs"])
        self.assertEqual(
            pq.read_table(destination / "votes.parquet").sort_by("rid").to_pylist(),
            pq.read_table(expected).sort_by("rid").to_pylist(),
        )
        self.assertEqual(pq.read_table(destination / "partition-index.parquet")["rows"].to_pylist(), [10] * 8)
        summary = [event for name, event in self.events if name == "cudf_partition_summary"][-1]
        self.assertEqual((summary["gpu_rows"], summary["cpu_rows"]), (0, 80))
        self.assertTrue(self.log.deferred)
        self.log.flush_audit()
        self.assertFalse(self.log.deferred)
