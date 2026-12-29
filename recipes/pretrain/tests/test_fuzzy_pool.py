# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Real CPU verifier, worker receipts and pressure on interleaved Product blocks."""

import json
import tempfile
import threading
import unittest
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra import fuzzy_pool as pool
from curator_pretrain.infra.product_diagnostic.body_cache import SharedBodies, Storage, capture
from curator_pretrain.infra.product_diagnostic.late_cpu import LateCPU
from curator_pretrain.infra.product_diagnostic.projections import (
    FieldCache,
    field_names,
    projected_readers,
    remember_fields,
    verification_fields,
)
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import Source, text_table
from curator_pretrain.streaming.verification import verify


class FuzzyTests(unittest.TestCase):
    guard_round = 2

    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.db = self.enterContext(duckdb.connect(config={"threads": 1}))
        self.events = []
        self.counts = Counter()
        config = {
            "domain_hooks": {
                "general": {
                    "minimum_containment": 0.75,
                    "protect_fields": ["language"],
                    "compare_if_present": ["kind"],
                    "source_sha256": None,
                    "digest": "policy",
                }
            },
            "verification_limits": {"component_rows": 64, "pairs": 32, "component_bytes": 10000},
        }
        self.log = SimpleNamespace(
            temp=self.root,
            settings={
                "memory_bytes": 2 << 20,
                "max_rows": 64,
                "ready_batches": 3,
                "ready_bytes": 32 << 20,
                "writer_bytes": 16 << 20,
                "max_requests": 3,
            },
            run=SimpleNamespace(config=config),
            access=lambda *_: nullcontext(),
            count=lambda **v: self.counts.update(v),
            event=lambda name, **v: self.events.append((name, v)),
            lock=threading.Lock(),
        )
        self.names = field_names(config["domain_hooks"])
        self.storage = Storage(self.root, 1 << 25, 0)
        self.bodies = SharedBodies(self.log, self.storage)
        self.cache = BodyCache(self.log)
        self.fields = FieldCache(1 << 20, self.names)
        self.native = {}
        self.raw = {}
        self.requests = []
        for sid in ("web", "docs"):
            reader = self.native[sid] = Source.__new__(Source)
            reader.sid, reader.log, reader.cache = sid, self.log, self.cache
            reader.shared_bodies, reader.verification_fields = self.bodies, self.fields
        self.readers = projected_readers(self.log, self.native)

    def prepare(self, blocks: int, rounds: int, padding: int) -> None:
        for i in range(blocks):
            sid = "web" if i % 2 == 0 else "docs"
            clean = [
                {
                    "trace_record_id": f"d-{i}-{j}",
                    "id": f"v-{i}-{j}",
                    "text": f"a sample of repeated text in logical group {j} with 中文",
                    "source_payload_json": json.dumps({"language": i % 3, "kind": j, "unused": "ignored"}),
                }
                for j in range(rounds)
            ]
            # Unrequested large rows make a full frame expensive to retain.
            clean.append({**clean[0], "trace_record_id": f"padding-{i}", "text": "x" * padding})
            _, block, pin, _, _ = capture(clean, [], self.storage)
            self.bodies.bind(sid, block, pin, None)
            self.raw[block] = clean
            remember_fields(self.native[sid], block, verification_fields(clean, self.names))
            self.cache.remember((block, 0), text_table(clean))
            for j, row in enumerate(clean[:-1]):
                self.requests.append(
                    {
                        "rid": row["trace_record_id"],
                        "version": row["id"],
                        "source": sid,
                        "domain": "general",
                        "block": block,
                        "pos": j,
                        "exempt": j == 0,
                        "cluster": None if j == rounds - 1 else j,
                        "numeric_id": j * blocks + i,
                        "blocked": j == 1,
                        "guard": j == self.guard_round,
                    }
                )
        self.db.register("verification_input", pa.Table.from_pylist(self.requests[::-1]))

    def original(self, block: str) -> tuple[list[dict]]:
        return (self.raw[block],)

    def test_resident_body_has_no_duplicate_admission(self) -> None:
        self.prepare(8, 6, 8192)
        info = Counter()
        lookup = pool._Projection(self.readers, 16384, info)
        for row in sorted(self.requests, key=lambda r: r["numeric_id"]):
            self.assertEqual(lookup.fetch(row)["trace_record_id"], row["rid"])
        self.assertEqual((lookup.held, len(lookup.blocks)), (0, 0))
        self.assertEqual(info["resident_hits"], len(self.requests))
        self.assertEqual(info["recovered_blocks"], 0)
        self.assertEqual(info["evictions"], 0)
        self.assertEqual(self.counts["shared_body_reads"], 0)
        with self.assertRaisesRegex(ContractError, "Stale verification payload"):
            lookup.fetch(dict(self.requests[0], version="wrong"))

    def test_pressure_preserves_both_passes_and_ordered_pair_evidence(self) -> None:
        self.prepare(8, 20, 300000)
        expected = self.root / "expected"
        actual = self.root / "actual"
        expected.mkdir()
        actual.mkdir()
        originals = dict.fromkeys(self.readers, SimpleNamespace(recover=self.original))
        for final in (False, True):
            with self.subTest(final=final):
                serial = verify(self.log, self.db, originals, expected, final=final)
                parallel = pool._run(self.log, self.db, self.readers, actual, (2, 1 << 20), final=final)
                self.assertEqual(parallel, serial)
                info = [v for name, v in self.events if name == "p0_fuzzy_pool"][-1]
                self.assertGreater(info["gather_hits"], 0)
                self.assertLess(info["recovered_blocks"], serial["decoded_blocks"] // 2)
                self.assertLessEqual(info["peak_gather_bytes"], info["gather_reserved_bytes"])
                self.assertLessEqual(info["peak_reserved_cache_bytes"], info["cache_limit"])
                self.assertGreater(info["pair_rows"], 0)
                for table in ("verification.parquet", "pair-evidence.parquet"):
                    name = ("final-" if final else "") + table
                    self.assertEqual(
                        pq.read_table(actual / name).to_pylist(), pq.read_table(expected / name).to_pylist()
                    )
        self.assertFalse(list(self.root.glob("verify-*")))

    def test_late_credits_preserve_both_verifier_passes(self) -> None:
        self.prepare(8, 40, 1000)
        self.log.settings.update(ready_batches=8, max_requests=8, ready_bytes=1 << 30, writer_bytes=1 << 28)
        expected = self.root / "expected"
        actual = self.root / "actual"
        expected.mkdir()
        actual.mkdir()
        originals = dict.fromkeys(self.readers, SimpleNamespace(recover=self.original))
        tail = LateCPU(4, 3)
        self.log.private_late_cpu = tail
        self.log.p0_feed_drained = True
        self.log.schedule_plan = SimpleNamespace(check_workers=2)
        limits = {"cpu": 2, "pool": 8, "inflight": 8, "files": 10, "memory": 8}
        for final in (False, True):
            with self.subTest(final=final):
                serial = verify(self.log, self.db, originals, expected, final=final)
                if final:
                    tail.release_branches(self.log, ["done"])
                    tail.release_votes(self.log, [])
                    self.db.execute("SET threads=2")
                with patch.object(pool, "_limits", return_value=(limits, 1 << 20)):
                    parallel = pool.verify_global(self.log, self.db, self.readers, actual, final=final)
                self.assertEqual(parallel, serial)
                self.assertEqual(self.db.sql("SELECT current_setting('threads')").fetchone()[0], 2 if final else 1)
                info = [v for name, v in self.events if name == "p0_fuzzy_pool"][-1]
                self.assertEqual((info["base_workers"], info["workers"]), (2, 3))
                self.assertLessEqual(info["peak_pending_before_release"], 2)
                self.assertEqual(info["post_release_jobs"] > 0, final)
                self.assertLessEqual(info["max_inflight"], 4 if final else 3)
                for table in ("verification.parquet", "pair-evidence.parquet"):
                    name = ("final-" if final else "") + table
                    self.assertTrue(pq.read_table(actual / name).equals(pq.read_table(expected / name)))

    def test_gather_lazily_checks_versions_and_respects_tiny_budget(self) -> None:
        self.prepare(2, 6, 4096)
        first, second = self.requests[0], self.requests[2]
        sid, block = first["source"], first["block"]
        rows = self.readers[sid].recover(block)[0]
        info = Counter()
        window = pool._Window([[second]], 1, info)
        window.gather((sid, block), self.readers[sid], rows)
        self.assertIsNone(window.get((sid, block), self.readers[sid], second["pos"]))
        self.assertEqual(info["gather_budget_skips"], 1)
        lookup = pool._Projection(self.readers, 16384, info)
        lookup.window = pool._Window([[second]], 65536, info)
        lookup.window.gather((sid, block), self.readers[sid], rows)
        with self.assertRaisesRegex(ContractError, "Stale verification payload"):
            lookup.fetch(dict(second, rid="other"))
        self.assertEqual(info["gather_hits"], 1)

    def test_oversize_pair_budget_stays_serial(self) -> None:
        self.prepare(4, 6, 8192)
        limits = {**self.log.run.config["verification_limits"], "pairs": 1}
        info = Counter()
        lookup = pool._Projection(self.readers, 0, info)
        chunks = list(pool._chunks(self.db, 64, limits, lookup, 1 << 20))
        self.assertTrue(all(payload is None for _, payload, _ in chunks[:-1]))
        self.assertEqual(len(chunks[-1][0]), 4)
        self.assertFalse(chunks[-1][1])
        self.assertFalse(info)
