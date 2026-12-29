# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009
"""One field cache lives across source completion and is still charged after feed."""

import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from curator_pretrain.infra.product_diagnostic.feed import FeedSession
from curator_pretrain.streaming.ledger import BodyCache


class FeedSessionTests(unittest.TestCase):
    def test_field_reservation_survives_worker_drain(self) -> None:
        events = []
        plan = SimpleNamespace(
            feed_workers=2,
            feed_reserved_bytes=32 << 20,
            projection_reserved_bytes=8 << 20,
            field_cache_bytes=5 << 20,
            cache_bytes=16 << 20,
        )
        settings = {
            "ready_batches": 2,
            "ready_bytes": 1 << 20,
            "memory_bytes": 8 << 20,
            "free_reserve_bytes": 0,
            "reducer_workers": 1,
            "reducer_spill_bytes": 1 << 20,
            "stall_timeout_s": 60,
        }
        room = 64 << 20
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            log = SimpleNamespace(
                settings=settings,
                temp=Path(directory),
                global_fuzzy_headroom=room,
                schedule_plan=plan,
                event=lambda name, **data: events.append((name, data)),
                run=SimpleNamespace(store=object(), config={"domain_hooks": {"a": {"protect_fields": ["k"]}}}),
            )
            session = FeedSession(SimpleNamespace(log=log, opts=settings, stack=stack, cache=BodyCache(log)))
            session.start([{"source_id": "a"}, {"source_id": "b"}])
            self.assertEqual(
                log.global_fuzzy_headroom, room - plan.feed_reserved_bytes - plan.projection_reserved_bytes
            )
            self.assertEqual(session.field_cache.limit, plan.field_cache_bytes)
            self.assertEqual(session.field_cache.names, ("k",))
            table = pa.table({"fields": [b'{"k":1}']})
            session.field_cache.remember("a", "block", table)
            session.done("a")
            self.assertIsNotNone(session.pool)
            session.done("b")
            self.assertIsNone(session.pool)
            self.assertTrue(log.p0_feed_drained)
            self.assertEqual(log.global_fuzzy_headroom, room - plan.projection_reserved_bytes)
            self.assertIs(session.field_cache.get("a", "block"), table)
            self.assertIsNone(session.field_cache.get("b", "block"))
            self.assertEqual(events[0][1]["field_cache_bytes"], plan.field_cache_bytes)
