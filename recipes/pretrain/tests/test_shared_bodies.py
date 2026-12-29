# SPDX-License-Identifier: Apache-2.0
# Standard-library runner on the minimal CPU and GPU images.
# ruff: noqa: PT009, PT027
"""Shared body reuse must not alias different versions, sources or baseline views."""

import hashlib
import json
import tempfile
import threading
import unittest
from collections import Counter
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic.body_cache import (
    BASELINE_FIELDS,
    SharedBodies,
    Storage,
    cache_path,
    capture,
    read_clean,
)
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import Source, encode


class BodyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.counts = Counter()
        self.storage = Storage(self.root, 1 << 25, 0)
        log = SimpleNamespace(
            settings={"memory_bytes": 1 << 20},
            lock=threading.Lock(),
            count=lambda **v: self.counts.update(v),
            access=lambda *_: nullcontext(),
        )
        self.views = SharedBodies(log, self.storage)
        self.reader = Source.__new__(Source)
        self.reader.sid = "safe"
        self.reader.cache = BodyCache(log)
        self.reader.shared_bodies = self.views
        self.clean = [
            {
                "trace_record_id": "r",
                "trace_source_locator": "{}",
                "processing_domain": "general",
                "text": "actual 正文\n",
                "id": "v",
                "source_payload_json": '{"lang":"en"}',
                "metadata": {"date": datetime(2026, 1, 2, 3, 4, 5)},  # noqa: DTZ001 - naive Parquet timestamp
            }
        ]
        self.baseline = [{k: self.clean[0][k] for k in BASELINE_FIELDS}]

    def save(self) -> tuple:
        size, block, pin, baseline, _ = capture(self.clean, self.baseline, self.storage)
        payload = encode([self.clean, self.baseline])
        self.assertEqual((size, block), (len(payload), hashlib.sha256(payload).hexdigest()))
        self.views.bind("safe", block, pin, baseline)
        return block, pin, baseline

    def test_dates_sharing_and_cold_read(self) -> None:
        block, pin, base = self.save()
        self.assertTrue(base["projected_baseline"])
        self.assertEqual(len(list(self.root.glob("*.arrow"))), 1)
        self.assertEqual(self.reader.project(block, 1)["text"].to_pylist(), [self.clean[0]["text"]])
        clean, original = self.reader.recover(block)
        self.assertEqual(clean[0]["metadata"]["date"], "2026-01-02 03:04:05")
        self.assertEqual(original, self.baseline)
        self.assertEqual(self.views.verification_rows("safe", block)[0]["source_payload_json"], '{"lang":"en"}')
        self.assertIsNone(self.views.project("other", block, 0))
        self.assertIsNone(self.views.project("safe", "0" * 64, 0))
        self.assertEqual(self.counts["shared_body_bytes"], pin["cache_bytes"])

    def test_rewrite_never_reuses_original(self) -> None:
        self.baseline[0].update(text="before cleaning", id="before")
        block, _, baseline = self.save()
        self.assertEqual(baseline["view"], "baseline")
        self.assertEqual(self.reader.project(block)["trace_content_hash"].to_pylist(), ["v"])
        self.assertEqual(self.reader.project(block, 1)["text"].to_pylist(), ["before cleaning"])
        self.assertEqual(self.reader.recover(block)[1], self.baseline)

    def test_missing_or_tampered(self) -> None:
        block, pin, _ = self.save()
        path = cache_path(self.root, block, pin)
        with path.open("r+b") as stream:
            stream.write(b"altered")
        with self.assertRaisesRegex(ContractError, "receipt mismatch"):
            self.reader.project(block)
        path.unlink()
        self.assertIsNone(self.views.project("safe", block, 0))
        path.symlink_to(self.root / "quota")
        with self.assertRaises(ContractError):
            self.views.project("safe", block, 0)

    def test_json_fallback_heterogeneous(self) -> None:
        self.clean.append({**self.clean[0], "trace_record_id": "other", "metadata": "untyped"})
        block, pin, _ = self.save()
        self.assertEqual(pin["format"], "json")
        self.assertEqual(read_clean(self.root, block, pin), json.loads(encode(self.clean)))

    def test_empty_and_exhausted_cache(self) -> None:
        self.assertEqual(capture([], [], self.storage)[2:4], (None, None))
        for cap, free in [(1, 0), (1 << 22, 1 << 60)]:
            result = capture(self.clean, self.baseline, Storage(self.root, cap, free))
            self.assertEqual(result[2:4], (None, None))
        self.assertFalse(list(self.root.glob("*.arrow")))

    def test_arrow_memory_charged_once_and_released(self) -> None:
        cache = self.reader.cache
        table = pa.table({"id": [1, 2, 3]})
        size = table.get_total_buffer_size()
        cache.column_limit = size
        for side in (0, 1):
            cache.remember(("a", side), table)
        self.assertEqual(cache.column_bytes, size)
        self.assertEqual(len(cache.columns), 2)
        cache.remember(("b", 0), pa.table({"id": [1, 2, 3]}))
        self.assertEqual(cache.column_bytes, size)
        self.assertEqual(len(cache.columns), 1)
        self.assertEqual(len(cache.column_refs), 1)
