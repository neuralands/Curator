# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""A resident field projection can outlive text but never its run, policy or receipt."""

import json
import sys
import tempfile
import threading
import unittest
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic.body_cache import SharedBodies, Storage, cache_path, capture
from curator_pretrain.infra.product_diagnostic.projections import (
    FieldCache,
    VerificationReader,
    field_names,
    remember_fields,
    verification_fields,
)
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import Source


class ProjectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.counts = Counter()
        self.log = SimpleNamespace(
            settings={"memory_bytes": 1 << 20},
            lock=threading.Lock(),
            count=lambda **v: self.counts.update(v),
            access=lambda *_: nullcontext(),
        )
        self.source = Source.__new__(Source)
        self.source.sid, self.source.log = "source", self.log
        self.source.cache = BodyCache(self.log)
        self.storage = Storage(self.root, 1 << 24, 0)
        self.source.shared_bodies = SharedBodies(self.log, self.storage)
        self.names = ("kind",)
        self.shelf = self.source.verification_fields = FieldCache(2048, self.names)
        self.reader = VerificationReader(self.source, self.log, self.names)
        self.clean = [
            {
                "id": "v1",
                "trace_record_id": "rid",
                "text": "检查正文",
                "source_payload_json": '{"kind":"中文","extra":true}',
            }
        ]
        _, self.block, self.pin, _, _ = capture(self.clean, [], self.storage)
        self.source.shared_bodies.bind(self.source.sid, self.block, self.pin, None)
        self.fields = verification_fields(self.clean, self.names)
        remember_fields(self.source, self.block, self.fields)

    def test_text_miss_reads_authenticated_projection_only_once(self) -> None:
        record = self.reader.recover(self.block)[0][0]
        self.assertEqual(json.loads(record["source_payload_json"]), {"kind": "中文"})
        self.assertEqual(record["text"], "检查正文")
        self.assertEqual(self.reader.recover(self.block)[0][0], record)
        self.assertEqual(self.counts["shared_body_reads"], 1)
        self.assertEqual(self.counts["p0_verify_field_reuses"], 1)
        self.assertEqual(self.counts["p0_verify_projection_hits"], 1)

    def test_cross_policy_and_source_isolation_and_budget(self) -> None:
        self.assertIsNone(self.shelf.get("other", self.block))
        self.assertIsNone(self.shelf.get("source", "other-block"))
        self.assertIsNone(FieldCache(2048, self.names).get("source", self.block))
        other = VerificationReader(self.source, self.log, ("extra",))
        self.assertEqual(json.loads(other.recover(self.block)[0][0]["source_payload_json"]), {"extra": True})
        self.assertEqual(self.counts["p0_verify_field_reuses"], 0)
        self.assertEqual(json.loads(self.reader.recover(self.block)[0][0]["source_payload_json"]), {"kind": "中文"})
        remember_fields(self.source, "another", self.fields)
        self.assertEqual(self.counts["p0_verify_field_evictions"], 1)
        self.assertLessEqual(self.shelf.held, self.shelf.limit)
        self.assertIsNone(self.shelf.get("source", self.block))
        self.assertEqual(self.reader.recover(self.block)[0][0]["id"], "v1")
        self.assertEqual(self.counts["shared_body_reads"], 2)
        tiny = FieldCache(1, self.names)
        tiny.remember("source", self.block, self.fields)
        self.assertEqual(tiny.held, 0)

    def test_cached_fields_do_not_hide_damaged_text(self) -> None:
        path = cache_path(self.root, self.block, self.pin)
        with path.open("r+b") as stream:
            stream.write(b"tampered")
        with self.assertRaisesRegex(ContractError, "receipt mismatch"):
            self.reader.recover(self.block)
        self.assertEqual(self.counts["p0_verify_field_reuses"], 0)

    def test_without_shelf_reuse_never_crosses_field_sets(self) -> None:
        del self.source.verification_fields
        for names, expected in (
            (self.names, {"kind": "中文"}),
            (("extra",), {"extra": True}),
            (self.names, {"kind": "中文"}),
        ):
            reader = VerificationReader(self.source, self.log, names)
            payload = reader.recover(self.block)[0][0]["source_payload_json"]
            self.assertEqual(json.loads(payload), expected)
        self.assertEqual(self.counts["p0_verify_projection_hits"], 1)


class ProjectedJSONTests(unittest.TestCase):
    def test_nested_and_large_json_with_policy_context(self) -> None:
        names = field_names(
            {"x": {"protect_fields": ["book"], "compare_if_present": ["date"], "context_fields": ["ctx"]}}
        )
        self.assertEqual(names, ("book", "ctx", "date"))
        rows = [
            {
                "source_payload_json": json.dumps(
                    {"text": "跳过" * 5010, "book": 10**101, "ctx": {"a": [None, -0.0, 1e77]}}
                )
            },
            {"source_payload_json": json.dumps({"date": "𝄞", "extra": "x" * 4600, "ctx": [True, False]})},
            {"source_payload_json": json.dumps({"date": float("nan"), "book": "q" * 8100})},
            {"source_payload_json": json.dumps({"book": "\ud800", "text": "_" * 8100})},
            {"source_payload_json": json.dumps(["x" * 4700])},
            {"source_payload_json": {"ctx": "value"}},
            {"source_payload_json": None},
            {"source_payload_json": '{"text":"' + "z" * 9000 + '","book":1,"book":2}'},
        ]
        expected = verification_fields(rows, names)
        self.assertTrue(verification_fields(rows, names, native=True).equals(expected))
        limit = expected.get_total_buffer_size()
        self.assertTrue(verification_fields(rows, names, max_bytes=limit, native=True).equals(expected))
        self.assertIsNone(verification_fields(rows, names, max_bytes=limit - 1, native=True))

    def test_bad_json_in_unused_field_still_fails(self) -> None:
        for tail in ['"abc', "01", '{"z":12,}', '"\\q"']:
            rows = [{"source_payload_json": '{"text":"' + "a" * 7500 + '","unused":' + tail + "}"}]
            with self.assertRaises(ValueError):
                verification_fields(rows, ("id",), native=True)

    @unittest.skipUnless(sys.get_int_max_str_digits(), "no integer digit limit")
    def test_skipped_integer_obeys_the_original_json_limit(self) -> None:
        number = "9" * (sys.get_int_max_str_digits() + 1)
        for value in (number, '[{"invalid":' + number + "}]", number + ',"unused":0'):
            row = {"source_payload_json": '{"text":"' + "a" * 5000 + '","unused":' + value + "}"}
            for native in (False, True):
                with self.subTest(native=native), self.assertRaises(ValueError):
                    verification_fields([row], ("kind",), native=native)
