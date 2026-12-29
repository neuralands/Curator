# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Product wire bytes and checks against the original source cohort implementation."""

import json
import unittest
from datetime import UTC, datetime
from decimal import Decimal

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic.feed import _row_size
from curator_pretrain.infra.product_diagnostic.frame_json import FrameJSON
from curator_pretrain.stages.s01_normalize.source_preparation import source_cohort


class FrameJSONTests(unittest.TestCase):
    def test_bytes_cohort_and_limits(self) -> None:
        codec = FrameJSON(1 << 20)
        values = [
            "a" * 4095,
            "a" * 4096,
            "中文𝄞" * 4096,
            "".join(map(chr, range(128))) * 100,
            "".join(map(chr, range(127))) * 100,
            "\ud801" * 4096,
            '\\"\r\n\t' * 2048,
        ]
        records = []
        for index, text in enumerate(values):
            row = {
                "text": text,
                "x": [True, 3, None, -0.0, float("nan"), 1.1e-20, 10**80, Decimal("3.14159")],
                "a": {"date": datetime(2026, 1, 2, tzinfo=UTC), "a": "a"},
                "a\x7f": b"\x01",
                "b": text,
            }
            expected = len(json.dumps(row, ensure_ascii=True, default=str).encode())
            self.assertEqual(_row_size(row, {"max_record_bytes": expected}, codec), expected)
            with self.assertRaises(ContractError):
                _row_size(row, {"max_record_bytes": expected - 1}, codec)
            records.append(({"row_index": index}, row, None if index % 2 else "error"))
        self.assertEqual(codec.cohort(iter(records)), source_cohort(iter(records)))
        self.assertEqual(codec.cohort(iter([])), source_cohort(iter([])))
        self.assertLessEqual(codec.held, codec.limit)
        self.assertGreater(codec.release()[0], 0)
        self.assertEqual(codec.held, 0)
        self.assertEqual(codec.release(), (0, 0))

    def test_recheck_after_mutation_and_reordering(self) -> None:
        codec = FrameJSON(1 << 20)
        rows = [({"i": i}, {"b": "y" * 9000, "a": [i]}, None) for i in range(2)]
        before = codec.cohort(rows)
        for change in (
            lambda: rows[0][1]["a"].append(3),
            lambda: rows[0][1].update(b="x" * 9000),
            lambda: rows[0][0].update(i=4),
            lambda: rows[0][1].pop("b"),
            rows.reverse,
        ):
            change()
            after = codec.cohort(rows)
            self.assertNotEqual(after, before)
            self.assertEqual(after, source_cohort(rows))
            before = after

    def test_budget_decline_and_unusual_columns(self) -> None:
        codec = FrameJSON(1024)
        row = {"nested": {"t": "Q" * 9000}, "big": "Y" * 4096, "a": [1, 2]}
        self.assertEqual(codec.size(row), len(json.dumps(row)))
        records = [({}, row, None), ({}, [row, "额外"], "skip")]
        self.assertEqual(codec.cohort(records), source_cohort(records))
        self.assertEqual(codec.cohort(records), source_cohort(records))
        self.assertEqual(codec.held, 0)
        self.assertEqual(codec.release(), (0, 0))
        irregular = {2: "n", "1": "x" * 6000}
        self.assertEqual(codec.size(irregular), len(json.dumps(irregular)))
        with self.assertRaises(TypeError):
            codec.cohort([({}, irregular, None)])
