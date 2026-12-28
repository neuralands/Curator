# SPDX-License-Identifier: Apache-2.0
# Standard-library runner on the minimal CPU and GPU images.
# ruff: noqa: PT009, PT027
"""Exercise the real Arrow IPC boundary, including empty and multi-domain input."""

import json
import unittest

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.feed_columns import domain_groups, pack_text, restore_text
from curator_pretrain.infra.product_diagnostic.feed import (
    _envelope_json_bytes,
    _pack_table,
    _unpack_table,
)
from curator_pretrain.streaming.source import text_table


class ColumnTests(unittest.TestCase):
    def test_identity_order_and_values(self) -> None:
        for n in (0, 1, 5):
            with self.subTest(n=n):
                keys = pa.table(
                    {
                        "rid": pa.array(list("abcde"[:n]), pa.string()),
                        "version": pa.array(list("12345"[:n]), pa.string()),
                        "domain": pa.array(list("bcaab"[:n]), pa.string()),
                    }
                )
                rows = [
                    {"trace_record_id": row["rid"], "text": "中文" + "😀" * i, "id": row["version"]}
                    for i, row in enumerate(keys.to_pylist())
                ]
                text = text_table(rows)
                domains = keys.select(["domain"])
                compact = pack_text(keys, text, domains)
                restored, routes = restore_text(_unpack_table(_pack_table(keys)), _unpack_table(_pack_table(compact)))
                self.assertTrue(text.equals(restored))
                self.assertTrue(domains.equals(routes))
                if n:
                    wrong = keys.set_column(1, "version", pa.array(["wrong"] * n))
                    with self.assertRaises(ContractError):
                        pack_text(wrong, text, domains)
                    with self.assertRaises(ContractError):
                        restore_text(keys, compact.slice(1))
                groups = domain_groups(routes)
                if n == len("abcde"):
                    self.assertEqual(list(groups), ["a", "b", "c"])
                    self.assertEqual(pa.concat_arrays(list(groups.values())).to_pylist(), [2, 3, 0, 4, 1])
                else:
                    self.assertEqual(groups, {"b": None} if n else {})
        with self.assertRaises(ContractError):
            domain_groups(pa.table({"domain": ["a", None]}))

    def test_exact_envelope_lengths(self) -> None:
        locator = {"file_order": 3, "file": 'a"b中文.parquet', "row_group": 5, "row_index": 0}
        fixed = _envelope_json_bytes(locator, 0) - 1
        for idx in (0, 9, 10, 10000, 2**31):
            locator["row_index"] = idx
            for row in ({}, {"a": [True, None, "ç字"]}, {"b": bytes(6)}):
                actual = json.dumps((locator, row, None), ensure_ascii=True, default=str)
                expected = fixed + len(json.dumps(row, ensure_ascii=True, default=str)) + len(str(idx))
                self.assertEqual(len(actual.encode()), expected)
