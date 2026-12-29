# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Physical shard limits must not drop rows or cross logical streams."""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import Snapshot, file_sha256
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic.column_writer import ColumnWriter


class ColumnWriterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.snapshot = Snapshot(None, SimpleNamespace(operation="stream:test"), "test", self.root)
        self.adopted = []
        self.writer = ColumnWriter(
            self.snapshot,
            {"writer_bytes": 1 << 20, "writer_target_bytes": 1, "open_files": 32, "transform_workers": 2},
            self.adopted.extend,
        )
        self.writer.file_rows = 3

    def test_one_large_batch_spans_shards_and_fills_the_current_one(self) -> None:
        self.writer.write("decisions", "a", pa.table({"pos": [0], "note": ["正文"]}))
        self.writer.write("decisions", "a", pa.table({"note": ["正文"] * 7, "pos": list(range(1, 8))}))
        self.writer.close()
        tables = [pq.read_table(path) for path in self.adopted]
        self.assertEqual([len(t) for t in tables], [3, 3, 2])
        self.assertEqual([i for table in tables for i in table["pos"].to_pylist()], list(range(8)))
        self.assertEqual(self.snapshot.counts["decisions"], 8)
        for path in self.adopted:
            self.assertEqual(self.snapshot._written_digests[path][1], file_sha256(path))

    def test_source_channel_and_schema_split_and_large_record_is_intact(self) -> None:
        self.writer.file_target = 1 << 20
        large = "新" * (1 << 20)
        for channel, source, value in [
            ("rejected", "a", 3),
            ("rejected", "a", large),
            ("rejected", "b", "b"),
            ("decisions", "b", "b"),
        ]:
            self.writer.write(channel, source, pa.table({"item": [value]}))
        self.writer.close()
        self.assertEqual(len(self.adopted), 4)
        rows = [pq.read_table(file)["item"][0].as_py() for file in self.adopted]
        self.assertCountEqual(rows, [3, large, "b", "b"])

    def test_buffered_incompatible_arrow_types_keep_original_values(self) -> None:
        self.writer.target = self.writer.cap
        original = [1, "abc", b"xyz", 1.5]
        for value in original:
            self.writer.write("rejected", "same", pa.table({"item": [value]}))
        self.writer.close()
        tables = [pq.read_table(file) for file in self.adopted]
        self.assertEqual([row for t in tables for row in t["item"].to_pylist()], original)
        self.assertEqual([t["item"].type for t in tables], [pa.int64(), pa.string(), pa.binary(), pa.float64()])

    def test_buffered_tables_keep_field_metadata_separate(self) -> None:
        self.writer.target = self.writer.cap
        for revision in (b"a", b"b"):
            field = pa.field("n", pa.int64(), metadata={b"revision": revision})
            self.writer.write("decisions", "source", pa.table({"n": [2]}, schema=pa.schema([field])))
        self.writer.close()
        self.assertEqual([pq.read_schema(p).field("n").metadata[b"revision"] for p in self.adopted], [b"a", b"b"])

    def test_compatible_flushes_combine_without_changing_rows(self) -> None:
        self.writer.file_rows = 100
        expected = [{"rid": str(i), "value": i} for i in range(4)]
        for i, row in enumerate(expected):
            order = ("rid", "value") if i % 2 == 0 else ("value", "rid")
            self.writer.write("decisions", "source", pa.table({k: [row[k]] for k in order}))
        self.writer.close()
        self.assertEqual(len(self.adopted), 1)
        self.assertEqual(pq.read_table(self.adopted[0]).to_pylist(), expected)

    def test_invalid_row_limit_does_not_start_a_write(self) -> None:
        self.writer.file_rows = 0
        with self.assertRaisesRegex(ContractError, "row limit"):
            self.writer.write("decisions", "a", pa.table({"pos": [0]}))
        self.assertFalse(self.writer.files)
