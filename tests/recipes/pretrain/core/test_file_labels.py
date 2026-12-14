# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009
"""Verify bounded row groups against the original label projection."""

import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain.core import file_labels
from curator_pretrain.core.contracts import file_sha256


class LabelGroupTests(unittest.TestCase):
    def _roundtrip(self, table: pa.Table, batch_rows: int) -> list[int]:
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            (folder / "data").mkdir()
            pq.write_table(table, folder / "data/part.parquet", row_group_size=7)
            metadata = {"level": "L1", "file_label_schema_version": file_labels.SCHEMA}
            file_labels.write_file_labels(folder, metadata, "artifact_test", batch_rows=batch_rows)
            manifest = {"metadata": metadata, "artifact_id": "artifact_test"}
            inventory = {
                path.relative_to(folder).as_posix(): {
                    "sha256": file_sha256(path),
                    "bytes": path.stat().st_size,
                    "rows": pq.read_metadata(path).num_rows,
                }
                for path in folder.rglob("*.parquet")
            }
            file_labels.validate_file_labels(folder, manifest, inventory, required=True)
            path = folder / "labels/data/part.parquet"
            self.assertTrue(pq.read_table(path).equals(table.drop(["text"])))
            info = pq.read_metadata(path)
            return [info.row_group(i).num_rows for i in range(info.num_row_groups)]

    def test_small_decode_batches_share_row_groups_without_changing_values(self):
        topics = [["topic", str(i)] if i % 3 else None for i in range(2051)]
        table = pa.table({"trace_record_id": range(len(topics)), "topics": topics, "text": ["value"] * len(topics)})
        self.assertEqual(self._roundtrip(table, 8), [1024, 1024, 3])

    def test_large_decode_batch_is_split_at_the_row_limit(self):
        table = pa.table({"trace_record_id": range(2049), "text": ["body"] * 2049})
        self.assertEqual(self._roundtrip(table, 4096), [1024, 1024, 1])

    def test_large_variable_width_labels_flush_pending_rows_in_order(self):
        values = ["x", "a" * 2_300_000, "b" * 2_300_000, "c" * 4_300_000, "y", None]
        table = pa.table({"id": range(len(values)), "trace_label": values, "text": ["value"] * len(values)})
        self.assertEqual(self._roundtrip(table, 1), [2, 1, 1, 2])

    def test_empty_projection_has_no_spurious_group(self):
        table = pa.table({"trace_record_id": pa.array([], type=pa.string()), "text": pa.array([], type=pa.string())})
        self.assertEqual(self._roundtrip(table, 8), [])
