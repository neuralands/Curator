# SPDX-License-Identifier: Apache-2.0
# Standard-library tests also run in the frozen runtime without adding pytest.
# ruff: noqa: PT009, PT027
"""Per-file detection lookups preserve mappings without repeated source-wide scans."""

import json
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ArtifactRef, ContractError
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.stages.s02_curation.file_detection import DetectionIndex


class DetectionFileLookupTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.store = ArtifactStore(self.root / "tracking", read_batch_rows=64)
        folder = self.store.root / "input/data"
        folder.mkdir(parents=True)
        for file in range(16):
            rows = []
            for row in range(256):
                text = f"document {file}:{row}"
                rows.append(
                    {
                        "text": text,
                        "trace_record_id": f"record-{file:03d}-{row:03d}",
                        "trace_content_hash": content_id(text),
                        "trace_source_id": "source",
                        "trace_source_locator": json.dumps({"file_order": file, "row_group": 0, "row_index": row}),
                    }
                )
            pq.write_table(pa.Table.from_pylist(rows), folder / f"part-{file:06d}.parquet")
        self.index = DetectionIndex(self.root / "index", cache_kib=16384, quota_bytes=64 * 1024 * 1024)
        self.addCleanup(self.index.close)
        self.statements = []
        self.index.db.set_trace_callback(self.statements.append)
        self.index.prepare(self.store, ArtifactRef("fixture", "input", "unused-by-projection"), normalized=False)

    def test_preparation_does_not_commit_for_each_decode_batch(self):
        self.assertEqual(sum(statement == "COMMIT" for statement in self.statements), 1)

    def test_unflushed_pages_still_count_towards_the_scratch_quota(self):
        index = DetectionIndex(self.root / "small-index", cache_kib=16384, quota_bytes=64 * 1024 * 1024)
        self.addCleanup(index.close)
        index.quota_bytes = index.path.stat().st_size + 4096
        with self.assertRaisesRegex(ContractError, "scratch quota exhausted"):
            index.prepare(self.store, ArtifactRef("fixture", "input", "unused-by-projection"), normalized=False)
        self.assertLessEqual(index.path.stat().st_size, index.quota_bytes)

    def test_ordered_file_queries_keep_results_with_substantially_less_sql_work(self):
        def query(index_hint: str) -> tuple[list, int]:
            ticks = 0

            def progress() -> int:
                nonlocal ticks
                ticks += 1
                return 0

            self.index.db.set_progress_handler(progress, 100)
            try:
                result = [
                    self.index.db.execute(
                        f"SELECT numeric_id,identity,row FROM documents {index_hint} WHERE file=? ORDER BY row",  # noqa: S608 -- only fixed hints supplied below.
                        (file,),
                    ).fetchall()
                    for file in range(16)
                ]
            finally:
                self.index.db.set_progress_handler(None, 0)
            return result, ticks

        scanned, scan_ticks = query("NOT INDEXED")
        indexed, index_ticks = query("")
        self.assertEqual(indexed, scanned)
        self.assertLess(index_ticks * 4, scan_ticks)

    def test_native_id_maps_cover_every_file_row_and_preserve_numeric_priority(self):
        from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

        tasks = self.index.native_input_tasks(target_bytes=64 * 1024 * 1024, shard_rows=64)
        records = []
        for task in tasks:
            spec = task._metadata["native_occurrence_mapping"]
            table = pq.read_table(spec["path"])
            self.assertEqual(table.num_rows, spec["rows"])
            records.extend(
                zip(table[CURATOR_DEDUP_ID_STR].to_pylist(), table["trace_record_id"].to_pylist(), strict=True)
            )
        self.assertEqual(
            sorted(records),
            [(file * 256 + row, f"record-{file:03d}-{row:03d}") for file in range(16) for row in range(256)],
        )


if __name__ == "__main__":
    unittest.main()
