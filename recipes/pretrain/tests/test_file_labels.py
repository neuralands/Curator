# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Compare the private label path with the unmodified core validator after physical sharding."""

import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core import file_labels
from curator_pretrain.core.artifacts import Snapshot, file_sha256
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_diagnostic.column_writer import ColumnWriter
from curator_pretrain.infra.product_diagnostic.file_labels import LabelPipeline, audit
from curator_pretrain.infra.product_diagnostic.inventory import PipelinedCopy, inventory


class LabelTests(unittest.TestCase):
    def setUp(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.src, self.dest = root / "staging", root / "private"
        self.src.mkdir()
        app = SimpleNamespace(operation="stream:test", artifact_id="private-test")
        self.snapshot = Snapshot(None, app, "test", self.src)
        self.snapshot._artifact_io_settings = {"parquet_batch_rows": 2}
        self.meta = {"diagnostic_only": True, "level": "L2", "logical_contract": "logical-l1-v2"}
        self.manifest = {"metadata": self.meta, "artifact_id": app.artifact_id}
        self.transfer = self.enterContext(PipelinedCopy(self.src, self.dest, workers=2))
        self.pool = self.enterContext(ThreadPoolExecutor(max_workers=2))
        labels = LabelPipeline(self.snapshot, self.meta, self.pool, self.transfer, workers=2)
        config = {"writer_bytes": 1 << 20, "writer_target_bytes": 1, "open_files": 16}
        writer = ColumnWriter(self.snapshot, config, adopted=labels.submit)
        writer.file_rows = 2
        writer.write("decisions", "example", pa.table({"rid": ["a", "b", "c", "d", "e"], "keep": [True] * 5}))
        writer.close()
        self.items = inventory(self.snapshot, self.meta, workers=2, receipts=labels.finish())
        self.facts = {item["path"]: item for item in self.items}

    def test_rolled_files_each_have_matching_labels_before_and_after_publish(self) -> None:
        audit(self.snapshot, self.meta, self.items, pool=self.pool, workers=2)
        file_labels.validate_file_labels(self.src, self.manifest, self.facts, required=True)
        self.transfer.finish(
            self.items,
            lambda sha: {
                "status": "diagnostic_l2_payload_audited",
                "inventory_sha256": sha,
                "input_refs": [],
                "formal_l2_satisfied": False,
                "eligible_for_training": False,
            },
        )
        file_labels.validate_file_labels(self.dest, self.manifest, self.facts, required=True)
        index = pq.read_table(self.dest / file_labels.INDEX)
        self.assertEqual(index["target_rows"].to_pylist(), [2, 2, 1])
        self.assertEqual(index["labels_rows"].to_pylist(), [2, 2, 1])
        self.assertEqual(len(set(index["labels_path"].to_pylist())), 3)

    def test_swapping_sidecars_is_rejected_even_with_updated_file_digests(self) -> None:
        index = pq.read_table(self.src / file_labels.INDEX)
        first, second = index["labels_path"].to_pylist()[:2]
        a, b = self.src / first, self.src / second
        left, right = a.read_bytes(), b.read_bytes()
        a.write_bytes(right)
        b.write_bytes(left)
        for name in (first, second):
            path = self.src / name
            self.facts[name].update(sha256=file_sha256(path), bytes=path.stat().st_size)
        with self.assertRaises(ContractError):
            audit(self.snapshot, self.meta, self.items, pool=self.pool, workers=2)
        with self.assertRaises(ContractError):
            file_labels.validate_file_labels(self.src, self.manifest, self.facts, required=True)
        self.assertFalse(self.dest.exists())
