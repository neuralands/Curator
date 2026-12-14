# SPDX-License-Identifier: Apache-2.0
# Standard-library tests also run in the frozen runtime without adding pytest.
# ruff: noqa: PT009, PT027
"""Integrity verification must remain fresh when label comparisons are reused."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain.core import file_labels
from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ArtifactRef, ContractError, canonical_json, file_sha256

from ._artifact_fixture import published_control


class ArtifactVerificationTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        _, _, _, self.ref = published_control(self.root)
        self.store = ArtifactStore(self.root, create=False)
        self.folder = self.root / self.ref.relative_path

    def test_unchanged_bytes_reuse_label_comparison_but_still_hash_every_file(self):
        with patch.object(file_labels, "validate_file_labels", wraps=file_labels.validate_file_labels) as check:
            first = self.store.verify(self.ref)
            first_bytes = self.store.verification_metrics["sha256_payload_bytes"]
            self.assertEqual(self.store.verify(self.ref), first)
            self.assertEqual(check.call_count, 1)
            self.assertEqual(self.store.verification_metrics["file_label_validations"], 1)
            self.assertEqual(self.store.verification_metrics["file_label_reuses"], 1)
            self.assertEqual(self.store.verification_metrics["sha256_payload_bytes"], first_bytes * 2)
            fresh = ArtifactStore(self.root, create=False)
            fresh.verify(self.ref)
            self.assertEqual(check.call_count, 2)

    def test_same_size_payload_tampering_is_detected_even_with_restored_mtime(self):
        self.store.verify(self.ref)
        path = next((self.folder / "reports").glob("*.parquet"))
        before = path.stat()
        payload = bytearray(path.read_bytes())
        payload[len(payload) // 2] ^= 1
        path.write_bytes(payload)
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        with self.assertRaisesRegex(ContractError, "payload mismatch"):
            self.store.verify(self.ref)

    def test_label_byte_tampering_is_detected_after_a_successful_verification(self):
        self.store.verify(self.ref)
        path = next((self.folder / "labels").rglob("*.parquet"))
        path.write_bytes(path.read_bytes() + b"tampered")
        with self.assertRaisesRegex(ContractError, "payload mismatch"):
            self.store.verify(self.ref)

    def test_reuse_rejects_a_label_replaced_by_a_symlink_to_identical_bytes(self):
        self.store.verify(self.ref)
        path = next((self.folder / "labels").rglob("*.parquet"))
        copy = self.root / "copy.parquet"
        path.rename(copy)
        path.symlink_to(copy)
        with self.assertRaisesRegex(ContractError, "symlinks"):
            self.store.verify(self.ref)

    def test_a_new_manifest_cannot_reuse_an_old_label_comparison(self):
        self.store.verify(self.ref)
        path = next((self.folder / "labels").rglob("*.parquet"))
        table = pq.read_table(path)
        rows = table.to_pylist()
        rows[0]["target_path"] = "reports/wrong.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path, compression="zstd")
        index_path = self.folder / file_labels.INDEX
        index = pq.read_table(index_path)
        index_rows = index.to_pylist()
        for item in index_rows:
            if item["labels_path"] == path.relative_to(self.folder).as_posix():
                item["labels_sha256"] = file_sha256(path)
        pq.write_table(pa.Table.from_pylist(index_rows, schema=index.schema), index_path, compression="zstd")
        inventory = self.folder / "files.jsonl"
        entries = [json.loads(line) for line in inventory.read_text().splitlines()]
        for item in entries:
            for changed_path in (path, index_path):
                if item["path"] == changed_path.relative_to(self.folder).as_posix():
                    item.update(bytes=changed_path.stat().st_size, sha256=file_sha256(changed_path))
        inventory.write_bytes(b"".join(canonical_json(item) + b"\n" for item in entries))
        manifest_path = self.folder / "manifest.json"
        manifest = json.loads(manifest_path.read_text())
        manifest["inventory"]["sha256"] = file_sha256(inventory)
        manifest_path.write_bytes(canonical_json(manifest) + b"\n")
        sha = file_sha256(manifest_path)
        (self.folder / "_SUCCESS").write_bytes(
            canonical_json({"manifest_sha256": sha, "inventory_sha256": file_sha256(inventory)}) + b"\n"
        )
        changed_ref = ArtifactRef(self.ref.artifact_id, self.ref.relative_path, sha)
        with self.assertRaisesRegex(ContractError, "Per-file labels differ"):
            self.store.verify(changed_ref)


if __name__ == "__main__":
    unittest.main()
