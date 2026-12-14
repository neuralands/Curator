# SPDX-License-Identifier: Apache-2.0
# Standard-library tests also run in the frozen runtime without adding pytest.
# ruff: noqa: PT009, PT027
"""Identity-only evidence scans preserve rows without materializing their payload."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain.core.boundaries import content_id
from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest
from curator_pretrain.core.l012_validation import _indexed, _selection, channel_rows, validate_l012
from curator_pretrain.core.labels import decision_record
from curator_pretrain.core.record_index import EvidenceIndex

if TYPE_CHECKING:
    from collections.abc import Iterator


class EvidenceProjectionTests(unittest.TestCase):
    def test_projection_keeps_the_same_ordered_identity_rows_and_omits_payload_columns(self):
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            (folder / "data").mkdir()
            rows = [
                {"trace_record_id": str(i), "trace_source_snapshot_id": "source", "text": "body" * 1000}
                for i in range(7)
            ]
            pq.write_table(pa.Table.from_pylist(rows[:3]), folder / "data/part-000000.parquet", row_group_size=2)
            pq.write_table(pa.Table.from_pylist(rows[3:]), folder / "data/part-000001.parquet", row_group_size=3)
            snapshot = SimpleNamespace(_artifact_io_settings={"parquet_batch_rows": 2})
            columns = frozenset({"trace_record_id", "trace_source_snapshot_id"})
            parquet_file = pq.ParquetFile
            selected = []

            class Reader:
                def __init__(self, *args, **kwargs):
                    self.reader = parquet_file(*args, **kwargs)
                    self.schema_arrow = self.reader.schema_arrow

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    self.reader.close()

                def iter_batches(self, **kwargs) -> Iterator[pa.RecordBatch]:
                    selected.append(kwargs["columns"])
                    return self.reader.iter_batches(**kwargs)

            with patch("curator_pretrain.core.l012_validation.pq.ParquetFile", Reader):
                projected = list(channel_rows(snapshot, folder, columns=columns))
            self.assertEqual(projected, [{key: row[key] for key in columns} for row in rows])
            self.assertTrue(all(set(value) == columns for value in selected))
            self.assertEqual(list(channel_rows(snapshot, folder)), rows)


class CleanValidationTests(unittest.TestCase):
    """Exercise real origin replay, cohort fingerprints and selection decisions."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.work = self.root / "current"
        raw = ArtifactRef("raw", "source", "b" * 64)
        self.parent = ArtifactRef("parent", "parent_rows", "a" * 64)
        raw_metadata = {
            "level": "L0",
            "source_snapshot_id": "snap",
            "source_id": "demo",
            "files": [{"file_order": 0, "name": "example.parquet"}],
            "data_types": ["other"],
            "language": "en",
        }
        self.proofs = {
            raw.artifact_id: (raw, {"metadata": raw_metadata, "operation": {"effective_parameters": {"reader": {}}}}),
            self.parent.artifact_id: (
                self.parent,
                {"metadata": {"level": "L1", "artifact_kind": "corpus"}, "operation": {"effective_parameters": {}}},
            ),
        }
        self.rows = []
        bodies = [f"document {i}" for i in range(5)]
        raw_dir = self.root / raw.relative_path
        (raw_dir / "raw").mkdir(parents=True)
        (raw_dir / "manifest.json").write_text(json.dumps({"metadata": raw_metadata}))
        pq.write_table(pa.table({"text": bodies}), raw_dir / "raw/000000-example.parquet")
        for i, body in enumerate(bodies):
            locator = {"file_order": 0, "file": "example.parquet", "row_index": i, "row_group": 0}
            self.rows.append(
                {
                    "trace_source_locator": json.dumps(locator),
                    "trace_source_id": "demo",
                    "trace_source_snapshot_id": "snap",
                    "trace_reader_policy_sha256": digest({}),
                    "trace_record_id": digest({"snapshot": "snap", "locator": locator}),
                    "data_types": ["other"],
                    "language": "en",
                    "level": "L1",
                    "text": body,
                    "id": content_id(body),
                    "trace_content_hash": content_id(body),
                    "trace_clean_keep": i % 2 == 0,
                    "source_payload_json": "{}",
                }
            )
        folder = self.root / self.parent.relative_path / "data"
        folder.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(self.rows), folder / "part.parquet")
        self.parent_scans = 0

    def _parent_rows(self, ref: ArtifactRef, columns: list[str] | None = None) -> Iterator[dict]:
        if columns is None:
            self.parent_scans += 1
        return channel_rows(self.snapshot, self.root / ref.relative_path, columns=columns)

    def _validate(self, records: dict, metadata: dict) -> None:
        app = SimpleNamespace(
            operation="nemo_clean_select" if "decisions" in records else "nemo_clean_map",
            inputs=(self.parent,),
            artifact_id="out",
            application_id="apply",
            pipeline_run_id="run",
            parameters={},
        )
        store = SimpleNamespace(
            root=self.root,
            run_info=lambda _: {"config": {"execution": {}}},
            verify=lambda ref: self.proofs[ref.artifact_id][1],
            iter_rows=self._parent_rows,
        )
        self.snapshot = SimpleNamespace(
            store=store,
            work=self.work,
            application=app,
            _artifact_io_settings={"sqlite_cache_kib": 16384, "parquet_batch_rows": 2},
        )
        lineage = [
            {
                "input_artifact_id": self.parent.artifact_id,
                "input_manifest_sha256": self.parent.manifest_sha256,
                "output_artifact_id": app.artifact_id,
                "application_id": app.application_id,
                "input_record_id": row["trace_record_id"],
                "output_record_id": row["trace_record_id"],
                "output_role": channel,
            }
            for channel, rows in records.items()
            for row in rows
        ]
        for channel, rows in {**records, "lineage": lineage}.items():
            folder = self.work / channel
            folder.mkdir(parents=True)
            pq.write_table(pa.Table.from_pylist(rows), folder / "part.parquet")
        validate_l012(self.snapshot, {"level": "L1", **metadata}, self.proofs)

    def _select(self, *, corrupt_label: bool = False) -> None:
        decisions = [
            decision_record(row, self.parent, "keep" if row["trace_clean_keep"] else "reject", "clean")
            for row in self.rows
        ]
        if corrupt_label:
            decisions[-1]["language"] = "zh"
        self._validate(
            {"data": self.rows[::2], "rejected": self.rows[1::2], "decisions": decisions},
            {"selection_parent_artifact_id": self.parent.artifact_id},
        )

    def test_mixed_selection_reads_parent_once_for_both_selection_fingerprints(self):
        self._select()
        # One full read for input cohort equality and one for selection.
        self.assertEqual(self.parent_scans, 2)

    def test_prior_selection_is_checked_against_its_own_files(self):
        self._select()
        prior = self.root / "prior"
        self.work.rename(prior)
        # The current evidence matches the parent, but a prior selection lost a row.
        pq.write_table(pa.Table.from_pylist(self.rows[::2][:-1]), prior / "data/part.parquet")
        with EvidenceIndex() as index:
            _indexed(index, "current:data", self.rows[::2])
            _indexed(index, "current:rejected", self.rows[1::2])
            with self.assertRaisesRegex(ContractError, "complete frozen cohort"):
                _selection(index, self.snapshot, prior, self.parent, "dedup:")

    def test_selection_still_rejects_changed_decision_labels_in_final_batch(self):
        with self.assertRaisesRegex(ContractError, "Decision labels"):
            self._select(corrupt_label=True)

    def _map(self, records: dict) -> None:
        self._validate(
            records,
            {
                "processing_role": "record_map",
                "map_parent_artifact_id": self.parent.artifact_id,
                "selection_status": "pending",
            },
        )

    def test_map_reuses_identical_parent_evidence_across_batches(self):
        self.rows[0].update(text="changed", id=content_id("changed"), trace_content_hash=content_id("changed"))
        self._map({"data": self.rows})
        self.assertEqual(self.parent_scans, 1)

    def test_rejected_row_cannot_hide_a_missing_map_output(self):
        with self.assertRaisesRegex(ContractError, "A map cannot drop"):
            self._map({"data": self.rows[:-1], "rejected": self.rows[-1:]})

    def test_map_still_checks_content_hash(self):
        self.rows[-1]["text"] = "changed without a matching hash"
        with self.assertRaises(ContractError):
            self._map({"data": self.rows})


if __name__ == "__main__":
    unittest.main()
