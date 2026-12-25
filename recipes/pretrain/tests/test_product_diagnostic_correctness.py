# SPDX-License-Identifier: Apache-2.0
"""CPU regression for private Product cache replay and atomic diagnostic delivery."""

import json
import tempfile
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import PROTECTED_COLUMNS, Snapshot, file_sha256
from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ContractError, canonical_json
from curator_pretrain.infra.product_diagnostic import body_cache, write
from curator_pretrain.infra.product_diagnostic.inventory import PipelinedCopy
from curator_pretrain.infra.product_diagnostic.projections import VerificationReader, projected_readers
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.streaming import publication
from curator_pretrain.streaming.ledger import BodyCache


class WriteTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.enterContext(patch.dict("os.environ", {"CURATOR_F_L2_BODY_DIR": str(self.cache)}))
        self.enterContext(patch.object(write.os, "sched_getaffinity", return_value=set(range(3)), create=True))
        self.decision = self.material("decision")
        self.keys = self.material("keys")
        self.logical = self.material("logical")
        self.app = SimpleNamespace(operation="stream:test")
        self.opens = 0
        self.recovered = []
        self.rows = {}
        self.pins = {}
        records = []
        narrow = []
        for i in range(3):
            rid = f"row-{i}"
            text = f"Fixture正文 {i}"
            version = content_id(text)
            row = dict.fromkeys(PROTECTED_COLUMNS, "fixture") | {
                "trace_record_id": rid,
                "trace_source_id": "source",
                "trace_source_snapshot_id": "snapshot",
                "trace_source_locator": f"locator-{i}",
                "level": "L1",
                "level_schema_version": LEVEL_SCHEMA_VERSION,
                "trace_content_hash": version,
                "id": version,
                "text": text,
                "metadata": {"date": "2024-01-02 03:04:05"},
            }
            _, block, pin, _ = body_cache.capture([row], [], return_table=True)
            self.rows[block] = row
            self.pins[block] = pin
            key = dict(rid=rid, version=version, source="source", block=block, pos=0)
            records.append(
                dict(
                    key,
                    role="candidate",
                    action="keep" if i == 0 else "exclude",
                    attrs="{}",
                    note="test",
                    terminal=rid,
                    local_rep=rid,
                )
            )
            narrow.append(dict(key, md5="0" * 32, locator=row["trace_source_locator"], snapshot="snapshot"))
        self.table(self.decision, "decisions", pa.Table.from_pylist(records))
        self.table(
            self.decision, "locals", pa.Table.from_pylist(records[:0], schema=pa.Table.from_pylist(records).schema)
        )
        self.table(self.keys, "clean", pa.Table.from_pylist(narrow))
        self.table(
            self.keys, "rejected", pa.table({k: pa.array([], pa.string()) for k in ("rid", "reason", "payload")})
        )
        store = SimpleNamespace(
            root=self.root,
            verify=lambda ref: {"metadata": {"proof": {"source": "source"}}},
            iter_batches=lambda parquet: parquet.iter_batches(),
        )
        self.log = SimpleNamespace(
            run=SimpleNamespace(store=store),
            settings=dict(
                writer_bytes=1 << 20, writer_target_bytes=1 << 20, open_files=32, host_budget_bytes=8 << 30, max_rows=8
            ),
            sql=self.sql,
            count=lambda **counts: self.counters.update(counts),
            event=lambda *a, **kw: None,
            access=lambda *a, **kw: nullcontext(),
        )
        self.readers = {"source": SimpleNamespace(ref=self.keys, recover=self.recover)}
        self.counters = Counter()

    def material(self, name):
        ref = SimpleNamespace(relative_path=name, artifact_id=name, manifest_sha256=name)
        (self.root / name / "df-assets").mkdir(parents=True)
        return ref

    def table(self, ref, name, table):
        pq.write_table(table, self.root / ref.relative_path / "df-assets" / f"{name}.parquet")

    @contextmanager
    def sql(self):
        self.assertEqual(self.opens, 0, "Nested SQL checkout")
        self.opens += 1
        try:
            with duckdb.connect(config={"threads": 1}) as db:
                yield db
        finally:
            self.opens -= 1

    def recover(self, block):
        self.recovered.append(block)
        return [self.rows[block].copy()], []

    def output(self, name, *, parallel, spawn=False):
        folder = self.root / name
        folder.mkdir()
        snapshot = Snapshot(None, self.app, "test", folder)
        args = (self.log, snapshot, self.readers, [self.keys], [self.logical], self.decision, [])
        if spawn:
            write.write(*args, cache=self.cache, workers=2)
        elif parallel:
            with ThreadPoolExecutor(max_workers=2) as pool:
                write.write(*args, cache=self.cache, workers=2, pool=pool)
        else:
            publication._write(*args)
        return {
            channel: sorted(
                canonical_json(row)
                for part in (folder / channel).glob("*.parquet")
                for row in pq.read_table(part).to_pylist()
            )
            for channel in ("data", "rejected", "lineage", "decisions")
        }

    def test_only_missing_blocks_replay_and_all_output_rows_match(self):
        expected = self.output("original", parallel=False)
        self.recovered.clear()
        self.log.l2_clean_pins = self.pins.copy()
        self.assertEqual(self.output("all-hit", parallel=True, spawn=True), expected)
        self.assertFalse(self.recovered)
        absent_pin, absent_file, _ = self.pins
        self.log.l2_clean_pins.pop(absent_pin)
        body_cache.cache_path(self.cache, absent_file, self.pins[absent_file]).unlink()
        self.assertEqual(self.output("partial", parallel=True), expected)
        self.assertCountEqual(self.recovered, [absent_pin, absent_file])
        self.assertEqual(self.counters["l2_replayed_cache_misses"], 2)
        self.recovered.clear()
        self.log.l2_clean_pins = {}
        self.assertEqual(self.output("no-cache", parallel=True), expected)
        self.assertCountEqual(self.recovered, self.rows)

    def test_damaged_cache_fails_without_replay(self):
        self.log.l2_clean_pins = self.pins
        block, pin = next(iter(self.pins.items()))
        path = body_cache.cache_path(self.cache, block, pin)
        with path.open("r+b") as stream:
            stream.write(b"wrong")
        with self.assertRaisesRegex(ContractError, "cache receipt mismatch"):
            self.output("damaged", parallel=True)
        self.assertFalse(self.recovered)


class CopyTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source, self.dest = self.root / "source", self.root / "export"
        self.source.mkdir()
        for path, data in (("data/body.parquet", b"12345"), ("labels/body.parquet", b"labels")):
            file = self.source / path
            file.parent.mkdir()
            file.write_bytes(data)
        self.items = [
            dict(path=file.relative_to(self.source).as_posix(), bytes=file.stat().st_size, sha256=file_sha256(file))
            for file in sorted(self.source.glob("*/*"))
        ]
        (self.source / "files.jsonl").write_bytes(b"".join(canonical_json(item) + b"\n" for item in self.items))
        self.copy = self.enterContext(PipelinedCopy(self.source, self.dest, workers=2))
        self.copy.start([self.source / item["path"] for item in self.items])
        self.copy.waves[0].result()  # inject after the copy receipts exist

    @staticmethod
    def receipt(index_sha):
        return dict(status="diagnostic_l2_payload_audited", inventory_sha256=index_sha)

    def test_same_size_payload_edit_blocks_commit(self):
        target = self.copy.stage / "data/body.parquet"
        target.write_bytes(b"12346")
        with self.assertRaisesRegex(ContractError, "checksum mismatch"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_extra_file_blocks_commit(self):
        (self.copy.stage / "extra").touch()
        with self.assertRaisesRegex(ContractError, "audited inventory"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_same_size_label_edit_blocks_commit(self):
        (self.copy.stage / "labels/body.parquet").write_bytes(b"labelx")
        with self.assertRaisesRegex(ContractError, "checksum mismatch"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_missing_label_blocks_commit(self):
        (self.copy.stage / "labels/body.parquet").unlink()
        with self.assertRaisesRegex(ContractError, "audited inventory"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_receipt_exists_before_publishing(self):
        rename = Path.rename

        def verify(stage, target):
            self.assertFalse(self.dest.exists())
            result = json.loads((stage / "rehearsal-receipt.json").read_bytes())
            self.assertEqual(result["inventory_sha256"], file_sha256(stage / "files.jsonl"))
            return rename(stage, target)

        with patch.object(Path, "rename", new=verify):
            receipt = self.copy.finish(self.items, self.receipt)
        self.assertEqual(json.loads((self.dest / "rehearsal-receipt.json").read_bytes()), receipt)

    def test_interrupted_rename_leaves_no_visible_export(self):
        with patch.object(Path, "rename", side_effect=OSError("injected rename failure")):
            with self.assertRaisesRegex(OSError, "injected rename failure"):
                self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())
        self.assertTrue((self.copy.stage / "rehearsal-receipt.json").is_file())


class ProjectionTests(unittest.TestCase):
    def test_mixed_readers_preserve_history_and_use_native_projection(self):
        with tempfile.TemporaryDirectory() as folder:
            log = SimpleNamespace(
                settings={"memory_bytes": 1 << 20},
                temp=Path(folder),
                run=SimpleNamespace(config={"domain_hooks": {"general": {"protect_fields": ["kind"]}}}),
                count=lambda **kw: None,
            )
            cache = BodyCache(log)
            clean = [
                {
                    "trace_record_id": "new",
                    "id": "v",
                    "trace_content_hash": "v",
                    "text": "body",
                    "source_payload_json": '{"kind":"code","other":"value"}',
                }
            ]
            native = SimpleNamespace(cache=cache, recover=lambda block: (clean, []))
            historical = SimpleNamespace(cache=cache, base=object(), recover=lambda block: (["old"], []))
            other = SimpleNamespace(recover=lambda block: (["fallback"], []))
            readers = projected_readers(log, {"new": native, "old": historical, "other": other})
            self.assertIsInstance(readers["new"], VerificationReader)
            self.assertIs(readers["old"], historical)
            self.assertIs(readers["other"], other)
            self.assertEqual(readers["old"].recover("block"), (["old"], []))
            self.assertEqual(
                json.loads(readers["new"].recover("block")[0][0]["source_payload_json"]), {"kind": "code"}
            )
