# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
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
from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError, canonical_json
from curator_pretrain.infra.product_diagnostic import body_cache, write
from curator_pretrain.infra.product_diagnostic.inventory import PipelinedCopy
from curator_pretrain.infra.product_diagnostic.projections import VerificationReader, projected_readers
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.streaming import publication
from curator_pretrain.streaming.dependencies import Dependencies
from curator_pretrain.streaming.ledger import BodyCache, Ledger


class WriteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.cache = self.root / "cache"
        self.cache.mkdir()
        storage = body_cache.Storage(self.cache, 16 << 30, 0)
        self.enterContext(patch.object(write, "local_cpus", return_value=3))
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
            _, block, pin, _, _ = body_cache.capture([row], [], storage)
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

    def test_only_missing_blocks_replay_and_all_output_rows_match(self) -> None:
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

    def test_damaged_cache_fails_without_replay(self) -> None:
        self.log.l2_clean_pins = self.pins
        block, pin = next(iter(self.pins.items()))
        path = body_cache.cache_path(self.cache, block, pin)
        with path.open("r+b") as stream:
            stream.write(b"wrong")
        with self.assertRaisesRegex(ContractError, "cache receipt mismatch"):
            self.output("damaged", parallel=True)
        self.assertFalse(self.recovered)

    def test_wrong_view_is_not_a_cache_miss(self) -> None:
        block, pin = next(iter(self.pins.items()))
        self.log.l2_clean_pins = {**self.pins, block: dict(pin, view="baseline")}
        with self.assertRaisesRegex(ContractError, "Invalid private body cache receipt"):
            self.output("wrong-view", parallel=True)
        self.assertFalse(self.recovered)

    def test_small_cpu_quota_selects_the_serial_writer(self) -> None:
        expected = self.output("serial", parallel=False)
        self.recovered.clear()
        self.log.l2_clean_pins = self.pins
        with patch.object(write, "local_cpus", return_value=2):
            self.assertEqual(self.output("small-cpu", parallel=True), expected)
        self.assertCountEqual(self.recovered, self.rows)
        self.assertEqual(self.counters["l2_parallel_workers"], 0)

    def test_exhausted_cache_and_disabled_cache_match_serial(self) -> None:
        expected = self.output("serial", parallel=False)
        self.recovered.clear()
        self.assertEqual(self.output("disabled", parallel=True), expected)
        self.assertCountEqual(self.recovered, self.rows)
        self.recovered.clear()
        tiny = self.root / "tiny"
        tiny.mkdir()
        storage = body_cache.Storage(tiny, 1, 0)
        self.log.l2_clean_pins = {}
        for row in self.rows.values():
            _, _, pin, _, _ = body_cache.capture([row], [], storage)
            self.assertIsNone(pin)
        self.cache = tiny
        self.assertEqual(self.output("exhausted", parallel=True), expected)
        self.assertCountEqual(self.recovered, self.rows)

    def test_missing_pin_replays_with_real_ledger_slots(self) -> None:
        expected = self.output("serial", parallel=False)
        run = self.log.run
        run.store.event = lambda *_args, **_kw: None
        settings = self.log.settings | {
            "ready_batches": 2,
            "ready_bytes": 16 << 20,
            "reducer_memory_bytes": 64 << 20,
            "reducer_spill_bytes": 64 << 20,
            "free_reserve_bytes": 0,
        }
        for slots in (1, 2):
            self.recovered.clear()
            run.run_id = f"slots-{slots}"
            run.config = {"streaming": settings | {"reducer_workers": slots}}
            self.log = Ledger(run, ["test", slots])
            self.log.dependencies = Dependencies(self.log)
            self.log.l2_clean_pins = self.pins.copy()
            block = next(iter(self.pins))
            self.log.l2_clean_pins.pop(block)
            self.assertEqual(self.output(run.run_id, parallel=True), expected)
            self.assertEqual(self.recovered, [block])
            self.assertFalse(self.log.dependencies.sync_wait)
            self.assertFalse(self.log.dependencies.sync_holders["sql"])
            self.assertEqual(self.log.counters["sql_connections_threads_1"], 1)


class CopyTests(unittest.TestCase):
    def setUp(self) -> None:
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
    def receipt(index_sha: str) -> dict:
        return {
            "status": "diagnostic_l2_payload_audited",
            "inventory_sha256": index_sha,
            "input_refs": [],
            "eligible_for_training": False,
            "formal_l2_satisfied": False,
        }

    def test_private_receipt_cannot_authorize_training(self) -> None:
        def wrong(index_sha: str) -> dict:
            return dict(self.receipt(index_sha), eligible_for_training=True)

        with self.assertRaises(ContractError):
            self.copy.finish(self.items, wrong)
        self.assertFalse(self.dest.exists())

    def test_wrong_parent_blocks_commit(self) -> None:
        parent = ArtifactRef("parent", "scope", "a" * 64)

        def wrong(index_sha: str) -> dict:
            stale = dict(parent.to_dict(), manifest_sha256="b" * 64)
            return dict(self.receipt(index_sha), input_refs=[stale])

        with self.assertRaises(ContractError):
            self.copy.finish(self.items, wrong, parents=(parent,))
        self.assertFalse(self.dest.exists())

    def test_same_size_payload_edit_blocks_commit(self) -> None:
        target = self.copy.stage / "data/body.parquet"
        target.write_bytes(b"12346")
        with self.assertRaisesRegex(ContractError, "checksum mismatch"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_extra_file_blocks_commit(self) -> None:
        (self.copy.stage / "extra").touch()
        with self.assertRaisesRegex(ContractError, "audited inventory"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_same_size_label_edit_blocks_commit(self) -> None:
        (self.copy.stage / "labels/body.parquet").write_bytes(b"labelx")
        with self.assertRaisesRegex(ContractError, "checksum mismatch"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_missing_label_blocks_commit(self) -> None:
        (self.copy.stage / "labels/body.parquet").unlink()
        with self.assertRaisesRegex(ContractError, "audited inventory"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_receipt_exists_before_publishing(self) -> None:
        rename = Path.rename

        def verify(stage, target):
            self.assertFalse(self.dest.exists())
            result = json.loads((stage / "rehearsal-receipt.json").read_bytes())
            self.assertEqual(result["inventory_sha256"], file_sha256(stage / "files.jsonl"))
            return rename(stage, target)

        with patch.object(Path, "rename", new=verify):
            receipt = self.copy.finish(self.items, self.receipt)
        self.assertEqual(json.loads((self.dest / "rehearsal-receipt.json").read_bytes()), receipt)

    def test_interrupted_rename_leaves_no_visible_export(self) -> None:
        with patch.object(Path, "rename", side_effect=OSError("injected rename failure")):
            with self.assertRaisesRegex(OSError, "injected rename failure"):
                self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())
        self.assertTrue((self.copy.stage / "rehearsal-receipt.json").is_file())

    def test_receipt_must_bind_audited_inventory(self) -> None:
        with self.assertRaises(ContractError):
            self.copy.finish(self.items, lambda _: self.receipt("0" * 64))
        self.assertFalse(self.dest.exists())

    def test_duplicate_audited_path_is_rejected(self) -> None:
        duplicate = [*self.items, self.items[0]]
        (self.source / "files.jsonl").write_bytes(b"".join(canonical_json(item) + b"\n" for item in duplicate))
        with self.assertRaises(ContractError):
            self.copy.finish(duplicate, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_change_during_receipt_blocks_commit(self) -> None:
        def changed(index_sha: str) -> dict:
            (self.copy.stage / "data/body.parquet").write_bytes(b"12346")
            return self.receipt(index_sha)

        with self.assertRaises(ContractError):
            self.copy.finish(self.items, changed)
        self.assertFalse(self.dest.exists())

    def test_late_extra_file_blocks_commit(self) -> None:
        def changed(index_sha: str) -> dict:
            (self.copy.stage / "extra").touch()
            return self.receipt(index_sha)

        with self.assertRaises(ContractError):
            self.copy.finish(self.items, changed)
        self.assertFalse(self.dest.exists())

    def test_staging_root_cannot_be_replaced_by_symlink(self) -> None:
        moved = self.copy.stage.rename(self.root / "moved")
        self.copy.stage.symlink_to(moved, target_is_directory=True)
        with self.assertRaises(ContractError):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.dest.exists())

    def test_interrupt_after_rename_leaves_one_complete_export(self) -> None:
        rename = Path.rename

        def interrupt(stage: Path, target: Path) -> None:
            rename(stage, target)
            msg = "after rename"
            raise OSError(msg)

        with patch.object(Path, "rename", new=interrupt), self.assertRaisesRegex(OSError, "after rename"):
            self.copy.finish(self.items, self.receipt)
        self.assertFalse(self.copy.stage.exists())
        receipt = json.loads((self.dest / "rehearsal-receipt.json").read_bytes())
        self.assertEqual(receipt, self.receipt(file_sha256(self.dest / "files.jsonl")))
        for item in self.items:
            self.assertEqual(file_sha256(self.dest / item["path"]), item["sha256"])


class ProjectionTests(unittest.TestCase):
    def test_mixed_readers_preserve_history_and_use_native_projection(self) -> None:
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
            policy = log.run.config["domain_hooks"]["general"]
            policy.update(protect_fields=[], context_fields=["other"])
            changed = projected_readers(log, {"new": native})
            self.assertEqual(
                json.loads(changed["new"].recover("block")[0][0]["source_payload_json"]), {"other": "value"}
            )
