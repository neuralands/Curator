# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009, PT027
"""Exercise a real History reader and the unchanged Fuzzy verifier with an in-memory manifest store."""

import hashlib
import json
import tempfile
import threading
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ArtifactRef, ContractError
from curator_pretrain.infra import fuzzy_pool
from curator_pretrain.infra.product_diagnostic.projections import projected_readers
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.streaming.history import bind_history
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import encode
from curator_pretrain.streaming.verification import verify


def row(sid: str, text: str, domain: str) -> dict:
    return {
        "trace_source_id": sid,
        "trace_source_snapshot_id": "snapshot",
        "trace_source_locator": '{"file_order":0,"row_index":0}',
        "trace_record_id": sid + "-rid",
        "id": content_id(text),
        "processing_domain": domain,
        "primary_domain": [domain],
        "text": text,
        "source_payload_json": json.dumps({"language": "en", "unused": "extra"}),
    }


def request(record: dict, block: str, index: int) -> dict:
    return {
        "rid": record["trace_record_id"],
        "version": record["id"],
        "source": record["trace_source_id"],
        "domain": record["processing_domain"],
        "block": block,
        "pos": 0,
        "exempt": index == 0,
        "cluster": 1,
        "numeric_id": index,
        "blocked": False,
        "guard": False,
    }


class HistoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        policy = {"protect_fields": ["language"], "minimum_containment": 0.75, "digest": "unit", "source_sha256": None}
        config = {
            "dedup": {},
            "domain_hooks": {"general": policy, "math": policy},
            "verification_limits": {"component_rows": 16, "pairs": 16, "component_bytes": 4096},
        }
        self.docs = {}
        store = SimpleNamespace(root=self.root, verify=lambda ref: self.docs[ref.artifact_id])
        self.log = SimpleNamespace(
            settings={
                "max_rows": 8,
                "ready_batches": 3,
                "max_requests": 3,
                "ready_bytes": 32 << 20,
                "writer_bytes": 8 << 20,
                "memory_bytes": 4 << 20,
                "spill_bytes": 0,
            },
            temp=self.root,
            lock=threading.Lock(),
            run=SimpleNamespace(config=config, store=store),
            access=lambda *_: nullcontext(),
            event=lambda *_a, **_kw: None,
            count=lambda **_kw: None,
        )
        self.cache = BodyCache(self.log)
        self.survivor = row("historical", "one two three four five six seven eight nine ten", "math")
        self.l2 = self.material("l2", [self.survivor])
        self.baseline = self.material("historical", [row("historical", "original before clean", "math")])
        excluded = self.material("excluded", [row("excluded", "not a survivor", "general")])
        self.docs["l2"]["inputs"] = [self.baseline.to_dict(), excluded.to_dict()]

    def material(self, name: str, records: list[dict]) -> ArtifactRef:
        folder = self.root / name / "data"
        folder.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(records), folder / "part.parquet")
        self.docs[name] = {
            "inputs": [],
            "operation": {"name": "build:l2" if name == "l2" else "normalize:" + name},
            "metadata": {
                "source_id": name,
                "normalization_order_status": "completed",
                "source_snapshot_id": "snapshot",
                "normalization_layout": {"partitions": 1},
            },
        }
        return ArtifactRef(name, name, name)

    def test_empty_survivor_source_still_supplies_only_its_baseline(self) -> None:
        readers = bind_history(self.log, [self.l2], self.cache)
        excluded = readers["excluded"]
        [(span, records)] = list(excluded._batches(excluded.spans))
        self.assertEqual(excluded.transform(span, records), ([], records, []))
        self.assertEqual(records[0]["text"], "not a survivor")
        self.assertEqual(readers["historical"].base, self.baseline)
        self.assertEqual(readers["historical"].ref, self.l2)
        self.docs["l2"]["metadata"]["df_view"] = "D1"
        with self.assertRaisesRegex(ContractError, "Frozen DF view"):
            bind_history(self.log, [self.l2], self.cache)

    def test_cross_domain_protected_history_and_blocked_rep_match_both_passes(self) -> None:
        readers = bind_history(self.log, [self.l2], self.cache)
        old = readers["historical"]
        span, clean = next(old._batches(old.spans))
        block = hashlib.sha256(encode([clean, []])).hexdigest()
        old.frames[block] = span
        self.assertEqual(old.record(clean[0], None, block, 0)["role"], "reference")
        self.assertEqual(old.recover(block)[0], [self.survivor])
        new = row("new", self.survivor["text"], "general")
        near = row("near", self.survivor["text"] + " eleven", "general")
        requests = [request(self.survivor, block, 0)]
        for index, record in enumerate((new, near), 1):
            sid = record["trace_source_id"]
            readers[sid] = SimpleNamespace(sid=sid, cache=self.cache, recover=lambda _k, r=record: ([r], []))
            requests.append(request(record, sid, index))
        projected = projected_readers(self.log, readers)
        self.assertIs(projected["historical"], old)
        self.assertIs(projected["excluded"], readers["excluded"])
        db = self.enterContext(duckdb.connect(config={"threads": 1}))
        expected, actual = self.root / "native", self.root / "pool"
        expected.mkdir()
        actual.mkdir()
        for final in (False, True):
            requests[0]["blocked"] = final
            db.register("verification_input", pa.Table.from_pylist(requests[::-1]))
            serial = verify(self.log, db, readers, expected, final=final)
            parallel = fuzzy_pool._run(self.log, db, projected, actual, (2, 1 << 20), final=final)
            self.assertEqual(parallel, serial)
            prefix = "final-" if final else ""
            for name in ("pair-evidence.parquet", "verification.parquet"):
                a, b = (pq.read_table(folder / (prefix + name)) for folder in (actual, expected))
                self.assertTrue(a.equals(b))
            rows = {r["rid"]: r for r in pq.read_table(actual / (prefix + "verification.parquet")).to_pylist()}
            self.assertEqual(rows["historical-rid"]["protected"], not final)
            self.assertEqual(rows["new-rid"]["verified_rep"], "new-rid" if final else "historical-rid")
            self.assertEqual(rows["near-rid"]["verified_rep"], "new-rid" if final else "historical-rid")
