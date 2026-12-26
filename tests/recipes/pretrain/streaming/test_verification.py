# Copyright (c) 2026 Neuraland AI
# SPDX-License-Identifier: Apache-2.0
"""Integration tests for directional Fuzzy verification with long_context rules and context_fields."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain._vendor.marin_cluster import ngram_hashes
from curator_pretrain.registry.domain_catalog import load_recipe
from curator_pretrain.registry.domain_hooks import resolve_hooks
from curator_pretrain.streaming.verification import compare, verify


def _lc_policy() -> dict:
    return resolve_hooks(
        {
            "resolved_domain_plan": {"recipes": {"long_context": load_recipe("long_context")}},
            "sources": [{"processing_domain": "long_context"}],
        }
    )["long_context"]


def _filer(cik: str | int, address: str = "A") -> str:
    return json.dumps({"company-data": {"cik": cik}, "business-address": {"street1": address}})


def _member(name: str, fields: dict, text: str = "one two three four five six seven eight nine ten") -> dict:
    return {
        "rid": name,
        "version": "same",
        "domain": "long_context",
        "grams": ngram_hashes(text, 3),
        "fields": {"text": text, "domain": "long_context", **fields},
    }


def test_compare_sec_issuer_and_period_through_context_fields() -> None:
    policy = _lc_policy()

    diff_issuer = compare(
        _member("a", {"metadata_filer": _filer("1")}),
        _member("b", {"metadata_filer": _filer("2")}),
        policy,
    )
    assert (diff_issuer["verdict"], diff_issuer["reason"]) == ("decline", "distinct_sec_cik")

    same_issuer = compare(
        _member("a", {"metadata_filer": _filer("0000000001", "Addr A")}),
        _member("b", {"metadata_filer": {"company-data": {"cik": 1}, "business-address": {"street1": "Addr B"}}}),
        policy,
    )
    assert (same_issuer["verdict"], same_issuer["reason"]) == ("propose_drop", "direct_containment")

    diff_period = compare(
        _member("a", {"metadata_filer": _filer("1"), "metadata_period": "20200331"}),
        _member("b", {"metadata_filer": _filer("1"), "metadata_period": "20200630"}),
        policy,
    )
    assert (diff_period["verdict"], diff_period["reason"]) == ("decline", "distinct_sec_period")

    for bad in (None, "bad json", _filer("0"), _filer(True), {"company-data": []}):
        res = compare(
            _member("a", {"metadata_filer": _filer("1")}),
            _member("b", {"metadata_filer": bad}),
            policy,
        )
        assert (res["verdict"], res["reason"]) == ("review", "missing_sec_cik")


def test_compare_generic_identity_and_asymmetric_truncation() -> None:
    policy = _lc_policy()

    assert compare(_member("a", {}), _member("b", {}), policy)["verdict"] == "propose_drop"

    diff_book = compare(_member("a", {"book_id": "bk-1"}), _member("b", {"book_id": "bk-2"}), policy)
    assert (diff_book["verdict"], diff_book["reason"]) == ("decline", "distinct_field")

    one_book = compare(_member("a", {"book_id": "bk-1"}), _member("b", {}), policy)
    assert (one_book["verdict"], one_book["reason"]) == ("review", "missing_protection_field")

    intact_vs_trunc = compare(_member("a", {"is_truncated": False}), _member("b", {"is_truncated": True}), policy)
    assert (intact_vs_trunc["verdict"], intact_vs_trunc["reason"]) == ("decline", "truncated_rep_vs_intact_member")

    trunc_vs_intact = compare(_member("a", {"is_truncated": True}), _member("b", {"is_truncated": False}), policy)
    assert (trunc_vs_intact["verdict"], trunc_vs_intact["reason"]) == ("propose_drop", "direct_containment")


def _run_file_backed_stage(payloads: list[dict], *, cross_domain: bool = False) -> tuple[list[dict], list[dict]]:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        text = "one two three four five six seven eight nine ten"
        version = hashlib.sha256(text.encode("utf-8")).hexdigest()
        records = [
            {
                "trace_record_id": str(i),
                "id": version,
                "text": text,
                "source_payload_json": json.dumps(payload),
            }
            for i, payload in enumerate(payloads)
        ]
        pq.write_table(pa.Table.from_pylist(records), root / "payload.parquet")

        class _Reader:
            def recover(self, _block: int) -> tuple[list[dict], None]:
                return pq.read_table(root / "payload.parquet").to_pylist(), None

        inputs = [
            {
                "numeric_id": i,
                "rid": str(i),
                "version": version,
                "domain": "long_context",
                "source": "test",
                "block": 0,
                "pos": i,
                "cluster": "same",
                "blocked": False,
                "exempt": False,
                "guard": False,
            }
            for i in range(len(payloads))
        ]
        policies = {"long_context": _lc_policy()}
        if cross_domain:
            inputs[0]["domain"] = "general"
            policies = resolve_hooks(
                {
                    "resolved_domain_plan": {
                        "recipes": {name: load_recipe(name) for name in ("general", "long_context")}
                    },
                    "sources": [],
                }
            )
        db = duckdb.connect()
        try:
            db.register("verification_input", pa.Table.from_pylist(inputs))
            events = []
            log = SimpleNamespace(
                run=SimpleNamespace(
                    config={
                        "domain_hooks": policies,
                        "verification_limits": {"component_rows": 8, "component_bytes": 65536, "pairs": 20},
                    }
                ),
                settings={"max_rows": 8},
                event=lambda *args, **kwargs: events.append((args, kwargs)),
            )
            verify(log, db, {"test": _Reader()}, root)
            pairs = pq.read_table(root / "pair-evidence.parquet").to_pylist()
            decisions = pq.read_table(root / "verification.parquet").to_pylist()
            assert events
            return pairs, decisions
        finally:
            db.close()


def test_file_backed_stage_keeps_distinct_issuers_and_deduplicates_same_issuer() -> None:
    pairs_diff, dec_diff = _run_file_backed_stage(
        [{"metadata_filer": _filer("1", "Addr 0")}, {"metadata_filer": _filer("2", "Addr 1")}]
    )
    assert (pairs_diff[0]["verdict"], pairs_diff[0]["reason"]) == ("decline", "distinct_sec_cik")
    assert len({r["verified_rep"] for r in dec_diff}) == 2

    pairs_same, dec_same = _run_file_backed_stage(
        [{"metadata_filer": _filer("0000000001", "Addr 0")}, {"metadata_filer": _filer("1", "Addr 1")}]
    )
    assert pairs_same[0]["verdict"] == "propose_drop"
    assert {r["verified_rep"] for r in dec_same} == {"0"}


def test_file_backed_stage_cross_domain_representative_retains_context_fields() -> None:
    pairs, decisions = _run_file_backed_stage(
        [{"metadata_filer": _filer("1", "Addr 0")}, {"metadata_filer": _filer("2", "Addr 1")}],
        cross_domain=True,
    )
    assert pairs[0]["representative_domain"] == "general"
    assert (pairs[0]["verdict"], pairs[0]["reason"]) == ("decline", "distinct_sec_cik")
    assert len({r["verified_rep"] for r in decisions}) == 2
