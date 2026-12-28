# Copyright (c) 2026 Neuraland AI
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for domain hook policy resolution, context_fields validation, and hook execution."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pytest
from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry import domain_hooks
from curator_pretrain.registry.domain_catalog import load_recipe


def _resolve_with_overrides(overrides: dict) -> dict:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "default").mkdir()
        (root / "general").mkdir()
        (root / "default/default_parameters.json").write_text(
            json.dumps({"overrides": {"verification": {"minimum_containment": 0.75, "protect_fields": []}}}),
            encoding="utf-8",
        )
        (root / "general/general_parameters.json").write_text(
            json.dumps({"overrides": {"verification": overrides}}),
            encoding="utf-8",
        )
        with patch.object(domain_hooks, "ROOT", root):
            return domain_hooks.resolve_hooks(
                {"resolved_domain_plan": {"recipes": {"general": {"overrides": {}}}}, "sources": []}
            )["general"]


def test_default_fingerprint_preserved() -> None:
    spec = _resolve_with_overrides({})
    expected = {
        "domain": "general",
        "source_sha256": None,
        "version": "containment-3-v1",
        "minimum_containment": 0.75,
        "protect_fields": [],
        "compare_if_present": [],
    }
    assert spec["digest"] == digest(expected)
    assert "context_fields" not in spec


def test_context_fields_pinned_and_separate_from_equality_guards() -> None:
    baseline = _resolve_with_overrides({})
    with_ctx = _resolve_with_overrides({"context_fields": ["metadata_filer", "is_truncated"]})
    assert with_ctx["context_fields"] == ["metadata_filer", "is_truncated"]
    assert with_ctx["digest"] != baseline["digest"]


@pytest.mark.parametrize(
    "bad_fields",
    [None, "metadata_filer", ["_private"], [" "], ["text"], ["domain"], ["a", "a"]],
)
def test_invalid_context_fields_rejected(bad_fields: object) -> None:
    with pytest.raises(ContractError):
        _resolve_with_overrides({"context_fields": bad_fields})


def test_overlapping_context_fields_rejected() -> None:
    with pytest.raises(ContractError):
        _resolve_with_overrides({"context_fields": ["metadata_filer"], "compare_if_present": ["metadata_filer"]})
    with pytest.raises(ContractError):
        _resolve_with_overrides({"context_fields": ["metadata_filer"], "protect_fields": ["metadata_filer"]})


def test_long_context_recipe_resolves_and_process_emits_non_destructive_clean_evidence() -> None:
    recipe = load_recipe("long_context")
    specs = domain_hooks.resolve_hooks(
        {
            "resolved_domain_plan": {"recipes": {"long_context": recipe}},
            "sources": [{"processing_domain": "long_context"}],
        }
    )
    lc = specs["long_context"]
    assert lc["version"] == "long-context-v1"
    assert lc["source_sha256"] is not None
    assert "metadata_filer" in lc["context_fields"]
    assert "is_truncated" in lc["context_fields"]

    text = "Revenue rose from $1,250 million to $2,400 million.\n\n| Year | Amount |\n| --- | --- |\n| 2024 | 2400 |\n"
    row = {
        "processing_domain": "long_context",
        "text": text,
        "source_payload_json": json.dumps({"is_truncated": False}),
    }
    domain_hooks.process([row], lambda _rows: None, specs)
    assert row["text"] == text
    assert (row.get("trace_rule_decision") or {}).get("keep", True) is True

    clean_ev = json.loads(row["trace_clean_evidence"])
    assert clean_ev["reason"] == "long_context_diagnostics"
    assert clean_ev["before"] == clean_ev["after"] == digest(text)
    assert clean_ev["evidence"]["profile"]["explicit_truncated"] is False
    assert clean_ev["evidence"]["structure_guard"]["guarded_zone_count"] == 3


def test_process_private_payload_isolation_with_preparsed_source_payload() -> None:
    original = {"is_truncated": False, "nested": {"flag": 1}}
    seen: list[dict] = []

    class _MutatingHook:
        VERSION = "test-v1"

        @staticmethod
        def clean(text: str, payload: dict) -> dict:
            payload["nested"]["flag"] = 999
            seen.append(payload)
            return {"text": text, "keep": True, "reason": "ok", "evidence": {}}

    specs = {
        "long_context": {
            "domain": "long_context",
            "source_sha256": "fake",
            "digest": "pol-digest",
        }
    }
    row = {
        "processing_domain": "long_context",
        "text": "Sample text.",
        "source_payload_json": json.dumps(original),
        "_source_payload": original,
    }
    with patch.object(domain_hooks, "hooks", return_value=_MutatingHook):
        domain_hooks.process([row], lambda _rows: None, specs)

    assert original["nested"]["flag"] == 1
    assert seen[0]["nested"]["flag"] == 999
    ev = json.loads(row["trace_clean_evidence"])
    assert ev["before"] == ev["after"] == digest("Sample text.")
