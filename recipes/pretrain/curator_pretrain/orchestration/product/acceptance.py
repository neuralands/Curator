# SPDX-License-Identifier: Apache-2.0
"""Explicit policy approval, in addition to input, Eval, vote and publication audits."""

import json
import re
from pathlib import Path

from curator_pretrain.core.contracts import ContractError, digest

ITEMS = ("membership", "cross_domain_protection", "df_view", "verification")


def identity(config):
    fields = (
        "sources",
        "domain_hooks",
        "resolved_domain_plan",
        "domain_routing",
        "dedup",
        "df_view",
        "verification_limits",
        "frozen_policy_files",
        "extensions",
        "candidate_backend",
    )
    # The resolved paths point at the checkout or at wheel resources. Pin the
    # selected stage names and verified content in either layout.
    files = config.get("frozen_policy_files", {})
    stages = {}
    for name in config.get("stage_parameters") or {}:
        entry = files.get("stage_" + name)
        if not entry or not entry.get("sha256"):
            raise ContractError(f"Missing frozen policy for stage {name}")
        stages[name] = entry["sha256"]
    return digest(
        dict(
            stage_sha256=stages,
            contract=config["streaming"]["contract"],
            settings={k: config.get(k) for k in fields},
            manifests=config["evaluation"].get("domain_manifests"),
            eval_manifest=config.get("eval_manifest"),
        )
    )


def describe(config):
    return dict(
        pipeline_mode="product",
        contract=config["streaming"]["contract"],
        candidate_backend=config["candidate_backend"],
        branches=["global_exact", "global_fuzzy", "global_decontamination"],
        membership="all_cleaned_occurrences",
        verification="member_domain",
        df_view=config["df_view"],
        mode=config["evaluation"]["mode"],
        policy_sha256=identity(config),
        approval_items=list(ITEMS),
        requires_sealed_eval=True,
    )


def bind_approval(config, folder):
    value = config.get("release_approval")
    if not isinstance(value, str) or not value:
        raise ContractError(
            "Set release_approval to the reviewed Product policy JSON. Use diagnostic to obtain its digest."
        )
    try:
        config["release_approval"] = json.loads((Path(folder) / value).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ContractError("Unreadable Product approval") from exc
    require_release(config)


def require_release(config):
    if config["evaluation"]["mode"] != "release":
        return
    if any(s.get("resolved_l0_labels", {}).get("diagnostic_only") for s in config["sources"]):
        raise ContractError("Historical diagnostic annotations cannot authorize Product release")
    note = config.get("release_approval")
    if (
        config.get("pipeline_mode") != "product"
        or config["candidate_backend"] != "native"
        or not isinstance(note, dict)
        or note.get("policy_sha256") != identity(config)
    ):
        raise ContractError("Unapproved Product policy, backend or snapshot")
    for key in ITEMS:
        sign = note.get(key)
        if (
            not isinstance(sign, dict)
            or sign.get("approved") is not True
            or not isinstance(sign.get("approved_by"), str)
            or not sign["approved_by"].strip()
            or not re.fullmatch(r"[0-9a-f]{64}", str(sign.get("evidence_sha256", "")))
        ):
            raise ContractError(f"Missing approval or reproduction evidence for {key}")
