# SPDX-License-Identifier: Apache-2.0
"""Validate the frozen L2 policy at admission, publication and independent re-audit."""

import re

from curator_pretrain.core.candidate_backend import require_release_backend
from curator_pretrain.core.contracts import ContractError, digest

ITEMS = ("membership", "cross_domain_protection", "df_view", "verification")


def identity(config: dict) -> str:
    """Hash frozen policy inputs independently of their installation paths."""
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
            msg = f"Missing frozen policy for stage {name}"
            raise ContractError(msg)
        stages[name] = entry["sha256"]
    return digest(
        {
            "stage_sha256": stages,
            "contract": config["streaming"]["contract"],
            "settings": {k: config.get(k) for k in fields},
            "manifests": config["evaluation"].get("domain_manifests"),
            "eval_manifest": config.get("eval_manifest"),
        }
    )


def _check_approval(key: str, sign: object) -> None:
    if isinstance(sign, dict):
        reviewer = sign.get("approved_by")
        evidence = sign.get("evidence_sha256")
        if (
            sign.get("approved") is True
            and isinstance(reviewer, str)
            and reviewer.strip()
            and isinstance(evidence, str)
            and re.fullmatch(r"[0-9a-f]{64}", evidence)
        ):
            return
    msg = f"Missing approval or reproduction evidence for {key}"
    raise ContractError(msg)


def require_approved_release(config: dict) -> None:
    """Check recorded policy and evidence. This does not replace the independent artifact audit."""
    if config.get("pipeline_mode") != "product" or config.get("evaluation", {}).get("mode") != "release":
        msg = "Only a Product release can publish logical L1 v2 as L2"
        raise ContractError(msg)
    if any(s.get("resolved_l0_labels", {}).get("diagnostic_only") for s in config["sources"]):
        msg = "Historical diagnostic annotations cannot authorize Product release"
        raise ContractError(msg)
    require_release_backend(config)
    note = config.get("release_approval")
    if not isinstance(note, dict) or note.get("policy_sha256") != identity(config):
        msg = "Unapproved Product policy, backend or snapshot"
        raise ContractError(msg)
    for key in ITEMS:
        _check_approval(key, note.get(key))
