# SPDX-License-Identifier: Apache-2.0
"""Plan dispatch is deliberately outside the operators and their config."""

from __future__ import annotations

from typing import TYPE_CHECKING

from curator_pretrain.core.candidate_backend import require_release_backend, resolve_backend
from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    from curator_pretrain.orchestration.pipeline import MainPipeline

_MAX_PAUSES = 32
_MAX_PAUSE_SECONDS = 300


def target(config: dict, requested: str | None = None) -> str:
    mode = config.get("pipeline_mode")
    if not mode:
        return requested or "normalize"
    stop = {"test": "dedup", "product": "decontam"}[mode]
    if requested is not None and requested != stop:
        msg = f"{mode} requires --until {stop}. Use the compatibility config for partial runs."
        raise ContractError(msg)
    return stop


def resolve(config: dict) -> None:
    mode = config.get("pipeline_mode")
    fields = {
        "diagnostic_pauses",
        "test_domain",
        "candidate_backend",
        "df_view",
        "release_approval",
        "verification_limits",
    }
    if "pipeline_mode" not in config:
        if fields.intersection(config):
            msg = "Select pipeline_mode explicitly before setting pipeline options"
            raise ContractError(msg)
        return
    if mode not in ("test", "product"):
        msg = "Expected pipeline_mode=test or product"
        raise ContractError(msg)
    for section in ("evaluation", "domain_routing", "dedup", "streaming"):
        if section in config and not isinstance(config[section], dict):
            msg = f"{section} must be an object"
            raise ContractError(msg)
    _check_pauses(config)
    _resolve_settings(config)
    _check_mode(config)


def _check_pauses(config: dict) -> None:
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    mode = config["pipeline_mode"]
    pauses = config.get("diagnostic_pauses", {})
    if not isinstance(pauses, dict) or len(pauses) > _MAX_PAUSES:
        msg = "Expected a bounded diagnostic_pauses object"
        raise ContractError(msg)
    for point, seconds in pauses.items():
        if not isinstance(point, str):
            msg = "Expected a named diagnostic gate"
            raise ContractError(msg)
        stage, _, item = point.partition(":")
        choices = {"prepare", "md5", "seal", "exact", "fuzzy"} | (
            {"df", "mark", "join"} if mode == "product" else set()
        )
        if (
            stage not in choices
            or type(seconds) not in {float, int}
            or not 0 < seconds <= _MAX_PAUSE_SECONDS
            or point.endswith(":")
            or (item and stage in {"fuzzy", "exact", "seal"})
            or (item and stage == "join" and item not in DOMAIN_KEYS)
            or (item and stage == "mark" and any(k not in DOMAIN_KEYS for k in item.split("+")))
            or config.get("evaluation", {}).get("mode") == "release"
        ):
            msg = f"Invalid or non-diagnostic pause: {point}"
            raise ContractError(msg)


def _resolve_settings(config: dict) -> None:
    settings = config.setdefault("streaming", {})
    if not isinstance(settings, dict) or settings.setdefault("contract", "logical-l1-v2") != "logical-l1-v2":
        msg = "New plans require logical-l1-v2. Migrate a copy of the v1 job."
        raise ContractError(msg)
    config["candidate_backend"] = resolve_backend(config)
    limits = config.setdefault("verification_limits", {})
    if not isinstance(limits, dict) or set(limits) - {"component_rows", "component_bytes", "pairs"}:
        msg = "Unknown Fuzzy verification limit"
        raise ContractError(msg)
    for name, n in [("component_rows", 4096), ("component_bytes", 64 << 20), ("pairs", 100000)]:
        value = limits.setdefault(name, n)
        if type(value) is not int or value < 1:
            msg = f"Invalid verification_limits.{name}"
            raise ContractError(msg)


def _check_mode(config: dict) -> None:
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    mode = config["pipeline_mode"]
    if mode == "test":
        if not isinstance(config.get("test_domain"), str) or config["test_domain"] not in DOMAIN_KEYS:
            msg = "Test requires exactly one canonical test_domain"
            raise ContractError(msg)
        if (
            any(k in config for k in ("evaluation", "df_view", "release_approval"))
            or config.get("eval_manifest")
            or config.get("eval_catalog")
        ):
            msg = "Domain Test takes no Eval, DF or publication settings"
            raise ContractError(msg)
        if (
            config.get("dedup", {}).get("reference_pool_artifact_id")
            or config.get("dedup", {}).get("reference_pool_members")
            or config.get("domain_routing", {}).get("reference_sources")
            or config.get("dedup", {}).get("pool_mode", "initial") != "initial"
        ):
            msg = "Domain Test takes selected L0 inputs only"
            raise ContractError(msg)
        config.setdefault("dedup", {}).setdefault("pool_mode", "initial")
    else:
        if "test_domain" in config or config.setdefault("df_view", "D0") not in ("D0", "D1", "D2"):
            msg = "Product takes no test_domain and requires D0, D1 or D2"
            raise ContractError(msg)
        if config.get("evaluation", {}).get("mode") not in ("diagnostic", "release"):
            msg = "Set Product evaluation.mode explicitly"
            raise ContractError(msg)
        if config["evaluation"]["mode"] == "release":
            require_release_backend(config)


def describe(config: dict) -> dict:
    if config["pipeline_mode"] == "test":
        from .domain_test.acceptance import describe
    else:
        from .product.acceptance import describe
    from pathlib import Path

    from curator_pretrain.core.contracts import digest, file_sha256
    from curator_pretrain.registry.domain_hooks import selected_verifiers

    root = Path(__file__).parents[1]
    operators = {
        "reader": "streaming/source.py",
        "dispatch": "streaming/graph.py",
        "exact": "streaming/rank.py",
        "signatures_and_cc": "streaming/fuzzy.py",
        "verify": "streaming/verification.py",
        "gpu": "streaming/device.py",
        "hook_registry": "registry/domain_hooks.py",
        "receipts": "streaming/material.py",
    }
    if config["pipeline_mode"] == "product":
        operators.update(
            mark="streaming/evaluation.py",
            combine="streaming/join.py",
            publish="streaming/publication.py",
            approval_policy="core/release_policy.py",
        )
    operators.update(candidate="streaming/candidates.py", backend="core/candidate_backend.py")
    plan = "product" if config["pipeline_mode"] == "product" else "domain_test"
    operators.update(plan=f"orchestration/{plan}/plan.py", acceptance=f"orchestration/{plan}/acceptance.py")
    symbols = {
        "reader": "Source.batches",
        "dispatch": "Engine.dispatch_range",
        "exact": "global_exact",
        "signatures_and_cc": "domain_fuzzy",
        "verify": "verify",
        "gpu": "DeviceQueue",
        "hook_registry": "resolve_hooks",
        "receipts": "material",
        "mark": "mark",
        "combine": "reconcile",
        "publish": "publish",
        "candidate": "execute",
        "plan": "execute",
        "approval_policy": "require_approved_release",
        "backend": "resolve_backend",
        "acceptance": "require_release" if plan == "product" else "report",
    }
    stages = {
        name: {"path": path, "symbol": symbols[name], "sha256": file_sha256(root / path)}
        for name, path in operators.items()
    }
    domain = config.get("test_domain")
    policies = config["resolved_domain_plan"]["policies"]
    params = next(iter(policies.values()))["dedup"]["minhash"] if policies else {}
    return {
        **describe(config),
        "operators": stages,
        "minhash": params,
        "candidate_parameters_sha256": digest([params, domain or "global"]),
        "comparator": "priority-source-shard-logical_pos-rid-v1",
        "verifiers": selected_verifiers(config),
        "plans": config["resolved_domain_plan"]["source_l1"],
        "diagnostic_pauses": config.get("diagnostic_pauses", {}),
    }


def execute(pipeline: MainPipeline) -> dict:
    if pipeline.config["pipeline_mode"] == "test":
        from .domain_test.plan import execute
    else:
        from .product.plan import execute
    return execute(pipeline)
