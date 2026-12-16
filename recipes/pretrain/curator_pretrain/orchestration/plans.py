# SPDX-License-Identifier: Apache-2.0
"""Plan dispatch is deliberately outside the operators and their config."""

from __future__ import annotations

from curator_pretrain.core.contracts import ContractError


def target(config, requested=None):
    mode = config.get("pipeline_mode")
    if not mode:
        return requested or "normalize"
    stop = {"test": "dedup", "product": "decontam"}[mode]
    if requested is not None and requested != stop:
        raise ContractError(f"{mode} requires --until {stop}. Use the compatibility config for partial runs.")
    return stop


def resolve(config):
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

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
            raise ContractError("Select pipeline_mode explicitly before setting pipeline options")
        return
    if mode not in ("test", "product"):
        raise ContractError("Expected pipeline_mode=test or product")
    for section in ("evaluation", "domain_routing", "dedup"):
        if section in config and not isinstance(config[section], dict):
            raise ContractError(f"{section} must be an object")
    pauses = config.get("diagnostic_pauses", {})
    if not isinstance(pauses, dict) or len(pauses) > 32:
        raise ContractError("Expected a bounded diagnostic_pauses object")
    for point, seconds in pauses.items():
        if not isinstance(point, str):
            raise ContractError("Expected a named diagnostic gate")
        stage, _, item = point.partition(":")
        choices = {"prepare", "md5", "seal", "exact", "fuzzy"} | (
            {"df", "mark", "join"} if mode == "product" else set()
        )
        if (
            stage not in choices
            or type(seconds) not in {float, int}
            or not 0 < seconds <= 300
            or point.endswith(":")
            or (item and stage in {"fuzzy","exact","seal"})
            or (item and stage == "join" and item not in DOMAIN_KEYS)
            or (item and stage == "mark" and any(k not in DOMAIN_KEYS for k in item.split("+")))
            or config.get("evaluation", {}).get("mode") == "release"
        ):
            raise ContractError(f"Invalid or non-diagnostic pause: {point}")
    settings = config.setdefault("streaming", {})
    if not isinstance(settings, dict) or settings.setdefault("contract", "logical-l1-v2") != "logical-l1-v2":
        raise ContractError("New plans require logical-l1-v2. Migrate a copy of the v1 job.")
    if config.setdefault("candidate_backend", "native") not in ("duckdb", "cudf", "native"):
        raise ContractError("candidate_backend must be native, duckdb or cudf")
    limits = config.setdefault("verification_limits", {})
    if not isinstance(limits, dict) or set(limits) - {"component_rows", "component_bytes", "pairs"}:
        raise ContractError("Unknown Fuzzy verification limit")
    for name, n in [("component_rows", 4096), ("component_bytes", 64 << 20), ("pairs", 100000)]:
        value = limits.setdefault(name, n)
        if type(value) is not int or value < 1:
            raise ContractError(f"Invalid verification_limits.{name}")
    if mode == "test":
        if not isinstance(config.get("test_domain"), str) or config["test_domain"] not in DOMAIN_KEYS:
            raise ContractError("Test requires exactly one canonical test_domain")
        if (
            any(k in config for k in ("evaluation", "df_view", "release_approval"))
            or config.get("eval_manifest")
            or config.get("eval_catalog")
        ):
            raise ContractError("Domain Test takes no Eval, DF or publication settings")
        if (
            config.get("dedup", {}).get("reference_pool_artifact_id")
            or config.get("dedup", {}).get("reference_pool_members")
            or config.get("domain_routing", {}).get("reference_sources")
            or config.get("dedup", {}).get("pool_mode", "initial") != "initial"
        ):
            raise ContractError("Domain Test takes selected L0 inputs only")
        config.setdefault("dedup", {}).setdefault("pool_mode", "initial")
    else:
        if "test_domain" in config or config.setdefault("df_view", "D0") not in ("D0", "D1", "D2"):
            raise ContractError("Product takes no test_domain and requires D0, D1 or D2")
        if config.get("evaluation", {}).get("mode") not in ("diagnostic", "release"):
            raise ContractError("Set Product evaluation.mode explicitly")
        if config["evaluation"]["mode"] == "release" and config["candidate_backend"] != "native":
            raise ContractError("Unqualified backend candidates are diagnostic only")


def describe(config):
    if config["pipeline_mode"] == "test":
        from .domain_test.acceptance import describe
    else:
        from .product.acceptance import describe
    from curator_pretrain.core.contracts import digest, file_sha256
    from pathlib import Path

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
            mark="streaming/evaluation.py", combine="streaming/join.py", publish="streaming/publication.py"
        )
    if config["candidate_backend"] != "native":
        operators["candidate"] = "streaming/candidates.py"
    plan = "product" if config["pipeline_mode"] == "product" else "domain_test"
    operators.update(plan=f"orchestration/{plan}/plan.py", acceptance=f"orchestration/{plan}/acceptance.py")
    symbols = {
        "reader":"Source.batches", "dispatch":"Engine.dispatch_range", "exact":"global_exact",
        "signatures_and_cc":"domain_fuzzy", "verify":"verify", "gpu":"DeviceQueue",
        "hook_registry":"resolve_hooks", "receipts":"material", "mark":"mark", "combine":"reconcile",
        "publish":"publish", "candidate":"execute", "plan":"execute",
        "acceptance":"require_release" if plan == "product" else "report",
    }
    stages = {name: {"path": path, "symbol": symbols[name], "sha256": file_sha256(root / path)}
              for name, path in operators.items()}
    domain = config.get("test_domain")
    policies = config["resolved_domain_plan"]["policies"]
    params = next(iter(policies.values()))["dedup"]["minhash"] if policies else {}
    return {
        **describe(config),
        "operators": stages,
        "minhash": params,
        "candidate_parameters_sha256": digest([params, domain or "global"]),
        "comparator": "priority-source-shard-logical_pos-rid-v1",
        "verifiers": {k: v for k, v in config["domain_hooks"].items() if not domain or k == domain},
        "plans": config["resolved_domain_plan"]["source_l1"],
        "diagnostic_pauses": config.get("diagnostic_pauses", {}),
    }


def execute(pipeline):
    if pipeline.config["pipeline_mode"] == "test":
        from .domain_test.plan import execute
    else:
        from .product.plan import execute
    return execute(pipeline)
