# SPDX-License-Identifier: Apache-2.0
"""Resolve Common and Domain evaluation policies separately from training Pool membership."""

from __future__ import annotations

import hashlib
import json
from copy import deepcopy
from pathlib import Path

from curator_pretrain.core.contracts import ContractError, EvalPendingError, digest
from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS
from curator_pretrain.registry.eval_catalog import (
    _FileInventory,
    _inside,
    _validate_inventory,
    _validated_file,
    _validated_targets,
    load_catalog,
    manifest_template,
    reference_policy,
    target_requirements,
)
from curator_pretrain.shared.paths import RECIPE_DIR

COMMON = "configs/eval/common_eval.json"
ASSETS = "/mnt/shared/team/Data/Curator/eval_bench"


def _frozen(path):
    raw = path.read_bytes()
    return {"sha256": hashlib.sha256(raw).hexdigest(), "utf8_json": raw.decode("utf-8")}


def _decode(ref):
    if not ref or hashlib.sha256(ref["utf8_json"].encode()).hexdigest() != ref["sha256"]:
        msg = "Invalid frozen Eval document SHA-256"
        raise ContractError(msg)
    return json.loads(ref["utf8_json"])


def bind(config, folder):
    settings = config["evaluation"]
    if (
        not isinstance(settings, dict)
        or set(settings) - {"mode", "common_policy", "asset_root", "domain_manifests"}
        or settings.get("mode", "release") not in {"release", "diagnostic"}
        or config.get("eval_manifest")
        or settings.get("common_policy", COMMON) != COMMON
    ):
        msg = "Use one Eval contract, the project Common policy and explicit release/diagnostic mode"
        raise ContractError(msg)
    assets = (folder / settings.get("asset_root", ASSETS)).resolve()
    settings.update(asset_root=str(assets), mode=settings.get("mode", "release"))
    supplied = settings.get("domain_manifests", {})
    if not isinstance(supplied, dict) or set(supplied) - DOMAIN_KEYS:
        msg = "domain_manifests requires one pinned path per participating named domain"
        raise ContractError(msg)
    frozen = config["frozen_policy_files"]
    frozen["eval:common"] = _frozen(RECIPE_DIR / COMMON)
    for domain in sorted(DOMAIN_KEYS):
        path = Path(__file__).resolve().parents[1] / "domain_recipes" / domain / f"{domain}_eval.json"
        frozen["policy:" + domain] = _frozen(path)
    for domain, value in supplied.items():
        if not isinstance(value, str) or not value or Path(value).is_absolute() or ".." in Path(value).parts:
            msg = "A domain seal must name a versioned relative path below the Eval asset root"
            raise ContractError(msg)
        path = (assets / value).resolve()
        if not path.is_relative_to(assets):
            msg = "An Eval manifest resolves outside the asset root"
            raise ContractError(msg)
        if path.is_file():
            frozen["seal:" + domain] = _frozen(path)
    plan(frozen, load_catalog(Path(config["eval_catalog"])))


def plan(frozen, catalog):
    known = {v["id"] for v in catalog["union_targets"]}
    common = _decode(frozen["eval:common"])

    def valid(policy, owner):
        if (
            policy.get("owner") != owner
            or policy.get("schema_version") != "1"
            or not policy.get("version")
            or policy.get("status") not in {"approved", "draft"}
            or not isinstance(policy.get("targets"), list)
            or set(policy["targets"]) - known
            or len(policy["targets"]) != len(set(policy["targets"]))
        ):
            msg = f"Invalid {owner} Eval policy or catalog target"
            raise ContractError(msg)

    valid(common, "common")
    if not common["targets"]:
        msg = "Common Eval must declare mandatory protection"
        raise ContractError(msg)
    routes = common["additional_assignments"]
    if set(routes) - known or any(
        not isinstance(ds, list) or not ds or set(ds) - DOMAIN_KEYS for ds in routes.values()
    ):
        msg = "Additional catalog assignments require explicit destination domains"
        raise ContractError(msg)
    scopes = {}
    for domain in sorted(DOMAIN_KEYS):
        reference = frozen["policy:" + domain]
        policy = _decode(reference)
        valid(policy, domain)
        removed, extra = policy["removals"], policy["additions"]
        if (
            not isinstance(removed, dict)
            or not isinstance(extra, list)
            or set(extra) - known
            or set(removed) - set(policy["targets"])
            or set(removed) & set(common["targets"])
            or any(not isinstance(v, str) or not v.strip() for v in removed.values())
        ):
            msg = f"Invalid {domain} Eval amendment or attempt to remove Common protection"
            raise ContractError(msg)
        origins = {}
        for origin, targets in (
            ("common", common["targets"]),
            ("default", set(policy["targets"]) - set(removed)),
            ("addition", extra),
            ("catalog_assignment", [k for k, ds in routes.items() if domain in ds]),
        ):
            for key in sorted(targets):
                origins.setdefault(key, []).append(origin)
        scopes[domain] = {
            "origins": origins,
            "common_sha256": frozen["eval:common"]["sha256"],
            "policy_sha256": reference["sha256"],
            "approved": common["status"] == policy["status"] == "approved",
        }
    assigned = set().union(*(set(s["origins"]) for s in scopes.values()))
    unassigned = {k: v for k, v in target_requirements(catalog).items() if k not in assigned}
    return {"domains": scopes, "unassigned_catalog": unassigned}


def execution_scope(config: dict) -> dict:
    """Report the configured route without changing frozen policy or artifact identity."""
    plan = config["resolved_domain_plan"]
    return {
        "l1_contract": config.get("streaming", {}).get("contract", "physical"),
        "decision_order": plan.get("decision_order", "exact_first"),
        "fuzzy_scope": plan["fuzzy_scope"],
        "eval_mode": "disabled" if config.get("pipeline_mode")=="test" else config["evaluation"].get("mode", "release") if "evaluation" in config else "legacy",
        "exact_protection": config.get("domain_routing", {}).get("exact_protection", "pending_review"),
    }


def scope_report(config):
    """Show declarations before expensive verification of the underlying reference tables."""
    result = {**config["resolved_domain_plan"], **execution_scope(config)}
    if config.get("pipeline_mode"):
        from curator_pretrain.registry.domain_hooks import selected_verifiers

        result["pipeline_mode"] = config["pipeline_mode"]
        result["candidate_backend"] = config["candidate_backend"]
        result["verifiers"] = selected_verifiers(config)
    if "evaluation" not in config:
        return result
    frozen = config["frozen_policy_files"]
    resolved = plan(frozen, load_catalog(Path(config["eval_catalog"])))
    result["comparison"] = {
        k: config["dedup"].get(k)
        for k in ("pool_mode", "reference_pool_artifact_id", "reference_pool_members", "source_priority")
    }
    result["unassigned_catalog"] = resolved["unassigned_catalog"]
    result["eval_domains"] = {}
    for domain, item in resolved["domains"].items():
        pin = frozen.get("seal:" + domain)
        seal = _decode(pin) if pin else {}
        declared = {f["target_id"] for f in seal.get("files", [])}
        result["eval_domains"][domain] = {
            **item,
            "manifest_sha256": pin["sha256"] if pin else None,
            "declared_status": seal.get("status", "missing"),
            "declared_files_for": sorted(declared),
            "missing_file_declarations": sorted(set(item["origins"]) - declared),
            "assets_checked": False,
        }
    return result


def preview(config, domain):
    path = Path(config["eval_catalog"])
    scope = plan(config["frozen_policy_files"], load_catalog(path))["domains"][domain]
    template = manifest_template(path)
    return {
        **template,
        "schema_version": "2.3",
        "kind": "domain_eval",
        "domain": domain,
        "common_sha256": scope["common_sha256"],
        "policy_sha256": scope["policy_sha256"],
        "targets": [r for r in template["targets"] if r["target_id"] in scope["origins"]],
    }


def _project(catalog, identities):
    return {
        **catalog,
        "union_targets": [r for r in catalog["union_targets"] if r["id"] in identities],
        "marin_reference_inventory": [
            r for r in catalog["marin_reference_inventory"] if r["union_target_id"] in identities
        ],
    }


def combine(frozen, catalog, domains, mode):
    resolution = plan(frozen, catalog)
    targets, files, seals, origins = {}, {}, {}, {}
    for domain in sorted(set(domains)):
        scope = resolution["domains"][domain]
        if mode == "release" and not scope["approved"]:
            msg = f"{domain}: Common or Domain Eval allocation awaits approval"
            raise EvalPendingError(msg)
        if mode == "release" and "required" in resolution["unassigned_catalog"].values():
            msg = "Required catalog targets still await an audited domain assignment"
            raise EvalPendingError(msg)
        pinned = frozen.get("seal:" + domain)
        if not pinned:
            msg = f"{domain}: missing frozen Domain Eval manifest"
            raise EvalPendingError(msg)
        seal = _decode(pinned)
        if seal.get("status") not in ({"sealed"} if mode == "release" else {"sealed", "partial"}):
            msg = f"{domain}: Eval material is {seal.get('status')}"
            raise EvalPendingError(msg)
        if (
            seal.get("domain") != domain
            or seal.get("schema_version") != "2.3"
            or seal.get("kind") != "domain_eval"
            or not seal.get("revision")
            or not seal.get("eval_suite_id")
            or seal.get("catalog_sha256") != catalog["catalog_sha256"]
            or any(seal.get(k) != scope[k] for k in ("common_sha256", "policy_sha256"))
        ):
            msg = f"{domain}: seal does not identify its frozen policies, catalog and revision"
            raise ContractError(msg)
        rows = seal.get("targets", [])
        actual = {v["target_id"] for v in rows}
        expected = set(scope["origins"])
        if len(rows) != len(actual) or actual - expected or (mode == "release" and actual != expected):
            msg = f"{domain}: invalid target coverage; missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
            raise ContractError(msg)
        file_sets = {key: [] for key in actual}
        for entry in seal["files"]:
            key = entry["target_id"]
            if key not in actual:
                msg = f"File outside {domain} coverage: {key}"
                raise ContractError(msg)
            file_sets[key].append(entry)
        for row in rows:
            key = row["target_id"]
            bundle = sorted(file_sets[key], key=lambda f: (f["reference_id"], f["sha256"], f["path"]))
            if key in targets and (targets[key] != row or files[key] != bundle):
                msg = f"Conflicting claims or inventories for shared Eval target {key}"
                raise ContractError(msg)
            targets[key], files[key] = row, bundle
        origins[domain] = scope["origins"]
        seals[domain] = pinned["sha256"]
    return {
        "schema_version": "2.3",
        "kind": "domain_eval_union",
        "status": "sealed" if mode == "release" else "partial",
        "origins": origins,
        "domain_manifests": seals,
        "catalog_sha256": catalog["catalog_sha256"],
        "targets": [targets[k] for k in sorted(targets)],
        "files": [f for k in sorted(files) for f in files[k]],
        "missing_targets": sorted(set().union(*(set(v) for v in origins.values())) - {k for k in targets if files[k]}),
    }


def validate_assets(manifest, catalog, root, *, replay=False):
    from collections import defaultdict

    data = deepcopy(manifest)
    entries = data["files"]
    if not entries:
        msg = "Domain Eval contains no actual reference Parquet files"
        raise EvalPendingError(msg)
    scope = _project(catalog, {v["target_id"] for v in data["targets"]})
    if data["status"] == "partial":
        for row in data["targets"]:
            if (row.get("coverage_report") or {}).get("sha256"):
                _inside(root, row["coverage_report"])
        inventory = _FileInventory(set(), defaultdict(set))
        policies = {}
        for entry in entries:
            policies[entry["reference_id"]] = reference_policy(scope, entry)
            _validated_file(entry, root, {r["id"] for r in scope["union_targets"]}, inventory)
        return policies
    for row in data["targets"]:
        report = row["coverage_report"]
        if replay:
            report["path"] = f"eval-index/sealed-coverage/{report['sha256']}.json"
        key = row["target_id"]
        roster = sorted(
            (e for e in entries if e["target_id"] == key), key=lambda e: (e["reference_id"], e["sha256"], e["path"])
        )
        proof = json.loads(_inside(root, report).read_bytes())
        # Attest the complete revision/split/extraction/row-count inventory, including multiple reference IDs.
        if proof.get("material_sha256") != digest(roster):
            msg = f"Unreviewed file inventory or extraction parameters for {key}"
            raise ContractError(msg)
        if (
            key == "mbpp-plus"
            and roster
            and (
                sum(e["record_count"] for e in roster) <= 10
                or all("micro" in e["reference_id"].lower() for e in roster)
            )
        ):
            msg = "MBPP+ requires the full requested inventory in addition to any Micro210 slice"
            raise ContractError(msg)
    if replay:
        for entry in entries:
            entry["path"] = f"eval-index/sealed-inputs/{entry['sha256']}.parquet"
    targets = _validated_targets(data, scope, root)
    return _validate_inventory(data, scope, root, targets)


def resolve(config, domains):
    settings = config["evaluation"]
    catalog = load_catalog(Path(config["eval_catalog"]))
    union = combine(config["frozen_policy_files"], catalog, domains, settings["mode"])
    root = Path(settings["asset_root"])
    return {
        **union,
        "reference_validation_policies": validate_assets(union, catalog, root),
        "manifest_directory": str(root),
        "manifest_sha256": digest(union),
    }


def replay(evaluation, root, frozen):
    from curator_pretrain.registry.eval_catalog import _validate_catalog

    catalog = _decode(frozen["eval_catalog"])
    _validate_catalog(catalog)
    catalog["catalog_sha256"] = frozen["eval_catalog"]["sha256"]
    union = combine(frozen, catalog, sorted(evaluation["domain_manifests"]), "release")
    if (
        evaluation.get("manifest_sha256") != digest(union)
        or any(evaluation.get(k) != v for k, v in union.items())
        or evaluation.get("reference_validation_policies") != validate_assets(union, catalog, root, replay=True)
    ):
        msg = "Published L2 does not match the exact frozen Common and Domain seals"
        raise ContractError(msg)
