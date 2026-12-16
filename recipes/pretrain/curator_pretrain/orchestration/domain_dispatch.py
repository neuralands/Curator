# SPDX-License-Identifier: Apache-2.0
"""Recipe binding and shared-pool coordination on the existing NeMo DAG."""

from __future__ import annotations

from copy import copy, deepcopy
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS, _leaves, load_recipe, overlay, permitted
from curator_pretrain.registry.extensions import resolve_extensions
from curator_pretrain.registry.l1_plan import describe_l1
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.shared.paths import RECIPE_DIR

if TYPE_CHECKING:
    from curator_pretrain.orchestration.pipeline import MainPipeline


def effective_domain(config: dict, recipe: dict, source: dict | None = None) -> dict:
    """Resolve engineering and component overrides without mutating another DAG node."""
    settings = {key: deepcopy(config[key]) for key in ("execution", "extensions")}
    origins = dict.fromkeys(_leaves(settings), "run_or_stage_defaults")
    changes = {key: value for key, value in recipe["overrides"].items() if key in settings}
    settings = overlay(settings, changes, origin="domain:" + recipe["name"], origins=origins)
    if source:
        changes = {key: value for key, value in source.get("domain_overrides", {}).items() if key in settings}
        settings = overlay(settings, changes, origin="source:" + source["source_id"], origins=origins)
    run_changes = config.get("domain_overrides", {}).get(recipe["name"], {})
    permitted(run_changes, recipe["allowed_run_overrides"])
    settings = overlay(
        settings, {key: value for key, value in run_changes.items() if key in settings}, origin="run", origins=origins
    )
    resources = recipe["environment"]["resources"]
    if resources.get("execution"):
        settings = overlay(settings, {"execution": resources["execution"]}, origin="domain_resources", origins=origins)
    return {"settings": settings, "origins": origins}


def bind_record_recipes(config: dict, source: dict) -> None:
    if not source.get("resolved_l0_labels"):
        return
    bindings = {}
    for domain in source["annotation_routes"]:
        recipe = load_recipe(domain)
        scoped_source = {**source, "processing_domain": domain, "resolved_domain_recipe": recipe}
        cfg = {**config, "sources": [scoped_source]}
        profile = source_profile(cfg, source["source_id"])
        settings = effective_domain(cfg, recipe, scoped_source)["settings"]
        base = source_profile(config, source["source_id"])["policy"]["normalize"]
        if profile["policy"]["normalize"] != base:
            msg = "One source L1 requires one compatible source Exact, normalization and DF layout"
            raise ContractError(msg)
        components = resolve_extensions(settings, RECIPE_DIR, whitespace_cap=base["max_whitespace_run_chars"])
        bindings[domain] = {
            "sha256": recipe["sha256"],
            "version": recipe["version"],
            "policy": profile["policy"],
            "extensions": settings["extensions"],
            "components": [
                binding.describe() for slot in ("cleaner", "after_clean", "rules") for binding in components[slot]
            ],
        }
    source["record_recipes"] = bindings


def comparison_plan(config: dict) -> dict:
    """Freeze source policies and the comparison space selected by the active plan."""
    unknown = set(config.get("domain_overrides", {})) - DOMAIN_KEYS
    if unknown:
        msg = f"Unknown Domain run overrides: {sorted(unknown)}"
        raise ContractError(msg)
    routing = config.get("domain_routing", {})
    if (
        not isinstance(routing, dict)
        or set(routing) - {"reference_sources", "fuzzy_scope", "exact_protection", "decision_order"}
        or routing.get("decision_order", "exact_first") not in {"exact_first", "independent"}
        or routing.get("exact_protection", "pending_review") not in {"pending_review", "union"}
        or not isinstance(routing.get("reference_sources", {}), dict)
    ):
        msg = "domain_routing accepts an explicit reference_sources source-ID to Domain map only"
        raise ContractError(msg)
    routes = dict(routing.get("reference_sources", {}))
    if any(not isinstance(k, str) or not k or v not in DOMAIN_KEYS for k, v in routes.items()):
        msg = "Reference-source routes require valid source identities and supported Domains"
        raise ContractError(msg)
    recipes, policies, effective, source_policies = {}, {}, {}, {}
    source_l1 = {}
    for source in config["sources"]:
        domain, recipe = source["processing_domain"], source["resolved_domain_recipe"]
        if source["source_id"] in routes and routes[source["source_id"]] != domain:
            msg = "Candidate and reference source Domain assignments disagree"
            raise ContractError(msg)
        routes[source["source_id"]] = domain
        recipes[domain] = recipe
        resolved = source_profile(config, source["source_id"])
        source_policies[source["source_id"]] = resolved
        policy = resolved["policy"]
        semantic = deepcopy(policy)
        semantic["dedup"].pop("keep_fuzzy_duplicates")
        semantic.pop("normalize")
        if domain in policies and policies[domain] != semantic:
            msg = "Sources within one Domain task must share Dedup/Decontam semantics; split incompatible methods into separate runs"
            raise ContractError(msg)
        policies[domain] = semantic
        execution = effective_domain(config, recipe, source)
        effective[source["source_id"]] = execution
        settings = execution["settings"]
        if source["resolved_source_recipe"]["status"] == "wired":
            from curator_pretrain.orchestration.config import _validate_extensions

            _validate_extensions(settings["extensions"])
            components = resolve_extensions(
                settings, RECIPE_DIR, whitespace_cap=policy["normalize"]["max_whitespace_run_chars"]
            )
            source_l1[source["source_id"]] = describe_l1(
                source, resolved, components, settings["execution"]["data_mode"],pipeline_mode=config.get("pipeline_mode"),df_view=config.get("df_view","D0")
            )
        else:
            source_l1[source["source_id"]] = {"status": "source_preparation_unsupported"}
    for source in config["sources"]:
        for domain, record_recipe in source.get("record_recipes", {}).items():
            recipes[domain] = load_recipe(domain)
            semantic = {k: deepcopy(v) for k, v in record_recipe["policy"].items() if k != "normalize"}
            semantic["dedup"].pop("keep_fuzzy_duplicates", None)
            if domain in policies and policies[domain] != semantic:
                msg = f"Incompatible source methods for {domain}"
                raise ContractError(msg)
            policies[domain] = semantic
    for domain in (set(routes.values()) | ({config["test_domain"]} if config.get("test_domain") else set())) - recipes.keys():
        recipe = load_recipe(domain)
        recipes[domain] = recipe
        # Reference-only Domains inherit the frozen run Default and Domain changes.
        from curator_pretrain.registry.profiles import common_policy

        base = common_policy({**config, "sources": [], "resolved_domain_plan": None})
        origins = {}
        base = overlay(
            base,
            {k: v for k, v in recipe["overrides"].items() if k in base},
            origin="domain:" + domain,
            origins=origins,
        )
        base = overlay(
            base,
            {k: v for k, v in config.get("domain_overrides", {}).get(domain, {}).items() if k in base},
            origin="run",
            origins=origins,
        )
        policies[domain] = {k: v for k, v in base.items() if k != "normalize"}
        policies[domain]["dedup"].pop("keep_fuzzy_duplicates")
    scope = _comparison_scope(config, routing, recipes, policies)
    _check_comparison(config, routing, scope, policies)
    return {
        "schema_version": "1.0",
        "source_routes": routes,
        "recipes": recipes,
        "policies": policies,
        "fuzzy_scope": scope,
        **({"decision_order": routing["decision_order"]} if "decision_order" in routing else {}),
        "effective_execution": effective,
        "effective_source_policies": source_policies,
        "source_l1": source_l1,
        "global_exact": "disabled" if config.get("pipeline_mode")=="test" else "full_frozen_candidates_and_reference",
        "eval_scope": "disabled" if config.get("pipeline_mode")=="test" else "common_and_domain" if config.get("evaluation") else "legacy_complete_sealed_union",
        "df_scope": "disabled" if config.get("pipeline_mode")=="test" else config.get("df_view","full_frozen_normalized_sources"),
        "record_router": "accepted_l0_v2_or_legacy_source_binding",
        "record_routes": {
            s["source_id"]: s["annotation_routes"] for s in config["sources"] if s.get("annotation_routes")
        },
    }


def _check_comparison(config: dict, routing: dict, scope: str, policies: dict) -> None:
    if routing.get("decision_order") == "independent" and (
        scope != ("global" if config.get("pipeline_mode")=="product" else "domain")
        or ("streaming" not in config and config.get("evaluation", {}).get("mode") != "diagnostic")
        or any(p["dedup"].get("implementation") != "nemo" for p in policies.values())
    ):
        msg = "Independent attributes require NeMo dedup, the plan's Fuzzy scope and streaming or diagnostic evaluation"
        raise ContractError(msg)


def _comparison_scope(config: dict, routing: dict, recipes: dict, policies: dict) -> str:
    override_scope = routing.get("fuzzy_scope")
    if config.get("pipeline_mode"):
        if len({digest(p["dedup"]["minhash"]) for p in policies.values()})>1:
            raise ContractError("All participating sources must use one shared MinHash configuration")
        return override_scope
    if override_scope is not None and override_scope not in {"pool", "domain"}:
        msg = "domain_routing.fuzzy_scope must be pool or domain"
        raise ContractError(msg)
    scopes = {override_scope or r["fuzzy_scope"] for r in recipes.values()}
    if len(scopes) > 1:
        msg = (
            "Do not mix pool-wide and isolated Domain Fuzzy tasks in one run; choose one explicit comparison topology"
        )
        raise ContractError(msg)
    scope = next(iter(scopes), "pool")
    if scope == "pool" and len({digest(p["dedup"]) for p in policies.values()}) > 1:
        msg = (
            "Pool-wide Fuzzy needs one compatible native signature policy; choose Domain scope for independent methods"
        )
        raise ContractError(msg)
    if (
        scope == "pool"
        and len(
            {
                digest(
                    {
                        "policy": policies[d]["dedup"],
                        "step": recipes[d]["steps"]["dedup"],
                        "execution": effective_domain(config, recipes[d])["settings"]["execution"],
                        "substring": effective_domain(config, recipes[d])["settings"]["extensions"].get("substring"),
                        "environment": {
                            key: recipes[d]["environment"][key]
                            for key in (
                                "base_lock_sha256",
                                "requirements_sha256",
                                "lock_sha256",
                                "resources",
                                "capabilities",
                            )
                        },
                    }
                )
                for d in recipes
            }
        )
        > 1
    ):
        msg = "Shared Fuzzy/selection requires compatible L2 methods, environment/resources; select domain scope for independent versions"
        raise ContractError(msg)
    return scope


def scoped_pipeline(pipeline: MainPipeline, domain: str, *, source: dict | None = None) -> MainPipeline:
    scoped = copy(pipeline)
    config = dict(pipeline.config)
    config["resolved_processing_profiles"] = deepcopy(config["resolved_processing_profiles"])
    plan = config["resolved_domain_plan"]
    recipe = plan["recipes"][domain]
    config.update(effective_domain(config, recipe, source)["settings"])
    policy = deepcopy(config["resolved_processing_profiles"]["defaults"])
    if source is not None:
        policy["normalize"] = source_profile(config, source["source_id"])["policy"]["normalize"]
    policy.update(deepcopy(plan["policies"][domain]))
    policy["dedup"]["keep_fuzzy_duplicates"] = False
    # This is the already checked task policy, not a removal of compatibility checks.
    config["_comparison_sources"] = []
    profiles = config["resolved_processing_profiles"]
    profiles["profiles"][profiles["default_profile"]]["policy"] = policy
    gpu = recipe["environment"]["resources"].get("decontamination_gpu")
    if gpu:
        policy["decontamination"]["gpu"] = overlay(
            {"gpu": policy["decontamination"]["gpu"]}, {"gpu": gpu}, origin="domain_resources", origins={}
        )["gpu"]
    scoped.config = config
    scoped.components = resolve_extensions(config, RECIPE_DIR)
    scoped.domain_parent = pipeline
    # Inherited values are checked against the parent's frozen request. Copy
    # only the changed sections; avoid cloning all other sources per DAG node.
    scoped.domain_config_snapshot = {k: v if v is pipeline.config.get(k) else deepcopy(v) for k, v in config.items()}
    scoped.domain_execution = {
        "domain": domain,
        "recipe": recipe,
        "policy": policy,
        "effective_settings": effective_domain(config, recipe, source),
    }
    return scoped
