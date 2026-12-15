# SPDX-License-Identifier: Apache-2.0
"""Run independent sealed-evaluation groups after shared native dedup selection."""

from collections import Counter, defaultdict
from functools import partial

from curator_pretrain.core.contracts import ContractError, EvalPendingError, digest
from curator_pretrain.orchestration.dag import DependencyBlockedError, DependencyGraph, Node
from curator_pretrain.orchestration.domain_dispatch import scoped_pipeline
from curator_pretrain.orchestration.domain_views import domain_view
from curator_pretrain.registry.domain_catalog import execute_step
from curator_pretrain.registry.domain_eval import resolve


def discover(store, ref):
    groups = defaultdict(lambda: {"routes": Counter(), "rows": 0, "inherited": 0})
    for row in store.iter_rows(ref, columns=["trace_processing_routes", "trace_exact_protection_domains"]):
        routes = row["trace_processing_routes"]
        protected = tuple(sorted(set(row["trace_exact_protection_domains"] or routes)))
        if not routes or set(routes) - set(protected):
            msg = "Global Exact dropped a surviving record's protection scope"
            raise ContractError(msg)
        entry = groups[protected]
        entry["rows"] += 1
        entry["inherited"] += bool(set(protected) - set(routes))
        entry["routes"].update(routes)
    return groups


def run_groups(pipeline, values, dedup_names):
    plan = pipeline.config["resolved_domain_plan"]
    settings = pipeline.config["evaluation"]
    nodes, memberships, stats = [], defaultdict(list), {}
    resources = {} if pipeline.automation.get("gpu_eval_material", "separate") == "same_run" else None
    sample = values["merge"]
    pool = pipeline.store.resolve(pipeline.store.verify(sample)["inputs"][0]["artifact_id"])

    def run(_deps, *, ref, domains, detail):
        policy = pipeline.config.get("domain_routing", {}).get("exact_protection", "pending_review")
        if detail["inherited"] and policy == "pending_review" and settings["mode"] == "release":
            msg = "exact_scope_pending_review"
            raise DependencyBlockedError(msg, f"Cross-domain Exact protection requires approval: {domains}")
        if (
            len(
                {
                    digest((plan["policies"][d]["decontamination"], plan["recipes"][d]["steps"]["decontam"]))
                    for d in domains
                }
            )
            != 1
        ):
            msg = "incompatible_decontamination"
            raise DependencyBlockedError(msg, f"Joint protection requires one compatible feature policy: {domains}")
        try:
            evaluation = resolve(pipeline.config, domains)
        except EvalPendingError as exc:
            msg = "eval_unsealed"
            raise DependencyBlockedError(msg, str(exc)) from exc
        scoped = scoped_pipeline(pipeline, domains[0])
        scoped.scoped_evaluation = evaluation
        scoped.gpu_eval_material = resources
        with pipeline.native_session.distributed():
            parent = domain_view(pipeline, ref, domains, mode="protection")
            return execute_step(
                scoped, plan["recipes"][domains[0]], "decontam", parent=parent, sample=sample, reference=pool
            )

    for name in dedup_names:
        if name not in values:
            for d in name.split(".", 1)[1].split("+"):
                memberships[d].append(name)
            continue
        ref = values[name]
        for domains, detail in discover(pipeline.store, ref).items():
            suffix = name.split(".", 1)[1] + "/" + "+".join(domains)
            group = "protection." + suffix
            stats[group] = detail
            nodes.append(Node(group, (), partial(run, ref=ref, domains=domains, detail=detail)))
            for d in sorted(detail["routes"]):
                if plan["fuzzy_scope"] == "domain" and d != name.split(".", 1)[1]:
                    continue
                view = "published." + suffix + "/" + d
                nodes.append(
                    Node(view, (group,), lambda deps, k=group, domain=d: domain_view(pipeline, deps[k], (domain,)))
                )
                memberships[d].append(view)
    result = DependencyGraph(pipeline, nodes).execute()
    reports = {}
    for domain in sorted(plan["recipes"]):
        related = memberships[domain]
        missing = [k for k in related if k not in result["values"]]
        refs = [result["values"][k].to_dict() for k in related if k in result["values"]]
        state = (
            "waiting"
            if missing
            else "diagnostic"
            if settings["mode"] == "diagnostic"
            else "published"
            if refs
            else "no_survivors"
        )
        reports[domain] = {
            "status": state,
            "artifacts": refs,
            "pending_nodes": missing,
            "eligible_for_training": False,
        }
    return result, reports, stats
