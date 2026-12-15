# SPDX-License-Identifier: Apache-2.0
"""Run unmasked native attributes and reconcile them only after their independent producers commit."""

from __future__ import annotations

from contextlib import contextmanager
from functools import partial

from curator_pretrain.core.contracts import EvalPendingError, digest
from curator_pretrain.orchestration.dag import DependencyBlockedError, DependencyGraph, Node
from curator_pretrain.orchestration.domain_dispatch import scoped_pipeline
from curator_pretrain.orchestration.domain_views import annotate_routes, domain_view
from curator_pretrain.orchestration.protection_groups import discover
from curator_pretrain.registry.comparison_pool import coalesce
from curator_pretrain.registry.domain_catalog import execute_step
from curator_pretrain.registry.domain_eval import resolve
from curator_pretrain.stages.s01_normalize.exact_keys import prepare_keys
from curator_pretrain.stages.s02_curation.independent_selection import build_attributes


class IndependentAttributes:
    def __init__(self, graph):
        self.graph = graph
        self.pipeline = graph.pipeline
        self.plan = self.pipeline.config["resolved_domain_plan"]
        self.domains = tuple(sorted(self.plan["recipes"]))
        self.sources = {domain: [] for domain in self.domains}
        self.material = {} if self.pipeline.automation.get("gpu_eval_material") == "same_run" else None

    def bind_source(self, node, possible_routes):
        for domain in possible_routes:
            self.sources[domain].append(node)

    def declare(self, prepared):
        nodes = self.graph.nodes
        nodes.append(Node("prepared.merge", (*prepared, "reference_pool"), self.prepared_pool))
        nodes.append(
            Node(
                "independent.exact",
                ("prepared.merge",),
                lambda ds: self.pipeline._exact(ds["prepared.merge"], "nemo_global_exact_attributes", shared_md5=True),
            )
        )
        self.graph.targets = ["independent.exact"]
        for domain in self.domains:
            f = "fuzzy." + domain
            parents = (*self.sources[domain], "reference_pool") if self.sources[domain] else ("merge",)
            nodes.append(Node(f, parents, partial(self.fuzzy, domain=domain)))
            self.graph.targets.append(f)
            if self.graph.until == "decontam":
                m = "mark." + domain
                nodes.append(
                    Node(
                        m,
                        ("prepared.merge", "merge"),
                        partial(self.mark, domains=(domain,), parent_key="prepared.merge", mode="routes"),
                    )
                )
                self.graph.targets.append(m)

    def prepared_pool(self, deps):
        refs = [v for k, v in deps.items() if k != "reference_pool"]
        history = coalesce(self.pipeline, deps["reference_pool"])
        if history:
            # Old snapshots may predate native keys. Compute keys on their frozen text once.
            refs.append(prepare_keys(self.pipeline, self.pipeline._merge(history)))
        return annotate_routes(self.pipeline, self.pipeline._merge(tuple(refs)))

    def _pool(self, sample):
        return self.pipeline.store.resolve(self.pipeline.store.verify(sample)["inputs"][0]["artifact_id"])

    @contextmanager
    def _locked_view(self, scoped, parent, domains, mode="routes"):
        # domain_view uses the same NativeSession when its Reader/Writer needs a native executor.
        view = (
            domain_view(scoped, parent, domains, mode=mode)
            if self.pipeline.automation["parallel_domain_views"]
            else None
        )
        with self.pipeline.native_session.distributed():
            if view is None:
                view = domain_view(scoped, parent, domains, mode=mode)
            yield view

    def fuzzy(self, deps, *, domain):
        scoped = scoped_pipeline(self.pipeline, domain)
        if "merge" in deps:
            sample = deps["merge"]
            reference = self._pool(sample)
        else:
            candidates = [v for k, v in deps.items() if k != "reference_pool"]
            historical = coalesce(self.pipeline, deps["reference_pool"])
            reference = self.pipeline._merge((*candidates, *historical))
            sample = annotate_routes(self.pipeline, reference)
        with self._locked_view(scoped, sample, (domain,)) as view:
            return execute_step(
                scoped, self.plan["recipes"][domain], "dedup", parent=view, reference=reference, fuzzy_only=True
            )

    def mark(self, deps, *, domains, parent_key, mode):
        if (
            len(
                {
                    digest([self.plan["policies"][d]["decontamination"], self.plan["recipes"][d]["steps"]["decontam"]])
                    for d in domains
                }
            )
            != 1
        ):
            raise DependencyBlockedError(
                "incompatible_decontamination", "Joint eval requires compatible feature policies"
            )
        try:
            evaluation = resolve(self.pipeline.config, domains)
        except EvalPendingError as exc:
            raise DependencyBlockedError("eval_unsealed", str(exc)) from exc
        scoped = scoped_pipeline(self.pipeline, domains[0])
        scoped.scoped_evaluation = evaluation
        scoped.gpu_eval_material = self.material
        with self._locked_view(scoped, deps[parent_key], domains, mode) as parent:
            return execute_step(
                scoped,
                self.plan["recipes"][domains[0]],
                "decontam",
                parent=parent,
                sample=deps["merge"],
                reference=self._pool(deps["merge"]),
                attributes_only=True,
            )

    def finish(self, values, outcomes):
        if "independent.exact" not in values or "merge" not in values:
            return [], {}, {}, False
        exact, official = values["independent.exact"], values["merge"]
        groups = discover(self.pipeline.store, exact)
        policy = self.pipeline.config["domain_routing"].get("exact_protection", "pending_review")
        union_nodes = []
        for scope, detail in groups.items():
            if len(scope) > 1 and (not detail["inherited"] or policy == "union"):
                name = "mark_union." + "+".join(scope)
                union_nodes.append(
                    Node(
                        name,
                        (),
                        lambda _, scope=scope: self.mark(
                            values, domains=scope, parent_key="independent.exact", mode="protection"
                        ),
                    )
                )
        joint = DependencyGraph(self.pipeline, union_nodes).execute()
        outcomes.update(joint["outcomes"])
        values.update(joint["values"])
        branches = {("exact", "all"): exact}
        branches.update({("fuzzy", d): values["fuzzy." + d] for d in self.domains if "fuzzy." + d in values})
        branches.update({("mark", d): values["mark." + d] for d in self.domains if "mark." + d in values})
        branches.update({("mark", n.split(".", 1)[1]): v for n, v in joint["values"].items()})
        marked = build_attributes(self.pipeline, official, self._pool(official), branches)
        values["build.attributes"] = marked
        counts = self.pipeline.store.verify(marked)["metadata"]["decision_counts"]
        candidates = domain_view(self.pipeline, marked, ("candidate",), mode="comparison_role")
        values["build.candidates"] = candidates
        blocked = set()
        for row in self.pipeline.store.iter_rows(
            candidates, columns=["trace_decision_status", "trace_processing_routes"]
        ):
            if row["trace_decision_status"] == "pending":
                blocked.update(row["trace_processing_routes"])
        selected, reports = [], {}

        def select(parent):
            return self.pipeline._select(
                "nemo_independent_diagnostic_select",
                parent,
                {"input": parent.to_dict()},
                {
                    "diagnostic_only": True,
                    "deduplication_status": "completed",
                    "decontamination_status": "diagnostic_only",
                    "independent_decision_artifact_id": marked.artifact_id,
                },
                reason_field="trace_selection_reason",
            )

        final = None if blocked else select(candidates)
        if final is not None:
            values["build.selected"] = final
            selected.append(final)
        for d in self.domains:
            if d in blocked:
                reports[d] = {"status": "waiting", "artifacts": [], "eligible_for_training": False}
                continue
            if final is not None:
                view = domain_view(self.pipeline, final, (d,))
            else:
                view = select(domain_view(self.pipeline, candidates, (d,)))
                selected.append(view)
            values["published." + d] = view
            reports[d] = {"status": "diagnostic", "artifacts": [view.to_dict()], "eligible_for_training": False}
        satisfied = not blocked and all(k in values for k in self.graph.targets)
        return (
            selected,
            reports,
            {"decision_counts": counts, "protection": {"+".join(k): v for k, v in groups.items()}},
            satisfied,
        )
