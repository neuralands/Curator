# SPDX-License-Identifier: Apache-2.0
"""Declare the existing L0-L2 NeMo operations as explicit dependency nodes."""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, ContractError, EvalPendingError, digest, require_eval
from curator_pretrain.orchestration.dag import DependencyBlockedError, DependencyGraph, Node
from curator_pretrain.orchestration.domain_dispatch import scoped_pipeline
from curator_pretrain.registry.domain_catalog import execute_step
from curator_pretrain.registry.domain_eval import execution_scope
from curator_pretrain.stages.s01_normalize.raw_formats import require_normalization_reader
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

if TYPE_CHECKING:
    from curator_pretrain.orchestration.pipeline import MainPipeline


class MainGraph:
    def __init__(self, pipeline: MainPipeline, until: str):
        self.pipeline, self.until = pipeline, until
        self.domain_eval = until == "decontam" and "evaluation" in pipeline.config
        self.nodes, self.source_chains = [], []
        self.prepared = []
        self.independent = None
        if (
            until in {"dedup", "decontam"}
            and pipeline.config["resolved_domain_plan"].get("decision_order") == "independent"
        ):
            from curator_pretrain.orchestration.independent_graph import IndependentAttributes

            self.independent = IndependentAttributes(self)
        sources, raw, self.candidate_bytes = pipeline._source_inputs()
        fixed = {pipeline.store.verify(ref)["metadata"]["source_id"]: ref for ref in raw}
        for source in sources:
            name = "source_" + digest(source["source_id"])[:24]
            ingest = name + ".ingest"
            self.nodes.append(
                Node(ingest, (), partial(self._ingest, source=source, fixed=fixed.get(source["source_id"])))
            )
            chain = [ingest]
            if until != "ingest":
                normalize = name + ".normalize"
                if self.independent is None:
                    self.nodes.append(
                        Node(normalize, (ingest,), partial(self._normalize, source=source, parent=ingest))
                    )
                else:
                    from curator_pretrain.stages.s01_normalize.exact_keys import prepare_keys

                    prepared, keys = name + ".prepare", name + ".keys"
                    self.nodes.append(
                        Node(
                            prepared,
                            (ingest,),
                            partial(self._normalize, source=source, parent=ingest, phase="prepare"),
                        )
                    )
                    self.nodes.append(Node(keys, (prepared,), lambda ds, k=prepared: prepare_keys(pipeline, ds[k])))
                    self.nodes.append(
                        Node(normalize, (keys,), partial(self._normalize, source=source, parent=keys, phase="publish"))
                    )
                    self.prepared.append(keys)
                    self.independent.bind_source(
                        normalize, source.get("annotation_routes") or [source["processing_domain"]]
                    )
                chain.append(normalize)
            self.source_chains.append(chain)
        for index, ref in enumerate(pipeline.l1_refs):
            name = f"fixed_l1_{index}.normalize"
            self.nodes.append(Node(name, (), partial(self._fixed, ref=ref)))
            self.source_chains.append([name])
            if self.independent is not None:
                from curator_pretrain.stages.s01_normalize.exact_keys import prepare_keys

                keys = f"fixed_l1_{index}.keys"
                self.nodes.append(Node(keys, (name,), lambda ds, k=name: prepare_keys(pipeline, ds[k])))
                self.prepared.append(keys)
                meta = pipeline.store.verify(ref)["metadata"]
                # An older frozen input can contain certified per-record domains beyond its source default.
                routes = meta.get("view_domains") if meta.get("view_mode") == "routes" else None
                self.independent.bind_source(name, routes or self.independent.domains)
        self.targets = [chain[-1] for chain in self.source_chains]
        if until not in {"ingest", "normalize"}:
            self._global_nodes()

    @staticmethod
    def _fixed(_inputs: dict, *, ref: ArtifactRef) -> ArtifactRef:
        return ref

    def _ingest(self, _inputs: dict, *, source: dict, fixed: ArtifactRef | None) -> ArtifactRef:
        if (
            fixed is not None
            and source.get("revision") is not None
            and source["revision"] != self.pipeline.store.verify(fixed)["metadata"].get("revision")
        ):
            msg = "Configured source revision disagrees with the selected frozen L0"
            raise ContractError(msg)
        if fixed is not None:
            metadata = self.pipeline.store.verify(fixed)["metadata"]
            if not metadata.get("upstream_binding") or metadata["upstream_binding"] != source.get(
                "resolved_l0_labels"
            ):
                message = "needs_review: fixed L0 does not carry this source's certified upstream binding"
                raise ContractError(message)
            return fixed
        inventory = source_inventory(source)
        if self.pipeline.source_update_snapshot is not None:
            frozen = self.pipeline.store.run_info(self.pipeline.run_id)["execution"]["contribution"].get(
                "source_update_snapshot"
            )
            if self.pipeline.source_update_snapshot != frozen:
                msg = "Source update plan changed after run creation"
                raise ContractError(msg)
            observed = next(
                (
                    item
                    for item in self.pipeline.source_update_snapshot["sources"]
                    if item["source_id"] == source["source_id"]
                ),
                None,
            )
            keys = ("file_order", "name", "bytes", "sha256")
            if observed is None or [{key: item[key] for key in keys} for item in observed["files"]] != [
                {key: item[key] for key in keys} for item in inventory
            ]:
                msg = "Raw sources changed after update planning; no old snapshot or record IDs may be reused"
                raise ContractError(msg)
        return self._domain_step(source, "ingest", source=source, inventory=inventory)

    def _normalize(self, inputs: dict, *, source: dict, parent: str, phase: str = "all") -> ArtifactRef:
        ref = inputs[parent]
        from curator_pretrain.registry.l0_annotations import is_non_document

        for item in self.pipeline.store.verify(ref)["metadata"].get("files", []) if phase != "publish" else ():
            if not is_non_document(source, item.get("relative_name") or item["name"], item["sha256"]):
                require_normalization_reader(item["name"])
        return self._domain_step(
            source, "normalize", source=source, parent=ref, **({"phase": phase} if phase != "all" else {})
        )

    def _domain_step(self, selected_source: dict, step: str, **kwargs: object) -> ArtifactRef:
        source_id = selected_source["source_id"]
        domain = self.pipeline.config["resolved_domain_plan"]["source_routes"].get(source_id)
        if domain is None:
            msg = f"Fixed input source {source_id} needs an explicit Domain route"
            raise ContractError(msg)
        source = next((s for s in self.pipeline.config["sources"] if s["source_id"] == source_id), None)
        scoped = scoped_pipeline(self.pipeline, domain, source=source)
        return execute_step(scoped, self.pipeline.config["resolved_domain_plan"]["recipes"][domain], step, **kwargs)

    def _reference(self, _inputs: dict) -> tuple[ArtifactRef, ...]:
        from curator_pretrain.orchestration.inputs import resolve_l1_inputs
        from curator_pretrain.registry.comparison_pool import members

        try:
            _, ids = members(self.pipeline.config["dedup"])
        except ContractError as exc:
            msg = "missing_input"
            raise DependencyBlockedError(msg, str(exc)) from exc
        return tuple(
            resolve_l1_inputs(
                self.pipeline.store,
                [identity],
                maximum_records=self.pipeline.max_records,
                maximum_input_bytes=self.pipeline.max_input_bytes,
                allowed_levels=frozenset({"L1", "L2"}),
            )[0]
            for identity in ids
        )

    def _eval(self, _inputs: dict) -> dict:
        try:
            return require_eval(
                self.pipeline.config.get("eval_manifest"), catalog_path=self.pipeline.config.get("eval_catalog")
            )
        except EvalPendingError as exc:
            reason = "eval_unsealed"
            raise DependencyBlockedError(reason, str(exc)) from exc

    def _global_nodes(self) -> None:
        parents = tuple(self.targets)
        if self.until in {"dedup", "decontam"}:
            self.nodes.append(Node("reference_pool", (), self._reference))
            parents += ("reference_pool",)
        self.nodes.append(Node("merge", parents, self._merge))
        self.targets = ["merge"]
        if self.independent is not None:
            self.independent.declare(self.prepared)
            return
        if self.until in {"dedup", "decontam"}:
            self.nodes.append(Node("global_exact", ("merge",), self._global_exact))
        if self.until == "decontam" and not self.domain_eval:
            self.nodes.append(Node("eval", (), self._eval))
        if self.until in {"dedup", "decontam"}:
            plan = self.pipeline.config["resolved_domain_plan"]
            groups = (
                [tuple(sorted(plan["recipes"]))]
                if plan["fuzzy_scope"] == "pool"
                else [(d,) for d in sorted(plan["recipes"])]
            )
            self.targets = []
            for domains in groups:
                suffix = "+".join(domains)
                view = "comparison_input." + suffix
                self.nodes.append(
                    Node(view, ("global_exact",), partial(self._view, parent="global_exact", domains=domains))
                )
                dedup = "dedup." + suffix
                self.nodes.append(Node(dedup, (view, "merge"), partial(self._dedup, parent=view, domain=domains[0])))
                if self.domain_eval:
                    self.targets.append(dedup)
                    continue
                output = dedup
                if self.until == "decontam":
                    output = "decontam." + suffix
                    self.nodes.append(
                        Node(
                            output,
                            (dedup, "merge", "reference_pool", "eval"),
                            partial(self._decontam, parent=dedup, domain=domains[0]),
                        )
                    )
                for domain in domains:
                    final = self.until + "_domain." + domain
                    self.nodes.append(Node(final, (output,), partial(self._view, parent=output, domains=(domain,))))
                    self.targets.append(final)

    def _merge(self, inputs: dict) -> ArtifactRef:
        from curator_pretrain.registry.comparison_pool import coalesce, describe

        requested = inputs.get("reference_pool", ())
        historical = coalesce(self.pipeline, requested)
        candidates = tuple(value for name, value in inputs.items() if name != "reference_pool")
        reference_bytes = (
            sum(
                path.stat().st_size
                for reference in historical
                for path in (self.pipeline.store.root / reference.relative_path / "data").glob("*.parquet")
            )
            if historical
            else 0
        )
        if self.candidate_bytes + reference_bytes > self.pipeline.max_input_bytes:
            msg = "Candidate and reference inputs exceed the current coordinator byte bound"
            raise ContractError(msg)
        from curator_pretrain.orchestration.domain_views import annotate_routes

        comparison = (
            describe(self.pipeline.store, candidates, historical, self.pipeline.config, requested=requested)
            if "reference_pool" in inputs
            else None
        )
        return annotate_routes(self.pipeline, self.pipeline._merge((*candidates, *historical), comparison=comparison))

    def _global_exact(self, inputs: dict) -> ArtifactRef:
        marked = self.pipeline._exact(inputs["merge"], "nemo_global_exact")
        return self.pipeline._select(
            "nemo_global_exact_select",
            marked,
            {"scope": "all_domains_candidates_and_reference"},
            {"global_exact_evidence_artifact_id": marked.artifact_id},
            reason_field="trace_selection_reason",
        )

    def _view(self, inputs: dict, *, parent: str, domains: tuple[str, ...]) -> ArtifactRef:
        from curator_pretrain.orchestration.domain_views import domain_view

        return domain_view(self.pipeline, inputs[parent], domains)

    def _dedup(self, inputs: dict, *, parent: str, domain: str) -> ArtifactRef:
        scoped = scoped_pipeline(self.pipeline, domain)
        with self.pipeline.native_session.distributed():
            return execute_step(
                scoped,
                self.pipeline.config["resolved_domain_plan"]["recipes"][domain],
                "dedup",
                parent=inputs[parent],
                reference=self.pipeline.store.resolve(
                    self.pipeline.store.verify(inputs["merge"])["inputs"][0]["artifact_id"]
                ),
            )

    def _decontam(self, inputs: dict, *, parent: str, domain: str) -> ArtifactRef:
        scoped = scoped_pipeline(self.pipeline, domain)
        with self.pipeline.native_session.distributed():
            return execute_step(
                scoped,
                self.pipeline.config["resolved_domain_plan"]["recipes"][domain],
                "decontam",
                parent=inputs[parent],
                sample=inputs["merge"],
                reference=self.pipeline.store.resolve(
                    self.pipeline.store.verify(inputs["merge"])["inputs"][0]["artifact_id"]
                ),
            )

    def execute(self) -> dict:
        graph = DependencyGraph(self.pipeline, self.nodes).execute()
        values, outcomes = graph["values"], graph["outcomes"]
        fulfilled = all(name in values for name in self.targets)
        refs = [values[name] for name in self.targets] if fulfilled else []
        domain_results, group_statistics = {}, {}
        diagnostic = self.domain_eval and self.pipeline.config["evaluation"]["mode"] == "diagnostic"
        if self.independent is not None and self.until == "decontam":
            refs, domain_results, group_statistics, fulfilled = self.independent.finish(values, outcomes)
        elif self.domain_eval and "merge" in values:
            from curator_pretrain.orchestration.protection_groups import run_groups

            scoped, domain_results, group_statistics = run_groups(self.pipeline, values, self.targets)
            outcomes.update(scoped["outcomes"])
            values.update(scoped["values"])
            fulfilled = fulfilled and all(r["status"] != "waiting" for r in domain_results.values())
            refs = [ref for name, ref in scoped["values"].items() if name.startswith("published.")]
        if not fulfilled:
            for chain in self.source_chains:
                if completed := [values[name] for name in chain if name in values]:
                    refs.append(completed[-1])
        status = (
            {
                "ingest": "stopped_after_ingest",
                "normalize": "stopped_after_normalize",
                "clean": "stopped_after_clean",
                "dedup": "dedup_attributes_completed"
                if self.independent is not None
                else "dedup_completed_eval_pending",
                "decontam": "l2_completed_quality_and_clustering_pending",
            }[self.until]
            if fulfilled
            else "failed_target_unmet"
            if any(value["state"] == "failed" for value in outcomes.values())
            else "blocked_target_unmet"
        )
        return {
            **self.pipeline._finish(refs, "diagnostic_completed" if diagnostic and fulfilled else status),
            "domain_results": domain_results,
            "protection_groups": group_statistics,
            "requested_target": self.until,
            "target_satisfied": fulfilled,
            **execution_scope(self.pipeline.config),
            "formal_l2_satisfied": self.until == "decontam" and fulfilled and not diagnostic,
            "nodes": outcomes,
            "eligible_for_training": False,
            "completed_artifacts": {
                name: value.to_dict() for name, value in values.items() if isinstance(value, ArtifactRef)
            },
        }
