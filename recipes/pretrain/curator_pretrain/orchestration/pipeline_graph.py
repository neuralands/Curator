# SPDX-License-Identifier: Apache-2.0
"""Declare the existing L0-L2 NeMo operations as explicit dependency nodes."""

from __future__ import annotations

from functools import partial
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, ContractError, EvalPendingError, digest, require_eval
from curator_pretrain.orchestration.dag import DependencyBlockedError, DependencyGraph, Node
from curator_pretrain.stages.s01_normalize.raw_formats import require_normalization_reader
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

if TYPE_CHECKING:
    from curator_pretrain.orchestration.pipeline import MainPipeline


class MainGraph:
    def __init__(self, pipeline: MainPipeline, until: str):
        self.pipeline, self.until = pipeline, until
        self.nodes, self.source_chains = [], []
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
                self.nodes.append(Node(normalize, (ingest,), partial(self._normalize, source=source, parent=ingest)))
                chain.append(normalize)
            if until not in {"ingest", "normalize"}:
                clean = name + ".clean"
                self.nodes.append(Node(clean, (chain[-1],), partial(self._clean, source=source, parent=chain[-1])))
                chain.append(clean)
            self.source_chains.append(chain)
        for index, ref in enumerate(pipeline.l1_refs):
            name = f"fixed_l1_{index}.normalize"
            self.nodes.append(Node(name, (), partial(self._fixed, ref=ref)))
            chain = [name]
            if until != "normalize":
                source_id = pipeline.store.verify(ref)["metadata"].get("source_id", f"fixed_l1_{index}")
                clean = f"fixed_l1_{index}.clean"
                self.nodes.append(
                    Node(clean, (name,), partial(self._clean, source={"source_id": source_id}, parent=name))
                )
                chain.append(clean)
            self.source_chains.append(chain)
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
        return self.pipeline._ingest(source, inventory)

    def _normalize(self, inputs: dict, *, source: dict, parent: str) -> ArtifactRef:
        ref = inputs[parent]
        for item in self.pipeline.store.verify(ref)["metadata"]["files"]:
            require_normalization_reader(item["name"])
        return self.pipeline._normalize(source, ref)

    def _clean(self, inputs: dict, *, source: dict, parent: str) -> ArtifactRef:
        return self.pipeline._clean(source, inputs[parent])

    def _reference(self, _inputs: dict) -> ArtifactRef:
        if not self.pipeline.config.get("dedup", {}).get("reference_pool_artifact_id"):
            msg = "Dedup requires an explicit sealed original/reference Pool"
            reason = "missing_input"
            raise DependencyBlockedError(reason, msg)
        return self.pipeline._reference_input("dedup")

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
        if self.until in {"dedup", "decontam"} or (
            self.until == "exact" and self.pipeline.config.get("dedup", {}).get("reference_pool_artifact_id")
        ):
            self.nodes.append(Node("reference_pool", (), self._reference))
            parents += ("reference_pool",)
        self.nodes.append(Node("merge", parents, self._merge))
        self.targets = ["merge"]
        if self.until == "exact":
            self.nodes.append(Node("exact", ("merge",), self._exact))
            self.targets = ["exact"]
        if self.until in {"dedup", "decontam"}:
            self.nodes.append(Node("dedup", ("merge", "reference_pool"), self._dedup))
            self.targets = ["dedup"]
        if self.until == "decontam":
            self.nodes.append(Node("eval", (), self._eval))
            self.nodes.append(Node("decontam", ("dedup", "merge", "reference_pool", "eval"), self._decontam))
            self.targets = ["decontam"]

    def _merge(self, inputs: dict) -> ArtifactRef:
        reference = inputs.get("reference_pool")
        reference_bytes = (
            sum(
                path.stat().st_size
                for path in (self.pipeline.store.root / reference.relative_path / "data").glob("*.parquet")
            )
            if reference
            else 0
        )
        if self.candidate_bytes + reference_bytes > self.pipeline.max_input_bytes:
            msg = "Candidate and reference inputs exceed the current coordinator byte bound"
            raise ContractError(msg)
        return self.pipeline._merge(tuple(inputs.values()))

    def _dedup(self, inputs: dict) -> ArtifactRef:
        return self.pipeline._dedup(inputs["merge"], inputs["reference_pool"])

    def _exact(self, inputs: dict) -> ArtifactRef:
        marked = self.pipeline._exact(inputs["merge"], "nemo_global_exact", normalized_order=True)
        return self.pipeline._select(
            "nemo_global_exact_select",
            marked,
            {"dedup_mode": "exact"},
            {
                "exact_deduplication_status": "completed",
                "deduplication_status": "exact_only",
                "decontamination_status": "eval_pending",
                "exact_evidence_artifact_id": marked.artifact_id,
            },
            reason_field="trace_selection_reason",
        )

    def _decontam(self, inputs: dict) -> ArtifactRef:
        return self.pipeline._decontam(inputs["dedup"], inputs["merge"], inputs["reference_pool"])

    def execute(self) -> dict:
        graph = DependencyGraph(self.pipeline, self.nodes).execute()
        values, outcomes = graph["values"], graph["outcomes"]
        fulfilled = all(name in values for name in self.targets)
        refs = [values[name] for name in self.targets] if fulfilled else []
        if not fulfilled:
            for chain in self.source_chains:
                if completed := [values[name] for name in chain if name in values]:
                    refs.append(completed[-1])
        status = (
            {
                "ingest": "stopped_after_ingest",
                "normalize": "stopped_after_normalize",
                "clean": "stopped_after_clean",
                "exact": "stopped_after_exact",
                "dedup": "dedup_completed_eval_pending",
                "decontam": "l2_completed_quality_and_clustering_pending",
            }[self.until]
            if fulfilled
            else "failed_target_unmet"
            if any(value["state"] == "failed" for value in outcomes.values())
            else "blocked_target_unmet"
        )
        return {
            **self.pipeline._finish(refs, status),
            "requested_target": self.until,
            "target_satisfied": fulfilled,
            "nodes": outcomes,
            "eligible_for_training": False,
            "completed_artifacts": {
                name: value.to_dict() for name, value in values.items() if isinstance(value, ArtifactRef)
            },
        }
