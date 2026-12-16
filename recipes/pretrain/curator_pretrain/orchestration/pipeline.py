# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

import sys
from contextlib import closing, nullcontext
from copy import deepcopy
from pathlib import Path
from typing import Any

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ArtifactRef, ContractError, completed_l2, restart_at_l1
from curator_pretrain.infra.pipeline_io import NativePipelineIO
from curator_pretrain.orchestration.inputs import check_source_l1s, resolve_l0_inputs, resolve_l1_inputs
from curator_pretrain.orchestration.tracked_run import TrackedRun
from curator_pretrain.registry.extensions import ACTIVE_SLOTS, resolve_extensions
from curator_pretrain.shared.paths import RECIPE_DIR, REPOSITORY
from curator_pretrain.stages.common.operations import DocumentOperations
from curator_pretrain.stages.s01_normalize.operations import NormalizeOperations
from curator_pretrain.stages.s02_curation.operations import CurationOperations


class MainPipeline(NativePipelineIO, NormalizeOperations, CurationOperations, DocumentOperations, TrackedRun):
    def __init__(
        self,
        config: dict[str, Any],
        *,
        resume_run_id: str | None = None,
        input_artifacts: list[str] | None = None,
        raw_artifacts: list[str] | None = None,
        source_update_snapshot: dict[str, Any] | None = None,
    ):
        if input_artifacts and raw_artifacts:
            msg = "Select fixed L0 or fixed L1 inputs, not both"
            raise ContractError(msg)
        if sys.platform != "linux":
            msg = (
                "The main pipeline requires the Linux NeMo environment. CPU comparisons use run-reference explicitly."
            )
            raise ContractError(msg)
        try:
            import nemo_curator

            from curator_pretrain.stages.common import native_stages as curator_stages  # noqa: F401
        except ImportError as exc:
            msg = (
                f"NeMo CPU imports failed ({getattr(exc, 'name', None) or type(exc).__name__}); "
                "repair this fork's declared dependencies in the existing Linux environment before running. "
                "Use preflight to inspect versions; do not replace missing regex with the standard-library re module."
            )
            raise ContractError(msg) from exc
        if Path(nemo_curator.__file__).resolve().parent != REPOSITORY / "nemo_curator":
            msg = "NeMo Curator and this editable recipe must use the same fork checkout"
            raise ContractError(msg)
        self.backend = config.get("execution", {}).get("backend", "xenna")
        from curator_pretrain.infra.runtime import NativeSession, ray_state_controls

        self.native_session = NativeSession()
        self.ray_state_controls = ray_state_controls(config.get("execution", {}))
        self.source_update_snapshot = deepcopy(source_update_snapshot)
        if Path(config["tracking_root"]).resolve().is_relative_to(REPOSITORY):
            msg = "Contributor outputs must stay outside the source repository"
            raise ContractError(msg)
        self.components = resolve_extensions(config, RECIPE_DIR)
        store = ArtifactStore(config["tracking_root"])
        if not input_artifacts:
            from curator_pretrain.registry.l0_annotations import select_upstream

            raw_artifacts = select_upstream(config["sources"], raw_artifacts or [])
        self.l0_refs = resolve_l0_inputs(
            store, raw_artifacts or [], {source["source_id"]: source for source in config["sources"]}
        )
        self.l1_refs = (
            resolve_l1_inputs(
                ArtifactStore(config["tracking_root"]),
                input_artifacts,
                maximum_records=config.get("limits", {}).get("max_records", 5000),
                maximum_input_bytes=config.get("limits", {}).get("max_input_bytes", 67_108_864),
            )
            if input_artifacts
            else ()
        )
        from curator_pretrain.orchestration.domain_dispatch import comparison_plan

        config = deepcopy(config)
        # Fixed inputs retain their original labels. Route additions belong to
        # this run's derived assignment, never to a rewrite of the sealed L0/L1.
        assigned = config.setdefault("domain_routing", {}).setdefault("reference_sources", {})
        for ref in self.l1_refs:
            metadata = store.verify(ref)["metadata"]
            source = metadata.get("source_id")
            if source and source not in assigned and metadata.get("processing_domain"):
                assigned[source] = metadata["processing_domain"]
        config["resolved_domain_plan"] = comparison_plan(config)
        check_source_l1s(store, self.l1_refs, config)
        context = {
            "ray_state_controls": self.ray_state_controls,
            "source_update_snapshot": source_update_snapshot,
            "input_artifacts": [ref.to_dict() for ref in self.l1_refs],
            "raw_artifacts": [ref.to_dict() for ref in self.l0_refs],
            "components": {
                slot: [binding.describe() for binding in self.components[slot]] for slot in sorted(self.components)
            },
        }
        super().__init__(
            config, execution_mode=f"nemo_{self.backend}", resume_run_id=resume_run_id, execution_context=context
        )

    def run(self, until: str | None = None) -> dict[str, Any]:
        from .plans import target
        until=target(self.config,until)
        import time
        from curator_pretrain.orchestration.preflight import preflight

        self.stream_start = (time.monotonic(), time.process_time())
        if until == "clean":
            import warnings

            warnings.warn(
                "--until clean is deprecated and returns the merged view. Use --until normalize for source L1s.",
                FutureWarning,
                stacklevel=2,
            )
        # Only the legacy pipeline defers Pool and Eval checks until after normalization.
        deferred = not self.config.get("pipeline_mode") and until in {"dedup", "decontam"}
        report = preflight(
            self.config,
            until="normalize" if deferred else until,
            input_artifacts=[ref.artifact_id for ref in self.l1_refs],
            raw_artifacts=[ref.artifact_id for ref in self.l0_refs],
        )
        if deferred:
            from curator_pretrain.orchestration.preflight import _runtime

            report["errors"].extend(
                _runtime(
                    True,
                    True,
                    [],
                    self.backend,
                    until == "decontam"
                    and any(
                        p["decontamination"].get("backend", "cpu") == "cpu"
                        for p in self.config["resolved_domain_plan"]["policies"].values()
                    ),
                )
            )
        if "streaming" in self.config:
            from importlib.util import find_spec

            if find_spec("duckdb") is None or find_spec("threadpoolctl") is None:
                report["errors"].append("Install curator-pretrain[streaming] for logical L1")
            if self.config.get("pipeline_mode")!="test" and any(p["decontamination"].get("backend") != "cuda"
                   for p in self.config["resolved_domain_plan"]["policies"].values()):
                report["errors"].append("Logical L1 requires CUDA decontamination for every active domain")
            self.store.event(self.run_id, "execution_settings", scheduler="streaming",
                             implementation=self.config.get("pipeline_mode","streaming.graph.Engine"), settings=self.config["streaming"],
                             execution=self.config["execution"])
        self.store.event(self.run_id, "preflight_checked", report=report)
        if report["errors"]:
            msg = "Preflight blocked before execution: " + "; ".join(report["errors"])
            raise ContractError(msg)
        return super().run(until)

    def _reference_input(self, until: str) -> ArtifactRef | None:
        if until not in {"dedup", "decontam"}:
            return None
        identity = self.config.get("dedup", {}).get("reference_pool_artifact_id")
        if not identity:
            msg = "Dedup requires an explicit sealed original reference Pool; it cannot silently compare only the new source"
            raise ContractError(msg)
        return resolve_l1_inputs(
            self.store,
            [identity],
            maximum_records=self.max_records,
            maximum_input_bytes=self.max_input_bytes,
            allowed_levels=frozenset({"L1", "L2"}),
        )[0]

    def _source_inputs(
        self, reference: ArtifactRef | None = None
    ) -> tuple[list[dict[str, Any]], list[ArtifactRef], int]:
        sources = [] if self.l1_refs else self.config["sources"]
        if self.l0_refs:
            by_id = {source["source_id"]: source for source in sources}
            sources = [by_id[self.store.verify(ref)["metadata"]["source_id"]] for ref in self.l0_refs]
            input_bytes = sum(
                item["bytes"] for ref in self.l0_refs for item in self.store.verify(ref)["metadata"]["files"]
            )
        else:
            input_bytes = sum(Path(name).stat().st_size for source in sources for name in source["files"])
        for ref in (*self.l1_refs, *((reference,) if reference else ())):
            input_bytes += sum(
                path.stat().st_size for path in (self.store.root / ref.relative_path / "data").glob("*.parquet")
            )
        if input_bytes > self.max_input_bytes:
            msg = "Candidate and reference inputs exceed the current coordinator byte bound"
            raise ContractError(msg)
        return sources, list(self.l0_refs), input_bytes

    def _run(self, until: str) -> dict[str, Any]:
        from nemo_curator.core.client import RayClient

        from curator_pretrain.orchestration.pipeline_graph import MainGraph

        if until not in {"ingest", "normalize", "clean", "dedup", "decontam"}:
            msg = "The NeMo composition supports ingest/normalize/clean/dedup/decontam"
            raise ContractError(msg)
        reached_slots = (
            {"dedup", "decontamination"} if until == "decontam" else {"dedup"} if until == "dedup" else set()
        )
        if any(self.components[slot] for slot in reached_slots):
            msg = "Use Domain recipe step bindings for whole Dedup/Decontam workflows; Stage-only global replacements are unsupported"
            raise ContractError(msg)
        if self.l1_refs and until == "ingest":
            msg = "Fixed L1 inputs are already normalized; use normalize or clean, not the L0 ingest boundary"
            raise ContractError(msg)
        if "streaming" in self.config and (until != ("dedup" if self.config.get("pipeline_mode")=="test" else "decontam") or self.l1_refs):
            raise ContractError("Logical L1 accepts only L0 through decontam. Use the physical compatibility config for old exports.")
        if until == "ingest":
            return MainGraph(self, until).execute()
        from curator_pretrain.infra.runtime import prepare_ray_state

        prepare_ray_state(self.ray_state_controls)
        # Ray 2.55 disables StateHead with the dashboard; Xenna needs its API.
        import ray

        # An embedding application can have called ray.init() without
        # exporting RAY_ADDRESS. Never start a second head in that case.
        cluster = nullcontext() if ray.is_initialized() else RayClient(include_dashboard=self.backend == "xenna")
        with cluster, closing(self.native_session):
            self.native_session.start(lambda tag, **info: self.store.event(self.run_id, tag, **info))
            if self.backend == "xenna":
                from ray.util.state import list_actors
                from ray.util.state.exception import RayStateApiException

                from curator_pretrain.infra.execution_journal import ExecutionBlockedError
                from curator_pretrain.infra.runtime import XENNA_STATE_API_ROWS

                try:
                    list_actors(
                        filters=[("name", "=", "curator_preflight_" + self.run_id)],
                        limit=XENNA_STATE_API_ROWS,
                        timeout=10,
                    )
                except RayStateApiException as exc:
                    msg = "resource_unavailable: Xenna needs a live dashboard State API with limit >=40000; configure the existing Ray cluster before execution"
                    raise ExecutionBlockedError(msg) from exc
            if "streaming" in self.config:
                if self.config.get("pipeline_mode"):
                    from .plans import execute
                else:
                    from curator_pretrain.streaming.graph import execute

                result = execute(self)
            else:
                result = MainGraph(self, until).execute()
        return {
            **result,
            "eligible_for_training": False,
            "next_stage": None if result.get("diagnostic_only") else {
                "normalize": "dedup",
                "clean": "dedup",
                "dedup": "decontam",
                "decontam": "quality_scoring_and_domains",
            }[until],
            "pending_extensions": {
                slot: [f"{binding.spec.name}@{binding.spec.version}" for binding in bindings]
                for slot, bindings in self.components.items()
                if slot not in ACTIVE_SLOTS and bindings
            },
        }


__all__ = ["completed_l2", "restart_at_l1"]
