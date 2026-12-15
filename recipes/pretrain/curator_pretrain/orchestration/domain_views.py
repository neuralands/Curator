# SPDX-License-Identifier: Apache-2.0
"""Complete, immutable routing views, distinct from rejected training examples."""

from __future__ import annotations

from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, digest

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.orchestration.pipeline import MainPipeline


def matches_domains(value, wanted, mode):
    actual = {value} if isinstance(value, str) else set(value)
    return actual == wanted if mode == "protection" else not actual.isdisjoint(wanted)


def annotate_routes(pipeline: MainPipeline, parent: ArtifactRef) -> ArtifactRef:
    from curator_pretrain.stages.common.route_stage import AssignRoutes

    plan = pipeline.config["resolved_domain_plan"]
    return pipeline._map(
        "nemo_domain_routes",
        parent,
        [AssignRoutes(plan["source_routes"], plan["recipes"])],
        {"domain_plan": plan},
        metadata={"domain_routes": plan["source_routes"], "domain_plan_sha256": digest(plan)},
    )


def domain_view(
    pipeline: MainPipeline, parent: ArtifactRef, domains: tuple[str, ...], *, mode: str = "routes"
) -> ArtifactRef:
    from curator_pretrain.stages.common.route_stage import FilterRoutes

    def apply(snapshot: Snapshot) -> dict:
        metadata = dict(pipeline.store.verify(parent)["metadata"])
        pipeline._run_tasks(
            snapshot,
            pipeline._artifact_tasks((parent,)),
            pipeline._frame_stages(
                snapshot,
                parent,
                [
                    FilterRoutes(domains, mode),
                    pipeline._writer(snapshot, parent.artifact_id),
                ],
            ),
        )
        return {
            **metadata,
            "processing_role": "corpus_view",
            "view_parent_artifact_id": parent.artifact_id,
            "view_domains": list(domains),
            "view_mode": mode,
            "eligible_for_training": False,
        }

    return pipeline._execute(
        "nemo_domain_view:" + mode + ":" + "+".join(domains),
        {"domains": list(domains), "mode": mode},
        (parent,),
        apply,
    )
