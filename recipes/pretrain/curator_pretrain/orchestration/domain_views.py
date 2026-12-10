# SPDX-License-Identifier: Apache-2.0
"""Complete, immutable routing views, distinct from rejected training examples."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.orchestration.pipeline import MainPipeline


@dataclass
class RouteName:
    routes: dict
    __name__ = "processing_domain_route"

    def __call__(self, source: str) -> str:
        if source not in self.routes:
            msg = f"No explicit Domain assignment for frozen source: {source}"
            raise ContractError(msg)
        return self.routes[source]


@dataclass
class RouteRecipe:
    routes: dict
    recipes: dict
    __name__ = "active_domain_recipe"

    def __call__(self, source: str) -> str:
        return self.recipes[RouteName(self.routes)(source)]["sha256"]


@dataclass
class InDomains:
    domains: tuple[str, ...]
    __name__ = "complete_domain_view"

    def __call__(self, value: str) -> bool:
        return value in self.domains


def annotate_routes(pipeline: MainPipeline, parent: ArtifactRef) -> ArtifactRef:
    from nemo_curator.stages.text.modifiers.modifier import Modify

    plan = pipeline.config["resolved_domain_plan"]
    return pipeline._map(
        "nemo_domain_routes",
        parent,
        [
            Modify(
                modifier_fn=[RouteName(plan["source_routes"]), RouteRecipe(plan["source_routes"], plan["recipes"])],
                input_fields="trace_source_id",
                output_fields=["processing_domain", "trace_active_domain_recipe_sha256"],
            )
        ],
        {"domain_plan": plan},
        metadata={"domain_routes": plan["source_routes"], "domain_plan_sha256": digest(plan)},
    )


def domain_view(pipeline: MainPipeline, parent: ArtifactRef, domains: tuple[str, ...]) -> ArtifactRef:
    from nemo_curator.stages.text.filters.score_filter import Filter

    def apply(snapshot: Snapshot) -> dict:
        metadata = dict(pipeline.store.verify(parent)["metadata"])
        pipeline._run_tasks(
            snapshot,
            pipeline._artifact_tasks((parent,)),
            pipeline._frame_stages(
                snapshot,
                parent,
                [
                    Filter(filter_fn=InDomains(domains), filter_field="processing_domain"),
                    pipeline._writer(snapshot, parent.artifact_id),
                ],
            ),
        )
        return {
            **metadata,
            "processing_role": "corpus_view",
            "view_parent_artifact_id": parent.artifact_id,
            "view_domains": list(domains),
            "eligible_for_training": False,
        }

    return pipeline._execute("nemo_domain_view:" + "+".join(domains), {"domains": list(domains)}, (parent,), apply)
