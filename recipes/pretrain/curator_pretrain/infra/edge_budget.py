# SPDX-License-Identifier: Apache-2.0
"""Limit native edge actors while Product streaming workers own Ray CPUs."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from nemo_curator.stages.deduplication.fuzzy.buckets_to_edges import BucketsToEdgesStage

    from curator_pretrain.streaming.ledger import Ledger


def budget_edges(log: Ledger, stage: BucketsToEdgesStage, partitions: int, *, resident: bool) -> BucketsToEdgesStage:
    """Preserve the native scheduler outside a fresh single-GPU diagnostic."""
    if resident or not partitions or os.environ.get("CURATOR_P0_CPU_BUDGET") != "1":
        return stage
    config = log.run.config
    if (
        config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or log.run.resuming
        or log.settings["gpu_workers"] != 1
        or getattr(log.run.native_session, "_devices", None) != 1
    ):
        return stage

    import ray

    # The live Ray snapshot already excludes CPUs held by the streaming actor.
    # Reserve its slot against the run limit only, including between GPU leases.
    total = int(ray.cluster_resources()["CPU"])
    budget = min(total, log.settings["ray_cpus"])
    per_actor = stage.resources.cpus
    capacity = int((budget - log.settings["gpu_workers"]) // per_actor)
    if capacity < 1:
        log.event("p0_edge_fallback", reason="insufficient_capacity", cpu_total=total, cpu_budget=budget)
        return stage
    free = max(0.0, ray.available_resources().get("CPU", 0.0))
    # Zero workers means automatic sizing in NeMo. Wait for one slot instead
    # of requesting the full pool again on a transiently exhausted node.
    limit = min(partitions, capacity, max(1, int(free // per_actor)))
    limited = stage.with_(num_workers=limit)
    log.event(
        "p0_edge_budget", cpu_total=total, cpu_budget=budget, cpu_free=free, cpu_workers=limit, partitions=partitions
    )
    return limited
