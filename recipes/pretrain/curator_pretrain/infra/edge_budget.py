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
        or log.run.native_session._devices != 1
    ):
        return stage

    import ray

    # A stream worker retains a CPU while it waits for its next GPU request.
    total = int(ray.cluster_resources()["CPU"])
    available = total - log.settings["gpu_workers"]
    if available < 1:
        return stage
    limit = min(partitions, int(available // stage.resources.cpus))
    if limit < 1:
        return stage
    limited = stage.with_(num_workers=limit)
    log.event("p0_edge_budget", cpu_total=total, cpu_workers=limit, partitions=partitions)
    return limited
