# SPDX-License-Identifier: Apache-2.0
"""Compose the shared normalize operation; algorithms remain in stages/."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.pipeline import MainPipeline


def execute(pipeline: MainPipeline, *, source: dict, parent: ArtifactRef, phase: str = "all") -> ArtifactRef:
    if phase == "publish":
        return pipeline._finish_normalization(source, parent)
    if phase not in {"all", "prepare"}:
        raise ValueError("Unknown source normalization phase")
    return pipeline._normalize(source, parent, prepare_only=phase == "prepare")
