# SPDX-License-Identifier: Apache-2.0
"""Compose the shared dedup operation; algorithms remain in stages/."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.pipeline import MainPipeline


def execute(
    pipeline: MainPipeline, *, parent: ArtifactRef, reference: ArtifactRef, fuzzy_only: bool = False
) -> ArtifactRef:
    return pipeline._dedup(parent, reference, fuzzy_only=fuzzy_only)
