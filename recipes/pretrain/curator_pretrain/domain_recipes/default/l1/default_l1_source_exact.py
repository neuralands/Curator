# SPDX-License-Identifier: Apache-2.0
"""Compose the shared source_exact operation; algorithms remain in stages/."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.pipeline import MainPipeline


def execute(
    pipeline: MainPipeline, *, source: dict, parent: ArtifactRef, profile: dict, mark_only: bool = False
) -> ArtifactRef:
    return pipeline._source_exact(source, parent, profile, mark_only=mark_only)
