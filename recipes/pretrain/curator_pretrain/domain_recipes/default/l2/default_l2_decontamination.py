# SPDX-License-Identifier: Apache-2.0
"""Compose the shared decontam operation; algorithms remain in stages/."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.pipeline import MainPipeline


def execute(
    pipeline: MainPipeline,
    *,
    parent: ArtifactRef,
    sample: ArtifactRef,
    reference: ArtifactRef,
    attributes_only: bool = False,
) -> ArtifactRef:
    return pipeline._decontam(parent, sample, reference, attributes_only=attributes_only)
