# SPDX-License-Identifier: Apache-2.0
"""Legacy stage facade; implementations are owned by their stage or Infra."""

from curator_pretrain.core.labels import KEEP_FIELD
from curator_pretrain.infra.native_io import TrackedParquetShardWriter, write_native_fragment
from curator_pretrain.shared.arrow import _physical_table
from curator_pretrain.stages.common.selection import AttributeJoinStage, CleaningDecisionTap, TrackedSelectionStage
from curator_pretrain.stages.s01_normalize.native_stages import (
    FinalizeSourceNormalization,
    MarinNormalizationOrderStage,
    SourceNormalizationReader,
)
from curator_pretrain.stages.s02_curation.cleaning_stages import ClearRuleSignals, MarinWhitespaceModifier
from curator_pretrain.stages.s02_curation.eval_stages import EvalFeatureStage

__all__ = [
    "KEEP_FIELD",
    "AttributeJoinStage",
    "CleaningDecisionTap",
    "ClearRuleSignals",
    "EvalFeatureStage",
    "FinalizeSourceNormalization",
    "MarinNormalizationOrderStage",
    "MarinWhitespaceModifier",
    "SourceNormalizationReader",
    "TrackedParquetShardWriter",
    "TrackedSelectionStage",
    "_physical_table",
    "write_native_fragment",
]
