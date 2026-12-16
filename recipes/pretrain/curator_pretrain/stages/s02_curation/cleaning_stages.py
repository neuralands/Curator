# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

from dataclasses import dataclass

from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.labels import KEEP_FIELD
from curator_pretrain.shared.arrow import _physical_table
from curator_pretrain.stages.s01_normalize.cleaning import MarinWhitespaceModifier

__all__ = ["ClearRuleSignals", "MarinWhitespaceModifier"]


@dataclass
class ClearRuleSignals(ProcessingStage[DocumentBatch, DocumentBatch]):
    """A new cleaning application must not inherit previous rule decisions."""

    name: str = "clear_previous_rule_signals"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["text"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        table = _physical_table(batch)
        stale = [
            name
            for name in table.column_names
            if name.startswith("trace_rule_") or name in {KEEP_FIELD, "trace_selection_reason"}
        ]
        return DocumentBatch(
            dataset_name=batch.dataset_name,
            data=table.drop_columns(stale),
            _metadata=batch._metadata,
            _stage_perf=batch._stage_perf,
        )
