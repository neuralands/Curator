# SPDX-License-Identifier: Apache-2.0
"""Compose native L1 components on projected fields of a single reader frame."""

from __future__ import annotations

from typing import TYPE_CHECKING

from nemo_curator.backends.base import BaseStageAdapter
from nemo_curator.stages.text.modifiers.doc_modifier import DocumentModifier
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.shared.arrow import _physical_table
from curator_pretrain.stages.s01_normalize.rules import DECISION_FIELD
from curator_pretrain.stages.s01_normalize.source_adapter import limit_whitespace

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage


class MarinWhitespaceModifier(DocumentModifier):
    def __init__(self, cap: int = 128):
        super().__init__()
        if type(cap) is not int or cap < 1:
            msg = "Whitespace cap must be a positive integer"
            raise ContractError(msg)
        self.cap = cap

    def modify_document(self, text: str) -> str:
        return limit_whitespace(text, self.cap)


def apply_components(rows: list[dict], stages: list[ProcessingStage], *, rules: bool = False) -> None:
    """Carry IDs through each native stage. Keep original payloads outside the writable projection."""
    if not rows or not stages:
        return
    fields = {"text", "trace_record_id"}
    outputs = set()
    for stage in stages:
        fields.update(set(stage.inputs()[1]) - outputs)
        outputs.update(stage.outputs()[1])
    if (rules and DECISION_FIELD not in outputs) or any(
        not (name.startswith("trace_rule_") if rules else name == "text") for name in outputs
    ):
        msg = "L1 modifiers write text. Rules write trace_rule_* including trace_rule_decision."
        raise ContractError(msg)
    table = table_from_rows([{name: row.get(name) for name in sorted(fields)} for row in rows])
    value = DocumentBatch(dataset_name="source_cleaning", data=table)
    expected = [row["trace_record_id"] for row in rows]
    for stage in stages:
        result = BaseStageAdapter(stage).process_batch([value])
        if len(result) != 1 or result[0].to_pandas()["trace_record_id"].tolist() != expected:
            msg = "L1 components must preserve IDs, order and cardinality. Use decisions for exclusions."
            raise ContractError(msg)
        value = result[0]
    transformed = _physical_table(value)
    for name in fields - outputs:
        if name not in transformed.column_names or not transformed[name].cast(table[name].type).equals(table[name]):
            msg = f"A source component changed protected input {name}"
            raise ContractError(msg)
    if set(transformed.column_names) != fields | outputs:
        msg = "A source component omitted or added undeclared columns"
        raise ContractError(msg)
    for row, changes in zip(rows, transformed.select(sorted(outputs)).to_pylist(), strict=True):
        if rules:
            decision = changes.get(DECISION_FIELD)
            if (
                not isinstance(decision, dict)
                or type(decision.get("keep")) is not bool
                or not decision.get("reason_code")
            ):
                msg = "Each applicable rule set must report keep and reason_code"
                raise ContractError(msg)
        elif not isinstance(changes.get("text"), str):
            msg = "A cleaner must return a string. Return an empty string for an empty-text rejection."
            raise ContractError(msg)
        row.update(changes)
