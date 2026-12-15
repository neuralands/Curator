# SPDX-License-Identifier: Apache-2.0
"""Optional document-removal substring adapters cannot restore or rewrite rows."""

from __future__ import annotations

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.contracts import ContractError


class SubstringBoundary(ProcessingStage[DocumentBatch, DocumentBatch]):
    def __init__(self, *, finalize: bool = False, independent: bool = False) -> None:
        self.finalize = finalize
        self.independent = independent
        self.name = "substring_finalize" if finalize else "substring_prepare"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        table = batch.to_pyarrow()
        saved = {
            "trace_clean_keep": "trace_substring_prior_keep",
            "trace_selection_reason": "trace_substring_prior_reason",
            "trace_content_hash": "trace_substring_original_hash",
            "id": "trace_substring_original_id",
        }
        if not self.finalize:
            for name, target in saved.items():
                table = table.append_column(target, table[name])
            table = table.drop_columns(["trace_clean_keep", "trace_selection_reason"])
        else:
            required = {"trace_clean_keep", "trace_selection_reason", *saved.values()}
            if not required <= set(table.column_names):
                msg = "Substring component must mark every row with keep and reason"
                raise ContractError(msg)
            rows = table.select([*required, "trace_content_hash", "id"]).to_pylist()
            for row in rows:
                if (
                    type(row["trace_clean_keep"]) is not bool
                    or not isinstance(row["trace_selection_reason"], str)
                    or not row["trace_selection_reason"]
                    or row["id"] != row["trace_substring_original_id"]
                    or row["trace_content_hash"] != row["trace_substring_original_hash"]
                ):
                    msg = "Substring removal must preserve text identity and emit definite decisions"
                    raise ContractError(msg)
            keep = [row["trace_clean_keep"] and row["trace_substring_prior_keep"] for row in rows]
            reasons = [
                row["trace_selection_reason"]
                if row["trace_substring_prior_keep"]
                else row["trace_substring_prior_reason"]
                for row in rows
            ]
            for name, values in (
                ("trace_clean_keep", pa.array(keep, type=pa.bool_())),
                ("trace_selection_reason", pa.array(reasons, type=pa.string())),
            ):
                table = table.set_column(table.schema.get_field_index(name), name, values)
            table = table.append_column(
                "trace_substring_removed",
                pa.array(
                    [
                        (self.independent or row["trace_substring_prior_keep"]) and not row["trace_clean_keep"]
                        for row in rows
                    ],
                    type=pa.bool_(),
                ),
            )
            table = table.drop_columns(list(saved.values()))
        return DocumentBatch(
            data=table, dataset_name=batch.dataset_name, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )
