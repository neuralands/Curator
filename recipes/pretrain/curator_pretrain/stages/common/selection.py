# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef, ContractError
from curator_pretrain.core.labels import BASE_LABEL_FIELDS
from curator_pretrain.infra.fragments import FragmentContext

if TYPE_CHECKING:
    from collections.abc import Callable


from curator_pretrain.core.labels import KEEP_FIELD, decision_record
from curator_pretrain.infra.native_io import write_native_fragment
from curator_pretrain.shared.arrow import _physical_table


@dataclass
class AttributeJoinStage(ProcessingStage[DocumentBatch, DocumentBatch]):
    """Bounded keyed join for tracking adapters; never computes detection rules."""

    attributes: list[dict[str, Any]]
    name: str = "project_attribute_join"

    def __post_init__(self) -> None:
        super().__init__()
        self.mapping = {row["trace_record_id"]: row for row in self.attributes}
        if len(self.mapping) != len(self.attributes):
            msg = "Joined attribute identities must be unique"
            raise ContractError(msg)
        self.columns = list(dict.fromkeys(key for row in self.attributes for key in row if key != "trace_record_id"))
        if not self.attributes:
            self.columns = [KEEP_FIELD, "trace_selection_reason"]
        if set(self.columns) & BASE_LABEL_FIELDS:
            msg = "Attribute joins cannot replace protected document identity or level columns"
            raise ContractError(msg)
        self.column_types = {
            name: pa.array([row.get(name) for row in self.attributes]).type
            if self.attributes
            else (pa.bool_() if name == KEEP_FIELD else pa.string())
            for name in self.columns
        }

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_record_id"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], self.columns

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        table = _physical_table(batch)
        ids = table["trace_record_id"].to_pylist()
        if not self.mapping.keys() >= set(ids):
            msg = "Attributes must cover every input record ID"
            raise ContractError(msg)
        for name in self.columns:
            array = pa.array([self.mapping[identity].get(name) for identity in ids], type=self.column_types[name])
            index = table.schema.get_field_index(name)
            table = table.set_column(index, name, array) if index >= 0 else table.append_column(name, array)
        return DocumentBatch(
            data=table,
            dataset_name=batch.dataset_name,
            _metadata=batch._metadata,
            _stage_perf=batch._stage_perf,
        )


@dataclass
class TrackedSelectionStage(ProcessingStage[DocumentBatch, FileGroupTask]):
    """One source read; native Filter/Modify and Parquet writers for all outcomes."""

    context: FragmentContext
    retained_level_fn: Callable[[str], str]
    rejected_level_fn: Callable[[str], str]
    reason_field: str | None = None
    name: str = "project_tracked_selection"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], sorted(
            PROTECTED_COLUMNS | {KEEP_FIELD} | ({self.reason_field} if self.reason_field else set())
        )

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> FileGroupTask:
        from nemo_curator.stages.text.filters.score_filter import Filter
        from nemo_curator.stages.text.modifiers.modifier import Modify

        context = self.context
        if not batch.task_id or not batch._metadata.get("project_partition_id"):
            msg = "Selection requires the incoming framework task identity and the declared partition"
            raise ContractError(msg)
        decisions = FragmentContext(
            context.attempt_root,
            context.application_id,
            context.attempt_id,
            context.input_artifact_id,
            "decisions",
            context.input_manifest_sha256,
        )
        batch = CleaningDecisionTap(context=decisions, reason_field=self.reason_field).process(batch)
        receipts = {}
        for channel, level_fn in (("data", self.retained_level_fn), ("rejected", self.rejected_level_fn)):
            selected = Filter(
                filter_fn=bool, filter_field=KEEP_FIELD, invert=channel == "rejected", preserve_arrow=True
            ).process(batch)
            # Modify the level alone. Physical source columns can themselves contain Pandas index names.
            table = _physical_table(selected)
            levels = DocumentBatch(data=table.select(["level"]), dataset_name=batch.dataset_name)
            levels = Modify(modifier_fn=level_fn, input_fields="level").process(levels).to_pyarrow()["level"]
            selected.data = table.set_column(
                table.schema.get_field_index("level"), "level", levels.cast(table.schema.field("level").type)
            )
            output_context = FragmentContext(
                context.attempt_root, context.application_id, context.attempt_id, context.input_artifact_id, channel
            )
            receipts[channel] = write_native_fragment(
                output_context, batch._metadata["project_partition_id"], selected, framework_task_id=batch.task_id
            )
        return FileGroupTask(
            dataset_name=batch.dataset_name,
            data=[str(receipts["data"].parent / "data.parquet")],
            _metadata={
                **batch._metadata,
                "project_fragment_receipt": str(receipts["data"]),
                "project_rejected_receipt": str(receipts["rejected"]),
                "project_decisions_receipt": batch._metadata["project_decisions_receipt"],
            },
            _stage_perf=batch._stage_perf,
        )


@dataclass
class CleaningDecisionTap(ProcessingStage[DocumentBatch, DocumentBatch]):
    context: FragmentContext
    reason_field: str | None = None
    name: str = "project_cleaning_decision_tap"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_record_id", KEEP_FIELD, *([self.reason_field] if self.reason_field else [])]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        table = _physical_table(batch)
        fields = {*BASE_LABEL_FIELDS, KEEP_FIELD}
        if self.reason_field:
            fields.add(self.reason_field)
        projection = table.select([key for key in table.column_names if key in fields])
        parent = ArtifactRef(self.context.input_artifact_id, "", self.context.input_manifest_sha256)
        rows = [
            decision_record(
                row,
                parent,
                "keep" if row[KEEP_FIELD] else "reject",
                row[self.reason_field]
                if self.reason_field
                else ("nonempty_text" if row[KEEP_FIELD] else "empty_text"),
            )
            for row in projection.to_pylist()
        ]
        receipt = write_native_fragment(
            self.context,
            batch._metadata["project_partition_id"],
            DocumentBatch(
                dataset_name=batch.dataset_name, data=table_from_rows(rows), _metadata=dict(batch._metadata)
            ),
            framework_task_id=batch.task_id,
        )
        batch._metadata = {**batch._metadata, "project_decisions_receipt": str(receipt)}
        return batch
