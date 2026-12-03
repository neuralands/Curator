# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.text.io.reader.base import BaseFileReader, ReaderOutput
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.stages.text.modifiers.doc_modifier import DocumentModifier
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from .artifacts import RECORD_COLUMN_TYPES, table_from_rows, validate_tracing_columns
from .contracts import PROTECTED_COLUMNS, ArtifactRef, ContractError
from .fragments import FragmentContext, new_fragment_folder, seal_fragment
from .labels import BASE_LABEL_FIELDS, SUBLABEL_FIELDS, decision_record
from .raw_formats import raw_layout
from .source_adapter import limit_whitespace, normalize_records, read_raw_records
from .source_readers import ParquetRecordBudget, ReaderOptions, check_parquet_budget, reject_eval_reference

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

KEEP_FIELD = "trace_clean_keep"


def _physical_table(batch: DocumentBatch) -> pa.Table:
    """Keep physical fields, without fragile Pandas extension-dtype/index metadata."""
    table = batch.to_pyarrow()
    metadata = table.schema.metadata
    if metadata and b"pandas" in metadata:
        table = table.replace_schema_metadata({key: value for key, value in metadata.items() if key != b"pandas"})
    return table


def write_native_fragment(
    context: FragmentContext, partition_id: str, batch: DocumentBatch, *, framework_task_id: str
) -> Path:
    """Delegate Parquet formatting to NeMo; add only the immutable commit receipt."""
    table = _physical_table(batch)
    types = {**RECORD_COLUMN_TYPES, KEEP_FIELD: pa.bool_()}
    types["trace_rule_decision"] = pa.struct(
        [
            ("keep", pa.bool_()),
            ("reason_code", pa.string()),
            ("failed_rules", pa.list_(pa.string())),
            ("skipped_rules", pa.list_(pa.string())),
            ("evaluated_rules", pa.list_(pa.string())),
        ]
    )
    types.update({name: pa.float64() for name in table.column_names if name.startswith("trace_rule_score_")})
    types.update({name: pa.bool_() for name in table.column_names if name.startswith("trace_rule_pass_")})
    for name in set(table.column_names) & set(types):
        if (
            table.num_rows == 0
            or pa.types.is_null(table[name].type)
            or name.startswith("trace_rule_")
            or name in SUBLABEL_FIELDS
        ):
            table = table.set_column(table.schema.get_field_index(name), name, pc.cast(table[name], types[name]))
    if context.channel == "data":
        validate_tracing_columns(table)
        if not {"text", "input_ids"} & set(table.column_names):
            msg = "A document shard needs text or tokenized input_ids"
            raise ContractError(msg)
    folder = new_fragment_folder(context)
    payload = folder / "data.parquet"
    if payload.exists():
        raise FileExistsError(payload)
    writer = ParquetWriter(path=str(folder), mode="ignore", write_kwargs={"compression": "zstd"})
    writer.write_data(DocumentBatch(dataset_name=batch.dataset_name, data=table), str(payload))
    return seal_fragment(context, partition_id, payload, framework_task_id=framework_task_id)


@dataclass
class TrackedParquetShardWriter(ProcessingStage[DocumentBatch, FileGroupTask]):
    attempt_root: str
    application_id: str
    attempt_id: str
    input_artifact_id: str
    channel: str = "data"
    representation: str = "text"
    name: str = "project_tracked_parquet_shard_writer"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], sorted(
            PROTECTED_COLUMNS | ({"input_ids"} if self.representation == "tokenized" else {"text"})
        )

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> FileGroupTask:
        partition_id = batch._metadata.get("project_partition_id")
        parent_id = self.input_artifact_id or batch._metadata.get("project_input_artifact_id")
        if not batch.task_id or not partition_id or not parent_id:
            msg = "Tracked output needs a predeclared project partition and a framework-assigned task ID"
            raise ContractError(msg)
        context = FragmentContext(
            Path(self.attempt_root), self.application_id, self.attempt_id, parent_id, self.channel
        )
        receipt = write_native_fragment(context, partition_id, batch, framework_task_id=batch.task_id)
        return FileGroupTask(
            dataset_name=batch.dataset_name,
            data=[str(receipt.parent / "data.parquet")],
            _metadata={**batch._metadata, "format": "parquet", "project_fragment_receipt": str(receipt)},
            _stage_perf=batch._stage_perf,
        )


class MarinWhitespaceModifier(DocumentModifier):
    def __init__(self, cap: int = 128):
        super().__init__()
        if not isinstance(cap, int) or isinstance(cap, bool) or cap < 1:
            msg = "Whitespace cap must be a positive integer"
            raise ContractError(msg)
        self.cap = cap

    def modify_document(self, text: str) -> str:
        return limit_whitespace(text, self.cap)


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


@dataclass
class MarinNormalizationOrderStage(ProcessingStage[DocumentBatch, DocumentBatch]):
    """Match the single-partition Marin normalized view within the bounded adapter."""

    name: str = "marin_normalization_order"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["id", "trace_record_id"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        return DocumentBatch(
            dataset_name=batch.dataset_name,
            data=_physical_table(batch).sort_by([("id", "ascending"), ("trace_record_id", "ascending")]),
            _metadata=batch._metadata,
            _stage_perf=batch._stage_perf,
        )


@dataclass(kw_only=True)
class SourceNormalizationReader(BaseFileReader):
    """Extend NeMo's reader lifecycle for raw locators and malformed JSONL records."""

    source: dict[str, Any]
    provenance: dict[str, Any]
    raw_root: str
    context: FragmentContext
    maximum_records: int
    profile: dict[str, Any]
    batch_rows: int = 1024
    arrow_use_threads: bool = False
    defer_preparation: bool = False
    allow_empty: bool = True
    name: str = "project_source_normalization_reader"

    def outputs(self) -> tuple[list[str], list[str]]:
        if self.defer_preparation:
            return ["data"], ["trace_raw_payload", "trace_raw_issue", "trace_raw_locator"]
        return ["data"], sorted(RECORD_COLUMN_TYPES)

    def _parquet_records(self, path: Path, item: dict[str, Any]) -> Iterator[tuple[dict[str, Any], Any, None]]:
        """Keep Marin's physical-column view, including stored index fields."""
        with pq.ParquetFile(path) as parquet:
            reject_eval_reference(parquet)
            check_parquet_budget(parquet, self.source["reader"])
            budget = ParquetRecordBudget(self.source["reader"])
            if parquet.metadata.num_rows > self.maximum_records:
                msg = "Source partition exceeds the configured record limit; repartition the source first"
                raise ContractError(msg)
            for group in range(parquet.num_row_groups):
                index = 0
                for batch in ParquetReaderStage.iter_file_batches(
                    parquet,
                    batch_size=budget.batch_rows(self.batch_rows),
                    row_groups=[group],
                    use_threads=self.arrow_use_threads,
                ):
                    for row in batch.to_pylist():
                        budget.check(row)
                        locator = {
                            "file_order": item["file_order"],
                            "file": item["name"],
                            "row_group": group,
                            "row_index": index,
                        }
                        yield locator, row, None
                        index += 1

    def read_task(
        self, task: FileGroupTask, read_kwargs: dict[str, Any] | None, fields: list[str] | None
    ) -> ReaderOutput:
        if len(task.data) != 1 or read_kwargs or fields is not None:
            msg = "The provenance adapter reads one complete raw file without column projection"
            raise ContractError(msg)
        path = Path(task.data[0]).resolve(strict=True)
        if not hasattr(self, "_source_file_index"):
            from .raw_objects import raw_file_path

            root = Path(self.raw_root).resolve(strict=True)
            self._source_file_index = {
                raw_file_path(root, item, self.provenance): item for item in self.provenance["files"]
            }
        inventory = self._source_file_index
        if path not in inventory:
            msg = "Reader task is outside the sealed raw source inventory"
            raise ContractError(msg)
        item = inventory[path]
        records = (
            self._parquet_records(path, item)
            if raw_layout(path) == ("parquet", None)
            else read_raw_records(
                Path(self.raw_root),
                [item],
                source=self.source,
                options=ReaderOptions(
                    self.context.attempt_root / "reader-cache", self.batch_rows, self.arrow_use_threads
                ),
            )
        )
        if self.defer_preparation:
            import pandas as pd

            from .source_preparation import source_cohort

            envelopes = []
            for locator, payload, issue in records:
                if len(envelopes) >= self.maximum_records:
                    msg = "Raw source partition exceeds the declared record bound"
                    raise ContractError(msg)
                envelopes.append(
                    {"trace_raw_payload": payload, "trace_raw_issue": issue, "trace_raw_locator": locator}
                )
            return ReaderOutput(
                pd.DataFrame(envelopes, columns=["trace_raw_payload", "trace_raw_issue", "trace_raw_locator"]),
                {
                    **task._metadata,
                    "project_raw_cohort": source_cohort(
                        (value["trace_raw_locator"], value["trace_raw_payload"], value["trace_raw_issue"])
                        for value in envelopes
                    ),
                },
            )
        return self.finish_records(records, task.dataset_name, task.task_id, dict(task._metadata))

    def finish_records(self, records: Iterator, dataset_name: str, task_id: str, metadata: dict) -> ReaderOutput:
        rows, excluded = normalize_records(
            records,
            self.source,
            self.provenance,
            self.maximum_records,
            policy=self.profile["policy"]["normalize"],
            profile=self.profile,
            apply_text_policy=False,
        )
        errors = [row for row in excluded if row["normalization_outcome"] == "error"]
        rejected = [row for row in excluded if row["normalization_outcome"] == "reject"]
        parent = ArtifactRef(self.context.input_artifact_id, "", self.context.input_manifest_sha256)
        decisions = [
            decision_record(
                {**row, "level": "L0", "id": None, "trace_content_hash": None},
                parent,
                row.get("normalization_outcome", "keep"),
                row.get("reason_code", "source_record_accepted"),
            )
            for row in [*rows, *excluded]
        ]
        for channel, values in (
            ("errors", errors),
            ("rejected", rejected),
            ("decisions", decisions),
        ):
            context = FragmentContext(
                self.context.attempt_root,
                self.context.application_id,
                self.context.attempt_id,
                self.context.input_artifact_id,
                channel,
            )
            receipt = write_native_fragment(
                context,
                metadata["project_partition_id"],
                DocumentBatch(dataset_name=dataset_name, data=table_from_rows(values)),
                framework_task_id=task_id,
            )
            metadata[f"project_{channel}_receipt"] = str(receipt)
        return ReaderOutput(table_from_rows(rows), metadata)


@dataclass
class FinalizeSourceNormalization(ProcessingStage[DocumentBatch, DocumentBatch]):
    adapter: SourceNormalizationReader
    name: str = "finalize_prepared_source_normalization"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_raw_locator", "trace_raw_issue", "trace_source_prepared"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], sorted(RECORD_COLUMN_TYPES)

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        from .source_preparation import PreparedSourceRecord, source_cohort

        records = batch.to_pandas()
        if any(not isinstance(value, PreparedSourceRecord) for value in records["trace_source_prepared"]):
            msg = "A source preparation component must return PreparedSourceRecord without dropping input records"
            raise ContractError(msg)
        actual = source_cohort(
            (row.trace_raw_locator, row.trace_source_prepared.original, row.trace_raw_issue)
            for row in records.itertuples(index=False)
        )
        if actual != batch._metadata.get("project_raw_cohort") or any(
            row.trace_raw_issue and row.trace_source_prepared.issue != row.trace_raw_issue
            for row in records.itertuples(index=False)
        ):
            msg = "Source preparation must preserve the complete raw cohort, order, locators and original payload"
            raise ContractError(msg)
        prepared = (
            (row.trace_raw_locator, row.trace_source_prepared, None) for row in records.itertuples(index=False)
        )
        result = self.adapter.finish_records(prepared, batch.dataset_name, batch.task_id, dict(batch._metadata))
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=result.data, _metadata=result.metadata, _stage_perf=batch._stage_perf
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
        rows = [
            decision_record(
                row,
                ArtifactRef(self.context.input_artifact_id, "", self.context.input_manifest_sha256),
                "keep" if row[KEEP_FIELD] else "reject",
                row[self.reason_field]
                if self.reason_field
                else ("nonempty_text" if row[KEEP_FIELD] else "empty_text"),
            )
            for row in _physical_table(batch).to_pylist()
        ]
        receipt = write_native_fragment(
            self.context,
            batch._metadata["project_partition_id"],
            DocumentBatch(dataset_name=batch.dataset_name, data=table_from_rows(rows)),
            framework_task_id=batch.task_id,
        )
        batch._metadata = {**batch._metadata, "project_decisions_receipt": str(receipt)}
        return batch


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
            selected = Filter(filter_fn=bool, filter_field=KEEP_FIELD, invert=channel == "rejected").process(batch)
            selected = Modify(modifier_fn=level_fn, input_fields="level").process(selected)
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
class EvalFeatureStage(ProcessingStage[DocumentBatch, DocumentBatch]):
    entry: dict[str, Any]
    policy: dict[str, Any]
    name: str = "marin_eval_features"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], [self.entry["text_field"], self.entry["record_id_field"]]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["hash", "target_id", "eval_id"]

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        from .decontamination import eval_feature_rows

        rows = list(eval_feature_rows(_physical_table(batch).to_pylist(), self.entry, self.policy))
        schema = pa.schema([("hash", pa.uint64()), ("target_id", pa.string()), ("eval_id", pa.string())])
        return DocumentBatch(
            data=pa.Table.from_pylist(rows, schema=schema),
            dataset_name=batch.dataset_name,
            _metadata=batch._metadata,
            _stage_perf=batch._stage_perf,
        )
