# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.text.io.reader.base import BaseFileReader, ReaderOutput
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.artifacts import RECORD_COLUMN_TYPES, table_from_rows
from curator_pretrain.core.contracts import ArtifactRef, ContractError
from curator_pretrain.core.labels import decision_record
from curator_pretrain.infra.fragments import FragmentContext
from curator_pretrain.infra.stream_stage import FrameStageLifecycle
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout
from curator_pretrain.stages.s01_normalize.source_adapter import normalize_records, read_raw_records
from curator_pretrain.stages.s01_normalize.source_readers import (
    ParquetRecordBudget,
    ReaderOptions,
    check_parquet_budget,
    reject_eval_reference,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


from curator_pretrain.infra.native_io import write_native_fragment
from curator_pretrain.shared.arrow import _physical_table


@dataclass
class MarinNormalizationOrderStage(ProcessingStage[DocumentBatch, DocumentBatch]):
    """Match the single-partition Marin normalized view within the bounded adapter."""

    name: str = "marin_normalization_order"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["id", "trace_record_id"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        table = _physical_table(batch)
        for name in {"text", "source_payload_json"} & set(table.column_names):
            table = table.set_column(
                table.schema.get_field_index(name), name, table[name].cast(RECORD_COLUMN_TYPES[name])
            )
        return DocumentBatch(
            dataset_name=batch.dataset_name,
            data=table.sort_by([("id", "ascending"), ("trace_record_id", "ascending")]),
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
    stream_file: bool = False
    allow_empty: bool = True
    name: str = "project_source_normalization_reader"

    def outputs(self) -> tuple[list[str], list[str]]:
        if self.defer_preparation:
            return ["data"], ["trace_raw_payload", "trace_raw_issue", "trace_raw_locator"]
        return ["data"], sorted(RECORD_COLUMN_TYPES)

    def _parquet_records(
        self, path: Path, item: dict[str, Any], row_groups: list[int] | None = None
    ) -> Iterator[tuple[dict[str, Any], Any, None]]:
        """Keep Marin's physical-column view, including stored index fields."""
        with pq.ParquetFile(path) as parquet:
            reject_eval_reference(parquet)
            checked = getattr(self, "_checked_budget_files", set())
            if not self.stream_file and str(path) not in checked:
                check_parquet_budget(parquet, self.source["reader"])
                checked.add(str(path))
                self._checked_budget_files = checked
            budget = ParquetRecordBudget(self.source["reader"], enforce_file_budget=not self.stream_file)
            if not self.stream_file and parquet.metadata.num_rows > self.maximum_records:
                msg = "Source partition exceeds the configured record limit; repartition the source first"
                raise ContractError(msg)
            for group in range(parquet.num_row_groups) if row_groups is None else row_groups:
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
            self._raw_statistics = {"file_order": item["file_order"], "decoded_payload_bytes": budget.decoded_bytes}

    def record_iterator(self, task: FileGroupTask) -> Iterator:
        """One sequential raw stream; the bounded and streaming adapters share it."""
        if len(task.data) != 1:
            msg = "The provenance adapter reads one complete raw file without column projection"
            raise ContractError(msg)
        path = Path(task.data[0]).resolve(strict=True)
        if not hasattr(self, "_source_file_index"):
            from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path

            root = Path(self.raw_root).resolve(strict=True)
            self._source_file_index = {
                raw_file_path(root, item, self.provenance): item for item in self.provenance["files"]
            }
        inventory = self._source_file_index
        if path not in inventory:
            msg = "Reader task is outside the sealed raw source inventory"
            raise ContractError(msg)
        item = inventory[path]
        if self.source.get("resolved_l0_labels"):
            from curator_pretrain.registry.l0_annotations import cached_store, file_identity, is_non_document

            identity = file_identity(self.source, self.provenance, item)
            cached_store(self.source["resolved_l0_labels"]).require_file(identity)
            if is_non_document(self.source, identity["relative_name"], identity["raw_sha256"]):
                return iter(())
        return (
            self._parquet_records(path, item, task._metadata.get("project_raw_row_groups"))
            if raw_layout(path) == ("parquet", None)
            else read_raw_records(
                Path(self.raw_root),
                [item],
                source=self.source,
                options=ReaderOptions(
                    self.context.attempt_root / "reader-cache",
                    self.batch_rows,
                    self.arrow_use_threads,
                    enforce_file_budget=not self.stream_file,
                ),
            )
        )

    def read_task(
        self, task: FileGroupTask, read_kwargs: dict[str, Any] | None, fields: list[str] | None
    ) -> ReaderOutput:
        if read_kwargs or fields is not None:
            msg = "Source normalization requires original physical fields"
            raise ContractError(msg)
        records = self.record_iterator(task)
        if self.defer_preparation:
            import pandas as pd

            from curator_pretrain.stages.s01_normalize.source_preparation import source_cohort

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

    def finish_records(
        self,
        records: Iterator,
        dataset_name: str,
        task_id: str,
        metadata: dict,
        transform: Callable[[list[dict]], None] | None = None,
    ) -> ReaderOutput:
        rows, excluded = normalize_records(
            records,
            self.source,
            self.provenance,
            self.maximum_records,
            policy=self.profile["policy"]["normalize"],
            profile=self.profile,
            transform=transform,
        )
        errors = [row for row in excluded if row["normalization_outcome"] == "error"]
        rejected = [row for row in excluded if row["normalization_outcome"] == "reject"]
        parent = ArtifactRef(self.context.input_artifact_id, "", self.context.input_manifest_sha256)
        decisions = [
            decision_record(
                {**row, "level": "L0", "id": None, "trace_content_hash": None},
                parent,
                row.get("normalization_outcome", "keep"),
                row.get("reason_code")
                or row.get("trace_rule_decision", {}).get("reason_code", "source_record_accepted"),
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
                DocumentBatch(dataset_name=dataset_name, data=table_from_rows(values), _metadata=metadata),
                framework_task_id=task_id,
            )
            metadata[f"project_{channel}_receipt"] = str(receipt)
        return ReaderOutput(table_from_rows(rows), metadata)


@dataclass
class FinalizeSourceNormalization(FrameStageLifecycle, ProcessingStage[DocumentBatch, DocumentBatch]):
    adapter: SourceNormalizationReader
    modifiers: list[ProcessingStage] = field(default_factory=list)
    rules: list[ProcessingStage] = field(default_factory=list)

    route_stages: dict = field(default_factory=dict)

    @property
    def stages(self) -> list[ProcessingStage]:
        if self.route_stages:
            return [s for pair in self.route_stages.values() for stages in pair for s in stages]
        return self.modifiers + self.rules

    def _transform(self, rows: list[dict]) -> None:
        from curator_pretrain.stages.s01_normalize.cleaning import apply_components

        if self.route_stages:
            from curator_pretrain.core.contracts import digest

            by_route = {d: [] for d in self.route_stages}
            by_record = []
            for row in rows:
                variants = []
                for domain in row["primary_domain"]:
                    recipe = self.adapter.source["record_recipes"][domain]
                    version = {
                        **row,
                        "processing_domain": domain,
                        "trace_domain_recipe": domain,
                        "trace_domain_recipe_version": recipe["version"],
                        "trace_domain_recipe_sha256": recipe["sha256"],
                    }
                    variants.append(version)
                    by_route[domain].append(version)
                by_record.append(variants)
            for domain, values in by_route.items():
                modifiers, rules = self.route_stages[domain]
                apply_components(values, modifiers)
                apply_components([r for r in values if r["text"].strip()], rules, rules=True)
            for row, variants in zip(rows, by_record, strict=True):

                def outcome(record):
                    return digest([record["text"], {k: v for k, v in record.items() if k.startswith("trace_rule_")}])

                if len({outcome(r) for r in variants}) == 1:
                    row.update(variants[0])
                else:
                    for r in variants:
                        origin = r["trace_record_id"]
                        r.update(
                            trace_route_parent_id=origin,
                            trace_route_variant=r["processing_domain"],
                            trace_record_id=digest({"raw_record": origin, "domain": r["processing_domain"]}),
                        )
                    row["_variants"] = variants
            return
        apply_components(rows, self.modifiers)
        if self.rules:
            apply_components([row for row in rows if row["text"].strip()], self.rules, rules=True)

    name: str = "finalize_prepared_source_normalization"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_raw_locator", "trace_raw_issue", "trace_source_prepared"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], sorted(RECORD_COLUMN_TYPES)

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        from curator_pretrain.stages.s01_normalize.source_preparation import PreparedSourceRecord, source_cohort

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
        result = self.adapter.finish_records(
            prepared,
            batch.dataset_name,
            batch.task_id,
            dict(batch._metadata),
            transform=self._transform if self.modifiers or self.route_stages or self.rules else None,
        )
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=result.data, _metadata=result.metadata, _stage_perf=batch._stage_perf
        )
