# SPDX-License-Identifier: Apache-2.0
"""Source layout adapter on NeMo's task and Parquet interfaces."""

from __future__ import annotations

from dataclasses import dataclass, replace
from itertools import groupby
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.tasks import FileGroupTask

from curator_pretrain.core.artifacts import RECORD_COLUMN_TYPES
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.core.normalization import content_partition
from curator_pretrain.infra.external_sort import sorted_rows, table_batches
from curator_pretrain.infra.fragments import FragmentContext, new_fragment_folder, seal_fragment

if TYPE_CHECKING:
    from collections.abc import Iterator


@dataclass
class SourceLayoutStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    context: FragmentContext
    layout: dict[str, Any]
    partitions: dict[int, dict[str, Any]]
    batch_rows: int
    buffer_bytes: int
    merge_fan_in: int
    spill_quota_bytes: int
    name: str = "marin_source_layout"
    select_marked: bool = False

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> list[FileGroupTask]:
        paths = [Path(path) for path in task.data]
        schemas = [pq.ParquetFile(path).schema_arrow.remove_metadata() for path in paths]
        schema = pa.unify_schemas(schemas, promote_options="permissive")
        fields = {field.name: field for field in schema}
        fields.update(
            {
                name: fields[name].with_type(RECORD_COLUMN_TYPES[name])
                for name in ("text", "source_payload_json")
                if name in fields
            }
        )
        body_schema = pa.schema(list(fields.values()))
        sort_partition = "__curator_sort_partition" if self.select_marked else "trace_normalize_partition"
        if self.select_marked and sort_partition in body_schema.names:
            raise ContractError("Input uses the private source-order scratch column")
        fields.update(
            {
                "trace_normalize_partition": pa.field("trace_normalize_partition", pa.int64()),
                "trace_normalize_row_index": pa.field("trace_normalize_row_index", pa.int64()),
                "trace_normalize_layout_sha256": pa.field("trace_normalize_layout_sha256", pa.string()),
            }
        )
        schema = pa.schema(list(fields.values()))

        def route(table: pa.Table) -> pa.Table:
            values = [content_partition(value, self.layout["partitions"]) for value in table["id"].to_pylist()]
            if self.select_marked:
                return table.append_column(sort_partition, pa.array(values, type=pa.int64()))
            for name, array in (
                ("trace_normalize_partition", pa.array(values, type=pa.int64())),
                ("trace_normalize_row_index", pa.nulls(table.num_rows, type=pa.int64())),
                ("trace_normalize_layout_sha256", pa.array([self.layout["layout_sha256"]] * table.num_rows)),
            ):
                index = table.schema.get_field_index(name)
                table = table.set_column(index, name, array) if index >= 0 else table.append_column(name, array)
            return table

        scratch = new_fragment_folder(self.context)
        window = {}
        rows = sorted_rows(
            paths,
            scratch,
            schema=body_schema.append(pa.field(sort_partition, pa.int64())) if self.select_marked else schema,
            keys=(sort_partition, "id", "trace_record_id"),
            transform=route,
            batch_rows=self.batch_rows,
            buffer_bytes=self.buffer_bytes,
            merge_fan_in=self.merge_fan_in,
            spill_quota_bytes=self.spill_quota_bytes,
            window=window,
        )
        grouped = iter(groupby(rows, key=lambda row: row[sort_partition]))
        current = next(grouped, None)
        result = []
        try:
            for partition in range(self.layout["partitions"]):
                records = current[1] if current and current[0] == partition else iter(())
                if partition in self.partitions:
                    metadata = self.partitions[partition]
                    folder = new_fragment_folder(self.context)
                    folder.mkdir()
                    payload = folder / "data.parquet"

                    def numbered(records: Iterator[dict] = records) -> Iterator[dict]:
                        for index, row in enumerate(records):
                            yield {**row, "trace_normalize_row_index": index}

                    writer = ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"})
                    if self.select_marked:
                        metadata = self._write_selected(
                            task,
                            metadata,
                            partition,
                            records,
                            body_schema,
                            schema,
                            window.get("rows", 1),
                            writer,
                            payload,
                        )
                    else:
                        writer.write_batches(
                            table_batches(numbered(), schema, window.get("rows", 1)),
                            str(payload),
                            schema=schema,
                            target_buffer_bytes=self.buffer_bytes,
                        )
                    receipt = seal_fragment(
                        self.context,
                        metadata["project_partition_id"],
                        payload,
                        framework_task_id=task.task_id,
                    )
                    result.append(
                        FileGroupTask(
                            dataset_name=task.dataset_name,
                            data=[str(payload)],
                            _metadata={**metadata, "project_fragment_receipt": str(receipt)},
                            _stage_perf=task._stage_perf,
                        )
                    )
                else:
                    for _ in records:
                        pass
                if current and current[0] == partition:
                    current = next(grouped, None)
            if current is not None:
                msg = "Source sort emitted an unknown logical partition"
                raise ContractError(msg)
            return result
        finally:
            rows.close()

    def _write_selected(self, task, metadata, partition, records, body_schema, schema, batch_rows, writer, payload):
        """Write ordered keepers once and seal decisions and rejects in the same partition plan."""
        from nemo_curator.stages.text.filters.score_filter import Filter
        from nemo_curator.tasks import DocumentBatch

        from curator_pretrain.infra.native_io import FragmentStream, write_native_fragment
        from curator_pretrain.stages.common.selection import CleaningDecisionTap

        stream = FragmentStream(
            self.context,
            metadata,
            ("rejected", "decisions"),
            {
                "spill_quota_bytes": self.spill_quota_bytes,
                "batch_decoded_bytes": self.buffer_bytes,
                "sort_buffer_bytes": self.buffer_bytes,
            },
        )
        reject_context = replace(self.context, channel="rejected")
        tap = CleaningDecisionTap(replace(self.context, channel="decisions"), reason_field="trace_selection_reason")
        keep = Filter(filter_fn=bool, filter_field="trace_clean_keep", preserve_arrow=True)
        reject = Filter(filter_fn=bool, filter_field="trace_clean_keep", invert=True, preserve_arrow=True)

        def kept_batches():
            offset = 0
            for table in table_batches(records, body_schema, batch_rows):
                flags = table["trace_clean_keep"]
                if flags.null_count or not pa.types.is_boolean(flags.type):
                    raise ContractError("Source Exact must supply a definite boolean decision for each occurrence")
                source = DocumentBatch(
                    data=table,
                    dataset_name=task.dataset_name,
                    _metadata={**metadata, "_project_fragment_stream": stream},
                )
                tap.process(source)
                rejected = reject.process(source)
                write_native_fragment(
                    reject_context, metadata["project_partition_id"], rejected, framework_task_id=task.task_id
                )
                kept = keep.process(source).data
                if not isinstance(kept, pa.Table):
                    raise ContractError("Native partition selection must preserve the Arrow table")
                for name, array in (
                    ("trace_normalize_partition", pa.repeat(pa.scalar(partition, pa.int64()), len(kept))),
                    ("trace_normalize_row_index", pa.array(range(offset, offset + len(kept)), type=pa.int64())),
                    ("trace_normalize_layout_sha256", pa.repeat(pa.scalar(self.layout["layout_sha256"]), len(kept))),
                ):
                    col = kept.schema.get_field_index(name)
                    kept = kept.set_column(col, name, array) if col >= 0 else kept.append_column(name, array)
                offset += len(kept)
                yield kept.select(schema.names).cast(schema)

        try:
            writer.write_batches(kept_batches(), str(payload), schema=schema, target_buffer_bytes=self.buffer_bytes)
            return stream.finish(task, data_path=payload)._metadata
        except BaseException as exc:
            stream.abort(exc)
            raise
        finally:
            stream.close()
