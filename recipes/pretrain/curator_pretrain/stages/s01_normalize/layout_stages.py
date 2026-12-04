# SPDX-License-Identifier: Apache-2.0
"""Source layout adapter on NeMo's task and Parquet interfaces."""

from __future__ import annotations

from dataclasses import dataclass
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
            for name, array in (
                ("trace_normalize_partition", pa.array(values, type=pa.int64())),
                ("trace_normalize_row_index", pa.nulls(table.num_rows, type=pa.int64())),
                ("trace_normalize_layout_sha256", pa.array([self.layout["layout_sha256"]] * table.num_rows)),
            ):
                index = table.schema.get_field_index(name)
                table = table.set_column(index, name, array) if index >= 0 else table.append_column(name, array)
            return table

        scratch = new_fragment_folder(self.context)
        rows = sorted_rows(
            paths,
            scratch,
            schema=schema,
            keys=("trace_normalize_partition", "id", "trace_record_id"),
            transform=route,
            batch_rows=self.batch_rows,
            buffer_bytes=self.buffer_bytes,
            merge_fan_in=self.merge_fan_in,
            spill_quota_bytes=self.spill_quota_bytes,
        )
        grouped = iter(groupby(rows, key=lambda row: row["trace_normalize_partition"]))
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

                    ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"}).write_batches(
                        table_batches(numbered(), schema, self.batch_rows),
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
