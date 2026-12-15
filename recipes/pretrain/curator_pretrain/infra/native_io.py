# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.artifacts import RECORD_COLUMN_TYPES, _json_new, table_from_rows, validate_tracing_columns
from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ContractError, new_id
from curator_pretrain.core.labels import KEEP_FIELD, SUBLABEL_FIELDS
from curator_pretrain.infra.arrow_spool import ArrowSpool
from curator_pretrain.infra.fragments import FragmentContext, new_fragment_folder, seal_fragment
from curator_pretrain.shared.arrow import _physical_table


class FragmentStream:
    """One task-end barrier for many batches and the existing channel receipts."""

    def __init__(self, context: FragmentContext, metadata: dict, channels: tuple[str, ...], settings: dict):
        self.context, self.metadata, self.channels, self.settings = context, metadata, channels, settings
        self.scratch = new_fragment_folder(context)
        self.scratch.mkdir()
        self.sinks, self.folders = {}, {}
        self.preserve_scratch = False
        self._pool = None
        self._pending = None
        self._wait = 0.0
        self._frames = 0

    def _drain(self) -> None:
        import time

        if self._pending is not None:
            pending, self._pending = self._pending, None
            started = time.perf_counter()
            pending.result()
            self._wait += time.perf_counter() - started

    def _write(self, channel: str, table: pa.Table) -> None:
        self.sinks[channel].append(table)
        if sum(sink.bytes for sink in self.sinks.values()) > self.settings["spill_quota_bytes"]:
            message = "Combined task scratch quota exhausted"
            raise ContractError(message)

    def append(self, context: FragmentContext, partition: str, table: pa.Table) -> Path:
        if (
            context.channel not in self.channels
            or context.attempt_root != self.context.attempt_root
            or context.input_artifact_id != self.context.input_artifact_id
            or partition != self.metadata["project_partition_id"]
        ):
            msg = "Streaming output escaped its predeclared producer/task/channel"
            raise ContractError(msg)
        self._drain()
        if context.channel not in self.sinks:
            self.sinks[context.channel] = ArrowSpool(
                self.scratch / f"{context.channel}.ipc",
                quota_bytes=self.settings["spill_quota_bytes"],
                frame_bytes=self.settings["batch_decoded_bytes"],
            )
            folder = new_fragment_folder(context)
            folder.mkdir()
            self.folders[context.channel] = folder
        # Protect order across channels, including on exceptions. No asynchronous
        # retention of a slice backed by an allocation larger than one frame.
        if table.num_rows and table.get_total_buffer_size() <= self.settings["batch_decoded_bytes"]:
            if self._pool is None:
                from concurrent.futures import ThreadPoolExecutor

                self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="curator-spool")
            self._pending = self._pool.submit(self._write, context.channel, table)
            self._frames += 1
        else:
            self._write(context.channel, table)
        return self.folders[context.channel] / "receipt.json"

    def finish(self, task: FileGroupTask, *, data_path: Path | None = None) -> FileGroupTask:
        self._drain()
        metadata = {**self.metadata, "spool_wait_s": self._wait, "spool_async_frames": self._frames}
        for channel in self.channels:
            context = FragmentContext(
                self.context.attempt_root,
                self.context.application_id,
                self.context.attempt_id,
                self.context.input_artifact_id,
                channel,
                self.context.input_manifest_sha256,
            )
            if channel not in self.sinks:
                self.append(context, metadata["project_partition_id"], table_from_rows([]))
            sink = self.sinks[channel]
            sink.close()
            schema = sink.schema(table_from_rows([]).schema)
            payload = self.folders[channel] / "data.parquet"
            count = ParquetWriter(path=str(payload.parent), write_kwargs={"compression": "zstd"}).write_batches(
                sink.tables(schema),
                str(payload),
                schema=schema,
                target_buffer_bytes=min(self.settings["batch_decoded_bytes"], self.settings["sort_buffer_bytes"]),
                record_batch_bytes=True,
            )
            if count != sink.rows:
                msg = "Streaming Parquet writer omitted records"
                raise ContractError(msg)
            receipt = seal_fragment(context, metadata["project_partition_id"], payload, framework_task_id=task.task_id)
            metadata["project_fragment_receipt" if channel == "data" else f"project_{channel}_receipt"] = str(receipt)
        return FileGroupTask(
            dataset_name=task.dataset_name,
            data=[str(data_path if data_path is not None else self.folders["data"] / "data.parquet")],
            _metadata=metadata,
            _stage_perf=task._stage_perf,
        )

    def abort(self, error: BaseException) -> None:
        """Retain observed error/row evidence without issuing completion receipts."""
        self.preserve_scratch = True
        self._drain()
        folder = self.context.attempt_root / "incomplete" / new_id("task")
        folder.mkdir(parents=True)
        report = {
            "status": "failed_producer_observed_prefix_only",
            "issues_completion_receipts": False,
            "application_id": self.context.application_id,
            "attempt_id": self.context.attempt_id,
            "task_id": self.metadata["project_partition_id"],
            "input_artifact_id": self.context.input_artifact_id,
            "error_type": type(error).__name__,
            "error_message": str(error),
            "channels": {},
        }
        complete = True
        for channel, sink in self.sinks.items():
            sink.close()
            try:
                schema = sink.schema(table_from_rows([]).schema)
                count = ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"}).write_batches(
                    sink.tables(schema),
                    str(folder / f"{channel}.parquet"),
                    schema=schema,
                    target_buffer_bytes=self.settings["sort_buffer_bytes"],
                )
                report["channels"][channel] = {"observed_rows": count, "coverage": "observed_prefix_only"}
            except Exception as exc:
                complete = False
                report["channels"][channel] = {"retention_error_type": type(exc).__name__}
        report["retained_internal_spool"] = None if complete else str(self.scratch)
        _json_new(folder / "incomplete.json", report)
        self.preserve_scratch = not complete

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(wait=True)
        self._drain()
        for sink in self.sinks.values():
            sink.close()
        if not self.preserve_scratch:
            shutil.rmtree(self.scratch)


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
            pa.types.is_null(table[name].type)
            or name.startswith("trace_rule_")
            or name in SUBLABEL_FIELDS
            or name in {"text", "source_payload_json"}
        ):
            table = table.set_column(table.schema.get_field_index(name), name, pc.cast(table[name], types[name]))
    if context.channel == "data":
        validate_tracing_columns(table)
        if not {"text", "input_ids"} & set(table.column_names):
            msg = "A document shard needs text or tokenized input_ids"
            raise ContractError(msg)
    if stream := batch._metadata.get("_project_fragment_stream"):
        return stream.append(context, partition_id, table)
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
