# SPDX-License-Identifier: Apache-2.0
"""Finite native stages over bounded frames without returning backend generators."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import pyarrow as pa
from nemo_curator.backends.base import BaseStageAdapter
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.resources import Resources
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.arrow_spool import bounded_tables
from curator_pretrain.infra.native_io import FragmentStream

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nemo_curator.backends.base import NodeInfo, WorkerMetadata

    from curator_pretrain.infra.fragments import FragmentContext


def transform_frames(
    task: FileGroupTask, frames: Iterable[DocumentBatch], stages: list[ProcessingStage], stream: FragmentStream
) -> FileGroupTask:
    try:
        if not stages or not task.task_id:
            msg = "Streaming transforms require native components and a framework-assigned parent task"
            raise ContractError(msg)  # noqa: TRY301
        adapters = [BaseStageAdapter(stage) for stage in stages]
        for ordinal, frame in enumerate(frames):
            frame._metadata = {**frame._metadata, "_project_fragment_stream": stream}
            # NeMo assigns each bounded reader emission its parent/ordinal ID
            # before a first component (including Selection) consumes it.
            adapters[0]._post_process_task_ids([task], [frame], output_index_offset=ordinal)
            value = frame
            for adapter in adapters:
                results = adapter.process_batch([value])
                if len(results) != 1:
                    msg = "A streaming component must retain its complete frame; split/merge needs its own contract"
                    raise ContractError(msg)  # noqa: TRY301
                value = results[0]
                if value._metadata.get("_project_fragment_stream") is not stream:
                    msg = "A component dropped the streaming task/channel contract"
                    raise ContractError(msg)  # noqa: TRY301
        return stream.finish(task)
    except BaseException as exc:
        try:
            stream.abort(exc)
        except Exception:  # noqa: BLE001
            # Disk/retention failure must not replace the original task error.
            # The spool remains as internal evidence, without a receipt.
            stream.preserve_scratch = True
        raise
    finally:
        stream.close()


class FrameStageLifecycle:
    """Expose sequential CPU components through one native worker lifecycle."""

    def __post_init__(self) -> None:
        if any(stage.resources.requires_gpu for stage in self.stages):
            msg = "GPU frame components require an explicitly reserved native stage, not this CPU I/O adapter"
            raise ContractError(msg)
        self.resources = Resources(cpus=max((stage.resources.cpus for stage in self.stages), default=1.0))

    def setup_on_node(self, node_info: NodeInfo | None = None, worker_metadata: WorkerMetadata | None = None) -> None:
        for stage in self.stages:
            stage.setup_on_node(node_info, worker_metadata)

    def setup(self, worker_metadata: WorkerMetadata | None = None) -> None:
        for stage in self.stages:
            stage.setup(worker_metadata)

    def teardown(self) -> None:
        for stage in reversed(self.stages):
            stage.teardown()


@dataclass
class StreamingParquetTransform(FrameStageLifecycle, ProcessingStage[FileGroupTask, FileGroupTask]):
    context: FragmentContext
    stages: list[ProcessingStage]
    settings: dict
    batch_rows: int
    channels: tuple[str, ...] = ("data",)
    name: str = "streaming_parquet_transform"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        def frames() -> Iterable[DocumentBatch]:
            for path in task.data:
                offset = 0
                for batch in ParquetReaderStage.iter_file_batches(path, batch_size=self.batch_rows):
                    if not batch.num_rows:
                        continue
                    for piece in bounded_tables(pa.Table.from_batches([batch]), self.settings["batch_decoded_bytes"]):
                        yield DocumentBatch(
                            dataset_name=task.dataset_name,
                            data=piece,
                            _metadata={
                                **task._metadata,
                                "project_read_source_path": path,
                                "project_read_row_offset": offset,
                            },
                        )
                        offset += piece.num_rows

        context = (
            self.context
            if self.context.input_artifact_id
            else replace(self.context, input_artifact_id=task._metadata["project_input_artifact_id"])
        )
        return transform_frames(
            task, frames(), self.stages, FragmentStream(context, task._metadata, self.channels, self.settings)
        )
