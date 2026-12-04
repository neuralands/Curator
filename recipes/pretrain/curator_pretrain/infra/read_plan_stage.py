# SPDX-License-Identifier: Apache-2.0
"""Original row-group ranges with NeMo-owned child task identities."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import FileGroupTask

from curator_pretrain.core.contracts import digest
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout


@dataclass
class RawReadPlanStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    name: str = "original_row_group_plan"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> list[FileGroupTask]:
        path = task.data[0]
        if raw_layout(Path(path)) != ("parquet", None):
            return [task]
        result = []
        with pq.ParquetFile(path) as parquet:
            for group in range(parquet.num_row_groups):
                result.append(
                    FileGroupTask(
                        dataset_name=task.dataset_name,
                        data=task.data,
                        _metadata={
                            **task._metadata,
                            "project_raw_row_groups": [group],
                            "project_partition_id": digest(
                                {"file_partition": task._metadata["project_partition_id"], "row_groups": [group]}
                            ),
                            "task_weight": parquet.metadata.row_group(group).total_byte_size,
                        },
                    )
                )
        return result or [task]
