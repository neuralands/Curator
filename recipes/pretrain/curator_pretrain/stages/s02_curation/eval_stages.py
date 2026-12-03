# SPDX-License-Identifier: Apache-2.0
"""Bounded eval features on NeMo's reader, writer and task contracts."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.tasks import FileGroupTask

if TYPE_CHECKING:
    from collections.abc import Iterator

FEATURE_SCHEMA = pa.schema([("hash", pa.uint64()), ("target_id", pa.string()), ("eval_id", pa.string())])


@dataclass
class EvalFeatureStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    entry: dict[str, Any]
    policy: dict[str, Any]
    output_folder: str
    batch_rows: int = 1024
    name: str = "marin_eval_features"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        from curator_pretrain.core.contracts import digest
        from curator_pretrain.infra.external_sort import table_batches
        from curator_pretrain.stages.s02_curation.decontamination import eval_feature_rows

        def features() -> Iterator[dict]:
            for filename in task.data:
                for batch in ParquetReaderStage.iter_file_batches(
                    filename,
                    fields=[self.entry["text_field"], self.entry["record_id_field"]],
                    batch_size=self.batch_rows,
                ):
                    yield from eval_feature_rows(batch.to_pylist(), self.entry, self.policy)

        folder = Path(self.output_folder)
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{digest(task.data)}.parquet"
        if path.exists():
            raise FileExistsError(path)
        ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"}).write_batches(
            table_batches(features(), FEATURE_SCHEMA, self.batch_rows), str(path), schema=FEATURE_SCHEMA
        )
        return FileGroupTask(
            data=[str(path)],
            dataset_name=task.dataset_name,
            _metadata=task._metadata,
            _stage_perf=task._stage_perf,
        )
