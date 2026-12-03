# SPDX-License-Identifier: Apache-2.0
"""Bounded raw envelopes with NeMo transforms and one complete task-end bundle."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.native_io import FragmentStream
from curator_pretrain.infra.stream_stage import FrameStageLifecycle, transform_frames
from curator_pretrain.stages.s01_normalize.source_preparation import source_cohort

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from curator_pretrain.stages.s01_normalize.native_stages import SourceNormalizationReader


def raw_batches(records: Iterator, rows: int, decoded_bytes: int) -> Iterator[list]:
    """Bound envelopes by rows and measured serialized bytes, preserving order."""
    batch, size = [], 0
    for value in records:
        measured = len(json.dumps(value, ensure_ascii=True, default=str).encode("utf-8"))
        if measured > decoded_bytes:
            msg = "A raw record exceeds the batch byte budget; repair its source contract or resources"
            raise ContractError(msg)
        if batch and (len(batch) >= rows or size + measured > decoded_bytes):
            yield batch
            batch, size = [], 0
        batch.append(value)
        size += measured
        if len(batch) >= rows or size >= decoded_bytes:
            yield batch
            batch, size = [], 0
    if batch:
        yield batch


@dataclass
class StreamingSourceNormalize(FrameStageLifecycle, ProcessingStage[FileGroupTask, FileGroupTask]):
    """NeMo owns tasks; the selected source components still run on every frame.

    Compressed/container inputs are consumed once in sequence. A failed task
    has no complete channel bundle. Whole-file reader admission quotas retain
    their original meaning; batching does not silently reset them.
    """

    adapter: SourceNormalizationReader
    stages: list[ProcessingStage]
    batch_rows: int
    settings: dict
    name: str = "streaming_source_normalize"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        import pandas as pd

        def frames() -> Iterable[DocumentBatch]:
            for records in raw_batches(
                self.adapter.record_iterator(task), self.batch_rows, self.settings["batch_decoded_bytes"]
            ):
                yield DocumentBatch(
                    dataset_name=task.dataset_name,
                    data=pd.DataFrame(
                        [
                            {"trace_raw_locator": loc, "trace_raw_payload": row, "trace_raw_issue": issue}
                            for loc, row, issue in records
                        ]
                    ),
                    _metadata={**task._metadata, "project_raw_cohort": source_cohort(iter(records))},
                )

        return transform_frames(
            task,
            frames(),
            self.stages,
            FragmentStream(
                self.adapter.context, task._metadata, ("data", "errors", "rejected", "decisions"), self.settings
            ),
        )
