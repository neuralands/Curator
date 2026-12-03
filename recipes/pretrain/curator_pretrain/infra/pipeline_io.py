# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest
from curator_pretrain.infra.artifact_io import effective_read_rows
from curator_pretrain.infra.fragments import FragmentContext, adopt_fragments
from curator_pretrain.infra.partitioned import partitioned_settings

if TYPE_CHECKING:
    from nemo_curator.backends.base import BaseExecutor
    from nemo_curator.stages.base import ProcessingStage
    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.infra.native_io import TrackedParquetShardWriter


class NativePipelineIO:
    """Compose the existing native stages at this boundary."""

    def _executor(self) -> BaseExecutor:
        settings = deepcopy(self.config.get("execution", {}).get("executor_config", {}))
        if self.backend == "xenna":
            from nemo_curator.backends.xenna import XennaExecutor

            return XennaExecutor(config=settings)
        from nemo_curator.backends.ray_data import RayDataExecutor

        return RayDataExecutor(config=settings)

    @staticmethod
    def _tasks(paths: list[str], parent_artifacts: dict[str, str]) -> list[FileGroupTask]:
        from nemo_curator.backends.base import BaseStageAdapter
        from nemo_curator.stages.file_partitioning import FilePartitioningStage
        from nemo_curator.tasks import EmptyTask

        planner = FilePartitioningStage(
            file_paths=paths,
            files_per_partition=1,
            file_extensions=sorted({Path(path).suffix for path in paths}),
            filter_by_extension=False,
            include_file_size=True,
        )
        tasks = BaseStageAdapter(planner).process_batch([EmptyTask()])
        found = {str(Path(task.data[0]).resolve()) for task in tasks if len(task.data) == 1}
        if found != {str(Path(path).resolve()) for path in paths} or len(tasks) != len(paths):
            msg = "Native file planning must cover each sealed input exactly once"
            raise ContractError(msg)
        for order, task in enumerate(sorted(tasks, key=lambda value: value.data[0])):
            name = str(Path(task.data[0]).resolve())
            task._metadata = {
                **task._metadata,
                "project_partition_id": digest({"file": name, "input_artifact_id": parent_artifacts[name]}),
                "project_input_artifact_id": parent_artifacts[name],
                "project_output_order": order,
            }
        return sorted(tasks, key=lambda task: (-(task._metadata.get("task_weight") or 0), task.data[0]))

    def _reader(self) -> ProcessingStage:
        from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

        return ParquetReaderStage(
            allow_empty=True,
            read_kwargs={"use_threads": self.config.get("execution", {}).get("arrow_use_threads", False)},
        )

    def _frame_stages(
        self,
        snapshot: Snapshot,
        parent: ArtifactRef | None,
        stages: list[ProcessingStage],
        channels: tuple[str, ...] = ("data",),
    ) -> list[ProcessingStage]:
        settings = partitioned_settings(self.config.get("execution", {}))
        if settings["data_mode"] == "bounded":
            return [self._reader(), *stages]
        from curator_pretrain.infra.stream_stage import StreamingParquetTransform

        return [
            StreamingParquetTransform(
                context=self._context(snapshot, parent.artifact_id if parent else ""),
                stages=stages,
                settings=settings,
                batch_rows=effective_read_rows(
                    self.config, self.config.get("execution", {}).get("parquet_batch_rows", 1024)
                ),
                channels=channels,
            )
        ]

    def _raw_tasks(self, files: dict[str, str]) -> list[FileGroupTask]:
        from nemo_curator.backends.base import BaseStageAdapter

        from curator_pretrain.infra.read_plan_stage import RawReadPlanStage

        expanded = []
        adapter = BaseStageAdapter(RawReadPlanStage())
        for task in self._tasks(list(files), files):
            expanded.extend(adapter.process_batch([task]))
        for order, task in enumerate(
            sorted(expanded, key=lambda t: (t.data[0], t._metadata.get("project_raw_row_groups", [])))
        ):
            task._metadata["project_output_order"] = order
        return sorted(
            expanded,
            key=lambda task: (-(task._metadata.get("task_weight") or 0), task._metadata["project_output_order"]),
        )

    def _artifact_tasks(self, refs: tuple[ArtifactRef, ...]) -> list[FileGroupTask]:
        files = {}
        for ref in refs:
            self.store.verify(ref)
            files.update(
                {
                    str(path.resolve()): ref.artifact_id
                    for path in sorted((self.store.root / ref.relative_path / "data").glob("*.parquet"))
                }
            )
        return self._tasks(list(files), files)

    @staticmethod
    def _writer(snapshot: Snapshot, input_id: str = "", channel: str = "data") -> TrackedParquetShardWriter:
        from curator_pretrain.infra.native_io import TrackedParquetShardWriter

        return TrackedParquetShardWriter(
            attempt_root=str(snapshot.work.parent),
            application_id=snapshot.application.application_id,
            attempt_id=snapshot.attempt_id,
            input_artifact_id=input_id,
            channel=channel,
        )

    @staticmethod
    def _context(snapshot: Snapshot, parent_id: str, channel: str = "data") -> FragmentContext:
        return FragmentContext(
            snapshot.work.parent,
            snapshot.application.application_id,
            snapshot.attempt_id,
            parent_id,
            channel,
            next((ref.manifest_sha256 for ref in snapshot.application.inputs if ref.artifact_id == parent_id), None),
        )

    def _run_tasks(  # noqa: PLR0913
        self,
        snapshot: Snapshot,
        tasks: list[FileGroupTask],
        stages: list[ProcessingStage],
        *,
        channel: str = "data",
        source_normalization: bool = False,
        required_channels: tuple[str, ...] = ("data",),
    ) -> list[FileGroupTask]:
        from nemo_curator.pipeline import Pipeline
        from nemo_curator.tasks import FileGroupTask

        from curator_pretrain.infra.fragment_recovery import recover_tasks

        plan = {task._metadata["project_partition_id"] for task in tasks}
        pending, recovered = recover_tasks(snapshot, tasks, required_channels)
        result = []
        window = partitioned_settings(self.config.get("execution", {}))["task_window"]
        for start in range(0, len(pending), window):
            snapshot.publication_guard()
            result.extend(
                Pipeline(name=snapshot.application.operation + ":" + channel, stages=stages).run(
                    executor=self._executor(), initial_tasks=pending[start : start + window]
                )
                or []
            )
        outputs = [*recovered, *(result or [])]
        if len(outputs) != len(tasks) or any(not isinstance(task, FileGroupTask) for task in outputs):
            msg = "NeMo did not return every planned partition; failed or incomplete tasks cannot be published"
            raise ContractError(msg)
        receipts = [Path(task._metadata["project_fragment_receipt"]) for task in outputs]
        adopt_fragments(snapshot, receipts, plan, channel, source_normalization=source_normalization)
        return outputs
