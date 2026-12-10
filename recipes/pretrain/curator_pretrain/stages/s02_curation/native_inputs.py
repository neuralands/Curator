# SPDX-License-Identifier: Apache-2.0
"""Read original Parquet text directly on GPU and join only compact occurrence IDs."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError, file_sha256

if TYPE_CHECKING:
    import cudf
    from nemo_curator.stages.deduplication.exact.workflow import ExactDeduplicationWorkflow
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage
    from nemo_curator.stages.deduplication.io_utils import DeduplicationIO
    from nemo_curator.tasks import FileGroupTask


def read_mapped(stage: DeduplicationIO, task: FileGroupTask) -> cudf.DataFrame:
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    spec = task._metadata["native_occurrence_mapping"]
    verified = getattr(stage, "_verified_occurrence_maps", set())
    key = spec["path"], spec["sha256"]
    if key not in verified:
        if file_sha256(Path(spec["path"])) != spec["sha256"]:
            msg = "Frozen native occurrence mapping changed"
            raise ContractError(msg)
        verified.add(key)
        stage._verified_occurrence_maps = verified
    frame = stage.read_parquet(
        task.data, assign_id=False, columns=["trace_record_id", "text"], skip_rows=spec["start"], num_rows=spec["rows"]
    )
    mapping = stage.read_parquet(spec["path"], assign_id=False)
    if len(frame) != spec["rows"] or len(mapping) != len(frame) or frame["trace_record_id"].nunique() != len(frame):
        msg = "Native read range and occurrence mapping disagree"
        raise ContractError(msg)
    result = frame.merge(mapping, on="trace_record_id", how="inner")
    if len(result) != len(frame) or result[CURATOR_DEDUP_ID_STR].isna().any():
        msg = "Native ID join omitted or duplicated an occurrence"
        raise ContractError(msg)
    if int(result.memory_usage(deep=True).sum()) > spec["budget_bytes"]:
        msg = (
            "Native projected input exceeds its GPU read budget; raise the explicit budget or reshard, never truncate"
        )
        raise ContractError(msg)
    return result[[CURATOR_DEDUP_ID_STR, "text"]]


def minhash_stage(**kwargs: object) -> MinHashStage:
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage

    class MappedMinHashStage(MinHashStage):
        def _read_file_group(self, task: FileGroupTask) -> cudf.DataFrame:
            return read_mapped(self, task)

    return MappedMinHashStage(**kwargs)


def exact_workflow(**kwargs: object) -> ExactDeduplicationWorkflow:
    from nemo_curator.pipeline import Pipeline
    from nemo_curator.stages.deduplication.exact.identification import ExactDuplicateIdentification
    from nemo_curator.stages.deduplication.exact.workflow import ExactDeduplicationWorkflow

    class MappedExactStage(ExactDuplicateIdentification):
        def read_and_insert_batch(self, tasks: list[FileGroupTask]) -> list[FileGroupTask]:
            for task in tasks:
                self.dataset_name = task.dataset_name
                self._hash_and_insert(read_mapped(self, task))
            return tasks

    class MappedExactWorkflow(ExactDeduplicationWorkflow):
        def _create_identification_pipeline(self, num_input_tasks: int) -> Pipeline:
            return Pipeline(
                name="mapped_native_exact",
                stages=[
                    MappedExactStage(
                        output_path=self.output_path,
                        text_field=self.text_field,
                        assign_id=False,
                        id_field=self.id_field,
                        normalize_text=False,
                        order_fields=self.order_fields,
                        total_nparts=max(1, num_input_tasks // 3),
                        rmm_pool_size=self.rmm_pool_size,
                        spill_memory_limit=self.spill_memory_limit,
                    )
                ],
            )

    return MappedExactWorkflow(**kwargs)
