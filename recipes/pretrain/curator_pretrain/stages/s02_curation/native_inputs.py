# SPDX-License-Identifier: Apache-2.0
"""Read original Parquet text directly on GPU and join only compact occurrence IDs."""

from __future__ import annotations

import hashlib
import os
from contextlib import contextmanager
from pathlib import Path
from tempfile import SpooledTemporaryFile
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    import cudf
    from nemo_curator.stages.deduplication.exact.workflow import ExactDeduplicationWorkflow
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage
    from nemo_curator.stages.deduplication.io_utils import DeduplicationIO
    from nemo_curator.tasks import FileGroupTask


@contextmanager
def verified_map(spec):
    """Decode exactly the narrow ID-map bytes covered by the producer's SHA, including on coarse shared mounts."""
    path = Path(spec["path"])
    if path.is_symlink():
        raise ContractError("Frozen native occurrence mapping is a symlink")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as source:
        with SpooledTemporaryFile(max_size=min(spec["budget_bytes"], 8 * 1024**2)) as verified:
            checksum = hashlib.sha256()
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                checksum.update(chunk)
                verified.write(chunk)
            if checksum.hexdigest() != spec["sha256"]:
                raise ContractError("Frozen native occurrence mapping changed")
            verified.seek(0)
            yield verified


def read_mapped(stage: DeduplicationIO, task: FileGroupTask) -> cudf.DataFrame:
    spec = task._metadata["native_occurrence_mapping"]
    frame = stage.read_parquet(
        task.data, assign_id=False, columns=["trace_record_id", "text"], skip_rows=spec["start"], nrows=spec["rows"]
    )
    with verified_map(spec) as source:
        mapping = stage.read_parquet(source, assign_id=False)
    return align_occurrences(frame, mapping, spec)


def align_occurrences(frame: cudf.DataFrame, mapping: cudf.DataFrame, spec: dict) -> cudf.DataFrame:
    """Assign IDs only after proving the same complete cohort for this file range."""
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    mapping = mapping.reset_index(drop=True)
    frame = frame.reset_index(drop=True)
    size = len(frame)
    ids = frame["trace_record_id"]
    native_ids = mapping[CURATOR_DEDUP_ID_STR]
    if size != spec["rows"] or len(mapping) != size or ids.nunique() != size or native_ids.nunique() != size:
        raise ContractError("Native mapping requires one non-null source ID and one numeric ID per occurrence")
    if ids.equals(mapping["trace_record_id"]):
        # The sealed map is in original file order. Attach its narrow column on the GPU.
        frame[CURATOR_DEDUP_ID_STR] = native_ids
        result = frame
    else:
        if mapping["trace_record_id"].nunique() != size:
            raise ContractError("Native mapping repeats or omits an occurrence ID")
        result = frame.merge(mapping, on="trace_record_id", how="inner")
        if len(result) != size:
            raise ContractError("Native ID join omits an occurrence")
    if int(result.memory_usage(deep=True).sum()) > spec["budget_bytes"]:
        msg = (
            "Native projected input exceeds its GPU read budget; raise the explicit budget or reshard, never truncate"
        )
        raise ContractError(msg)
    return result[[CURATOR_DEDUP_ID_STR, "text"]]


def compact_exact(tasks: list[FileGroupTask], path: str, key_field: str | None) -> list[int]:
    """A Ray-reserved GPU owns the entire key space for this small input."""
    import cudf
    from nemo_curator.stages.deduplication.exact.identification import ExactDuplicateIdentification
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    stage = ExactDuplicateIdentification(
        text_field="text",
        output_path=path,
        assign_id=False,
        id_field=CURATOR_DEDUP_ID_STR,
        order_fields=[CURATOR_DEDUP_ID_STR],
        normalize_text=False,
        precomputed_hash_field=key_field,
    )
    keys = [
        stage.hash_frame(stage._read_files(task.data) if key_field else read_mapped(stage, task)) for task in tasks
    ]
    frame = cudf.concat(keys, ignore_index=True) if len(keys) > 1 else keys[0]
    return stage._get_removal_ids(frame)[CURATOR_DEDUP_ID_STR].to_arrow().to_pylist()


def minhash_stage(
    *, input_mode: str = "native", batch_bytes: int = 0, task_window: int = 1, **kwargs: object
) -> MinHashStage:
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage

    class MappedMinHashStage(MinHashStage):
        def _read_file_group(self, task: FileGroupTask) -> cudf.DataFrame:
            return read_mapped(self, task)

    if input_mode != "native":
        from curator_pretrain.stages.s02_curation.minhash_loading import staged_minhash

        return staged_minhash(input_mode, batch_bytes, task_window, kwargs)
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
