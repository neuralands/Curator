# SPDX-License-Identifier: Apache-2.0
"""NeMo task boundaries for resident GPU decontamination kernels."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import cudf
    from nemo_curator.backends.base import WorkerMetadata

import pyarrow as pa
import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.resources import Resources
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s02_curation.gpu_decontamination.bloom import DeviceBloom
from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings, validate_backend
from curator_pretrain.stages.s02_curation.gpu_decontamination.features import DeviceFeatures


def bounded_tables(table: pa.Table, byte_limit: int) -> Iterator[pa.Table]:
    pending = [table]
    while pending:
        value = pending.pop()
        if value.nbytes <= byte_limit:
            yield value
        elif len(value) > 1:
            middle = len(value) // 2
            pending.extend((value.slice(middle), value.slice(0, middle)))
        else:
            msg = "One complete record exceeds the GPU byte budget; increase resources explicitly"
            raise ContractError(msg)


def initialize(settings: GPUSettings, cache_folder: Path) -> None:
    os.environ.setdefault("CUPY_CACHE_DIR", str(cache_folder))
    import cupy as cp
    import rmm
    from rmm.allocators.cupy import rmm_cupy_allocator

    if settings.rmm_pool_bytes is not None:
        rmm.mr.set_current_device_resource(
            rmm.mr.PoolMemoryResource(rmm.mr.CudaMemoryResource(), initial_pool_size=settings.rmm_pool_bytes)
        )
    cp.cuda.set_allocator(rmm_cupy_allocator)


@dataclass
class GPUDecontaminationStage(ProcessingStage[DocumentBatch, DocumentBatch]):
    bloom_path: str
    bloom_sha256: str
    policy: dict
    drops: object
    name: str = "marin_equivalent_cuda_decontamination"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))

    def __post_init__(self) -> None:
        validate_backend(self.policy)
        self.settings = GPUSettings(**self.policy["gpu"])
        self.resources = Resources(cpus=self.settings.worker_cpus, gpus=1)

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["text", "trace_source_id", "trace_record_id"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_decon_result", "trace_clean_keep", "trace_selection_reason"]

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        initialize(self.settings, Path(self.bloom_path).parent.parent.parent / "scratch" / "cuda-cache")
        if file_sha256(Path(self.bloom_path)) != self.bloom_sha256:
            msg = "Frozen GPU Bloom container changed"
            raise ContractError(msg)
        payload = pq.ParquetFile(self.bloom_path).read(columns=["payload"])["payload"][0].as_py()
        self.bloom = DeviceBloom.from_bytes(payload)
        self.drop_cache = {}
        from curator_pretrain.stages.s02_curation.gpu_decontamination.kernels import identity

        self.kernel_identity = identity()

    def _drop(self, source: str) -> cudf.Series:
        import cudf

        if source not in self.drops:
            msg = "Every marked source requires a frozen DF drop set"
            raise ContractError(msg)
        if source not in self.drop_cache:
            # Retain a single source working set; the Bloom stays resident.
            self.drop_cache.clear()
            self.drop_cache[source] = (
                self.drops.device_values(source)
                if hasattr(self.drops, "device_values")
                else cudf.Series(list(self.drops[source]), dtype="uint64")
            )
        return self.drop_cache[source]

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        from curator_pretrain.stages.s02_curation.gpu_decontamination.mark import mark_batch

        table = batch.to_pyarrow()
        import cupy as cp

        from curator_pretrain.stages.s02_curation.gpu_decontamination.features import FeatureBudgetError

        results = []
        stats = {"batches": 0, "allocation_splits": 0, "feature_splits": 0, "peak_input_bytes": 0}

        max_split_depth = 2

        def compute(part: pa.Table, depth: int) -> None:
            try:
                values = mark_batch(part, self.policy, self.settings, self.bloom, self._drop)
            except (cp.cuda.memory.OutOfMemoryError, FeatureBudgetError) as exc:
                if len(part) <= 1 or depth >= max_split_depth:
                    raise
                reason = "feature_splits" if isinstance(exc, FeatureBudgetError) else "allocation_splits"
            else:
                if len(values) != len(part):
                    message = "GPU Mark produced incomplete evidence"
                    raise ContractError(message)
                stats["batches"] += 1
                stats["peak_input_bytes"] = max(stats["peak_input_bytes"], part.nbytes)
                results.extend(values)
                return
            # Outside the except block so the failed device frame is released.
            stats[reason] += 1
            middle = len(part) // 2
            compute(part.slice(0, middle), depth + 1)
            compute(part.slice(middle), depth + 1)

        for part in bounded_tables(table.select(["text", "trace_source_id"]), self.settings.batch_bytes):
            compute(part, 0)
        result_array = pa.array(
            results,
            type=pa.struct(
                [
                    ("contaminated", pa.bool_()),
                    ("max_overlap", pa.float64()),
                    ("matched_hashes_uint64", pa.list_(pa.string())),
                ]
            ),
        )
        keep = [not value["contaminated"] for value in results]
        for name, values in (
            ("trace_decon_result", result_array),
            ("trace_clean_keep", pa.array(keep, type=pa.bool_())),
            (
                "trace_selection_reason",
                pa.array(["eval_feature_overlap" if not v else "no_eval_match" for v in keep], type=pa.string()),
            ),
        ):
            table = (
                table.set_column(table.schema.get_field_index(name), name, values)
                if name in table.column_names
                else table.append_column(name, values)
            )
        return DocumentBatch(
            data=table,
            dataset_name=batch.dataset_name,
            _metadata={**batch._metadata, "gpu_decontamination_kernel": self.kernel_identity, "mark_batches": stats},
            _stage_perf=batch._stage_perf,
        )


@dataclass
class GPUFeatureIndexStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    entry: dict
    policy: dict
    output_folder: str
    batch_rows: int = 1024
    name: str = "marin_equivalent_cuda_eval_features"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))

    def __post_init__(self) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        self.resources = Resources(cpus=self.settings.worker_cpus, gpus=1)

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        initialize(self.settings, Path(self.output_folder).parent.parent.parent / "scratch" / "cuda-cache")

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        import cudf

        folder = Path(self.output_folder)
        folder.mkdir(parents=True, exist_ok=True)
        paths = []
        for path in task.data:
            for batch in ParquetReaderStage.iter_file_batches(
                path, fields=[self.entry["text_field"], self.entry["record_id_field"]], batch_size=self.batch_rows
            ):
                for table in bounded_tables(
                    pa.Table.from_batches([batch]) if isinstance(batch, pa.RecordBatch) else batch,
                    self.settings.batch_bytes,
                ):
                    feature_table = DeviceFeatures(table[self.entry["text_field"]], self.settings)
                    unique = None
                    for block in feature_table.blocks(index_mode=True):
                        values = block[["record", "hash"]].drop_duplicates()
                        unique = values if unique is None else cudf.concat([unique, values]).drop_duplicates()
                    if unique is None:
                        unique = cudf.DataFrame(
                            {"record": cudf.Series([], dtype="int64"), "hash": cudf.Series([], dtype="uint64")}
                        )
                    present = set(unique["record"].to_arrow().to_pylist())
                    if self.entry["require_self_match"] and present != set(range(len(table))):
                        msg = "Required eval record has no GPU-indexable feature"
                        raise ContractError(msg)
                    if self.entry["require_self_match"]:
                        from curator_pretrain.stages.s02_curation.gpu_decontamination.mark import (
                            DeviceSelfMembership,
                            mark_batch,
                        )

                        reference = pa.table(
                            {"text": table[self.entry["text_field"]], "trace_source_id": ["eval_self"] * len(table)}
                        )
                        checked = mark_batch(
                            reference,
                            self.policy,
                            self.settings,
                            DeviceSelfMembership(unique),
                            lambda _source: cudf.Series([], dtype="uint64"),
                        )
                        if not all(value["contaminated"] for value in checked):
                            msg = "Required eval record does not self-match under the GPU evidence gates"
                            raise ContractError(msg)
                    identities = cudf.DataFrame.from_arrow(
                        pa.table(
                            {
                                "record": range(len(table)),
                                "eval_id": [str(v) for v in table[self.entry["record_id_field"]].to_pylist()],
                            }
                        )
                    )
                    values = unique.merge(identities, on="record", how="left")
                    values["target_id"] = self.entry["target_id"]
                    output = folder / f"{digest(task.data)}-{len(paths):06d}.parquet"
                    values[["hash", "target_id", "eval_id"]].to_parquet(output, index=False)
                    paths.append(str(output))
        return FileGroupTask(data=paths, dataset_name=task.dataset_name, _metadata=task._metadata)


@dataclass
class GPUBloomBuildStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    policy: dict
    output_path: str
    name: str = "marin_equivalent_cuda_bloom_build"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))

    def __post_init__(self) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        self.resources = Resources(cpus=self.settings.worker_cpus, gpus=1)

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        initialize(self.settings, Path(self.output_path).parent.parent.parent / "scratch" / "cuda-cache")

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        import cupy as cp

        bloom = DeviceBloom.create(self.policy["estimated_feature_count"], self.policy["false_positive_rate"])
        features = 0
        for path in task.data:
            for batch in pq.ParquetFile(path).iter_batches(
                columns=["hash"], batch_size=self.policy["gpu"]["feature_chunk_rows"]
            ):
                values = cp.asarray(batch["hash"].to_numpy(zero_copy_only=False))
                bloom.add(values)
                if not bool(cp.all(bloom.contains(values)).get()):
                    msg = "GPU Bloom build failed its insertion self-check"
                    raise ContractError(msg)
                features += len(values)
        if not features:
            msg = "Complete eval union emitted no GPU matchable features"
            raise ContractError(msg)
        path = Path(self.output_path)
        ParquetWriter(path=str(path.parent)).write_data(
            DocumentBatch(dataset_name=task.dataset_name, data=pa.table({"payload": [bloom.to_bytes()]})), str(path)
        )
        return FileGroupTask(
            dataset_name=task.dataset_name, data=[str(path)], _metadata={**task._metadata, "features": features}
        )
