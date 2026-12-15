# SPDX-License-Identifier: Apache-2.0
"""Frozen-prefix GPU DF using native scalar-key shuffle reductions."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import cudf
    from nemo_curator.backends.base import WorkerMetadata

    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot
    from curator_pretrain.core.contracts import ArtifactRef

import pyarrow as pa
import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.resources import Resources
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.tasks import FileGroupTask

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s02_curation.gpu_decontamination.bloom import DeviceBloom
from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings
from curator_pretrain.stages.s02_curation.gpu_decontamination.features import DeviceFeatures
from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import bounded_tables, initialize


@dataclass
class DFDropFiles:
    sources: dict[str, list[tuple[str, str]]]
    global_files: list[tuple[str, str]]

    def __contains__(self, source: str) -> bool:
        return source in self.sources

    def files(self, source: str) -> Iterator[str]:
        if source not in self.sources:
            msg = "Missing frozen source drop-set entry"
            raise ContractError(msg)
        for path, sha in self.sources[source] + self.global_files:
            if file_sha256(Path(path)) != sha:
                msg = "Frozen GPU DF asset changed"
                raise ContractError(msg)
            yield path

    def __getitem__(self, source: str) -> frozenset[int]:
        return frozenset(
            value
            for path in self.files(source)
            for batch in pq.ParquetFile(path).iter_batches(columns=["hash"])
            for value in batch["hash"].to_pylist()
        )

    def device_values(self, source: str) -> cudf.Series:
        import cudf

        values = [cudf.read_parquet(path, columns=["hash"])["hash"] for path in self.files(source)]
        return cudf.concat(values).drop_duplicates() if values else cudf.Series([], dtype="uint64")


def _document_hashes(feature_table, bloom, reduction):
    """Union (document, feature) pairs before they count towards either DF threshold."""
    import cudf

    levels = {}
    for block in feature_table.blocks(index_mode=True):
        pairs = block[bloom.contains(block["hash"].values)][["record", "hash"]].drop_duplicates()
        if not len(pairs):
            continue
        level = 0
        while level in levels:
            pairs = cudf.concat([levels.pop(level), pairs], ignore_index=True).drop_duplicates()
            if reduction == "linear":
                break
            level += 1
        levels[level] = pairs
    if not levels:
        return None
    if len(levels) == 1:
        return next(iter(levels.values()))
    return cudf.concat(list(levels.values()), ignore_index=True).drop_duplicates()


@dataclass
class DFSampleStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    policy: dict
    bloom_path: str
    bloom_sha256: str
    output_folder: str
    name: str = "marin_cuda_df_samples"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))

    def __post_init__(self) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        self.resources = Resources(cpus=self.settings.worker_cpus, gpus=1)

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        initialize(self.settings, Path(self.output_folder).parent.parent.parent / "scratch" / "cuda-cache")
        if file_sha256(Path(self.bloom_path)) != self.bloom_sha256:
            msg = "DF Bloom differs from the frozen asset"
            raise ContractError(msg)
        self.bloom = DeviceBloom.from_bytes(
            pq.ParquetFile(self.bloom_path).read(columns=["payload"])["payload"][0].as_py()
        )

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        import cupy as cp
        import numpy as np

        meta = task._metadata
        source, ordinal = meta["source"], meta["ordinal"]
        if file_sha256(Path(task.data[0])) != meta["sha256"]:
            msg = "Normalized DF sample file changed"
            raise ContractError(msg)
        remaining = meta["rows"]
        counts, samples, local_docs, global_docs = [], [], 0, 0
        folder = Path(self.output_folder) / digest(task.data)
        folder.mkdir(parents=True, exist_ok=False)
        for batch in ParquetReaderStage.iter_file_batches(
            task.data[0], fields=["text", "trace_record_id"], batch_size=self.settings.df_reader_rows
        ):
            if not remaining:
                break
            table = (pa.Table.from_batches([batch]) if isinstance(batch, pa.RecordBatch) else batch).slice(
                0, remaining
            )
            remaining -= len(table)
            for part in bounded_tables(table, self.settings.batch_bytes):
                local = np.arange(ordinal, ordinal + len(part)) < self.policy["common_features"]["source_sample_docs"]
                nonempty = np.asarray(pa.compute.binary_length(part["text"]).combine_chunks()) > 0
                local_docs += int((local & nonempty).sum())
                global_docs += int(nonempty.sum())
                plan = pa.table(
                    {
                        "source_id": [source] * len(part),
                        "trace_record_id": part["trace_record_id"],
                        "sample_order": np.arange(ordinal, ordinal + len(part)),
                        "sample_kind": ["local_and_global" if v else "global" for v in local],
                        "counted_nonempty": nonempty,
                    }
                )
                evidence = folder / f"samples-{len(samples):06d}.parquet"
                pq.write_table(plan, evidence, compression="zstd")
                samples.append(str(evidence))
                feature_table = DeviceFeatures(part["text"], self.settings)
                unique = _document_hashes(feature_table, self.bloom, self.settings.df_reduction)
                if unique is not None:
                    unique["local_df"] = cp.asarray(local, dtype=cp.int64)[unique["record"].values]
                    unique["global_df_contribution"] = 1
                    partial = (
                        unique.groupby("hash").agg({"local_df": "sum", "global_df_contribution": "sum"}).reset_index()
                    )
                    partial["source"] = source
                    path = folder / f"counts-{len(counts):06d}.parquet"
                    partial.to_parquet(path, index=False)
                    counts.append(str(path))
                ordinal += len(part)
        if remaining:
            msg = "Frozen normalized DF sample range is incomplete"
            raise ContractError(msg)
        return FileGroupTask(
            data=counts,
            dataset_name="df_counts",
            _metadata={
                "source": source,
                "local_documents": local_docs,
                "global_documents": global_docs,
                "sample_files": samples,
            },
        )


@dataclass
class DFThresholdStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    policy: dict
    denominators: dict
    output_folder: str
    global_pass: bool = False
    name: str = "marin_cuda_df_thresholds"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))

    def __post_init__(self) -> None:
        self.settings = GPUSettings(**self.policy["gpu"])
        self.resources = Resources(cpus=self.settings.worker_cpus, gpus=1)

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        initialize(self.settings, Path(self.output_folder).parent.parent.parent / "scratch" / "cuda-cache")

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def process(self, task: FileGroupTask) -> FileGroupTask:
        import cudf
        import cupy as cp

        frame = cudf.read_parquet(task.data)
        folder = Path(self.output_folder) / digest(task.data)
        folder.mkdir(parents=True, exist_ok=False)
        local_files = {}
        if self.global_pass:
            keep = (frame["global_df"] >= self.policy["common_features"]["global_common_min_abs"]) & (
                frame["source_df"] >= self.policy["common_features"]["global_common_min_sources"]
            )
            frame["global_drop"] = keep
            drops = folder / "global-drop.parquet"
            frame[keep][["hash"]].to_parquet(drops, index=False)
            data = [str(drops)]
        else:
            denoms = cudf.DataFrame([{"source": key, **value} for key, value in self.denominators.items()])
            frame = frame.merge(denoms, on="source", how="left")
            if frame["local_documents"].isna().any():
                msg = "GPU DF reduction produced an unplanned source"
                raise ContractError(msg)
            frame["local_threshold"] = cp.maximum(
                self.policy["common_features"]["source_common_min_abs"],
                cp.floor(frame["local_documents"].values * self.policy["common_features"]["source_common_fraction"]),
            ).astype(cp.int64)
            frame["local_drop"] = frame["local_df"] >= frame["local_threshold"]
            for source in frame["source"].unique().to_arrow().to_pylist():
                path = folder / f"{digest(source)}-local.parquet"
                frame[(frame["source"] == source) & frame["local_drop"]][["hash"]].to_parquet(path, index=False)
                local_files[source] = [(str(path), file_sha256(path))]
            contribution = folder / "source-contributions.parquet"
            frame[["hash", "global_df_contribution"]].to_parquet(contribution, index=False)
            data = [str(contribution)]
        evidence = folder / "df-evidence.parquet"
        frame.to_parquet(evidence, index=False)
        return FileGroupTask(
            dataset_name=task.dataset_name,
            data=data,
            _metadata={"local_files": local_files, "evidence": [str(evidence)]},
        )


def build_df(
    store: ArtifactStore,
    references: tuple[ArtifactRef, ...],
    bloom_path: Path,
    policy: dict,
    snapshot: Snapshot,
    *,
    executor=None,
    shuffle_pool_bytes: int = 0,
) -> DFDropFiles:
    from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
    from nemo_curator.pipeline import Pipeline
    from nemo_curator.stages.deduplication.shuffle_utils.aggregation import GroupByAggregation

    folder = snapshot.work / "df-assets"
    folder.mkdir()
    tasks, sources, ranges = [], {}, []
    limit = policy["common_features"]["global_sample_docs"]
    for ref in references:
        source = store.verify(ref)["metadata"]["source_id"]
        sources[source] = {"local_documents": 0, "global_documents": 0}
        ordinal = 0
        for path in sorted((store.root / ref.relative_path / "data").glob("*.parquet")):
            count = min(pq.ParquetFile(path).metadata.num_rows, limit - ordinal)
            if count:
                meta = {
                    "source": source,
                    "ordinal": ordinal,
                    "rows": count,
                    "normalized_artifact_id": ref.artifact_id,
                    "sha256": file_sha256(path),
                }
                tasks.append(FileGroupTask(dataset_name=source, data=[str(path)], _metadata=meta))
                ranges.append({**meta, "path": str(path)})
            ordinal += count
            if ordinal == limit:
                break
    pq.write_table(
        pa.Table.from_pylist(
            ranges,
            schema=pa.schema(
                [
                    ("source", pa.string()),
                    ("ordinal", pa.int64()),
                    ("rows", pa.int64()),
                    ("normalized_artifact_id", pa.string()),
                    ("sha256", pa.string()),
                    ("path", pa.string()),
                ]
            ),
        ),
        folder / "sample-plan.parquet",
    )
    if executor is None:
        executor = RayActorPoolExecutor()

    def run(name: str, stage: ProcessingStage, inputs: list[FileGroupTask]) -> list[FileGroupTask]:
        return Pipeline(name=name, stages=[stage]).run(executor=executor, initial_tasks=inputs) or []

    partial = (
        run(
            "marin_gpu_df_samples",
            DFSampleStage(policy, str(bloom_path), file_sha256(bloom_path), str(folder / "samples")),
            tasks,
        )
        if tasks
        else []
    )
    for task in partial:
        meta = task._metadata
        for key in ("local_documents", "global_documents"):
            sources[meta["source"]][key] += meta[key]
        for path in meta["sample_files"]:
            snapshot.import_parquet("attributes", Path(path), file_sha256(Path(path)))
    counts = [task for task in partial if task.data]
    settings = policy["gpu"]
    kwargs = {"total_nparts": settings["shuffle_partitions"]} if settings["shuffle_partitions"] else {}
    if shuffle_pool_bytes:
        kwargs["rmm_pool_size"] = shuffle_pool_bytes
    grouped = (
        run(
            "marin_gpu_source_df",
            GroupByAggregation(
                groupby=["source", "hash"],
                aggregations={
                    "local_df": ("local_df", "sum"),
                    "global_df_contribution": ("global_df_contribution", "sum"),
                },
                output_path=str(folder / "source-shuffle"),
                **kwargs,
            ),
            counts,
        )
        if counts
        else []
    )
    thresholded = (
        run("marin_gpu_source_drop", DFThresholdStage(policy, sources, str(folder / "source-thresholds")), grouped)
        if grouped
        else []
    )
    drops = DFDropFiles({source: [] for source in sources}, [])
    for task in thresholded:
        for source, paths in task._metadata["local_files"].items():
            drops.sources[source].extend(paths)
    global_counts = (
        run(
            "marin_gpu_global_df",
            GroupByAggregation(
                groupby=["hash"],
                aggregations={
                    "global_df": ("global_df_contribution", "sum"),
                    "source_df": ("global_df_contribution", "size"),
                },
                output_path=str(folder / "global-shuffle"),
                **kwargs,
            ),
            thresholded,
        )
        if thresholded
        else []
    )
    final = (
        run(
            "marin_gpu_global_drop",
            DFThresholdStage(policy, sources, str(folder / "global-thresholds"), global_pass=True),
            global_counts,
        )
        if global_counts
        else []
    )
    for task in [*thresholded, *final]:
        for path in task._metadata["evidence"]:
            snapshot.import_parquet("attributes", Path(path), file_sha256(Path(path)))
    for task in final:
        drops.global_files.extend((path, file_sha256(Path(path))) for path in task.data)
    denoms = pa.Table.from_pylist([{"source_id": source, **value} for source, value in sources.items()])
    pq.write_table(denoms, folder / "denominators.parquet")
    snapshot.import_parquet(
        "attributes", folder / "denominators.parquet", file_sha256(folder / "denominators.parquet")
    )
    return drops
