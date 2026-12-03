# SPDX-License-Identifier: Apache-2.0
"""Marin kernels inside NeMo's native dedup stages and distributed workflows."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
from nemo_curator.pipeline import Pipeline
from nemo_curator.stages.deduplication.exact.workflow import ExactDeduplicationWorkflow
from nemo_curator.stages.deduplication.fuzzy.lsh.lsh import LSHActor
from nemo_curator.stages.deduplication.fuzzy.lsh.stage import LSHStage
from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage
from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR
from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
from nemo_curator.tasks import DocumentBatch, FileGroupTask

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s02_curation.dedup import (
    MinHashParams,
    _check_native,
    arrow_text_prefix,
    canonical_source_order,
    lsh_band_keys,
    normalized_source_order,
)

if TYPE_CHECKING:
    import cudf
    from nemo_curator.backends.base import WorkerMetadata


class MarinMinHashProcessor:
    def __init__(self, params: MinHashParams):
        import dupekit

        _check_native(dupekit)
        self.params = params

    def compute_minhashes(self, text_series: cudf.Series) -> cudf.Series:
        import cudf
        import dupekit

        texts = arrow_text_prefix(text_series.to_arrow(), self.params.text_cap_chars)
        batch = pa.RecordBatch.from_arrays([texts], names=["text"])
        result = dupekit.transform(
            batch,
            [
                dupekit.Transformation.CleanText(input_col="text", output_col="clean"),
                dupekit.Transformation.MinHash(
                    input_col="clean",
                    output_col="signature",
                    num_perms=self.params.num_perms,
                    ngram_size=self.params.ngram_size,
                    seed=self.params.seed,
                ),
            ],
        )
        return cudf.Series.from_arrow(result["signature"])


class MarinMinHashStage(MinHashStage):
    """Keep NeMo IO/lifecycle; only replace its non-equivalent hash kernel."""

    def __init__(self, output_path: str, params: MinHashParams):
        self.marin_params = params
        super().__init__(
            output_path=output_path,
            char_ngrams=params.ngram_size,
            num_hashes=params.num_perms,
            seed=params.seed,
            use_64bit_hash=True,
            normalize_text=False,
            pool=False,
        )

    def setup(self, _worker_metadata: WorkerMetadata | None = None) -> None:
        self.id_generator = None
        self.minhash_processor = MarinMinHashProcessor(self.marin_params)


class MarinLSHActor(LSHActor):
    """Retain NeMo shuffling/grouping and use Marin's native band hashes."""

    def minhash_to_bands(
        self, minhash_df: cudf.DataFrame | None, band_range: tuple[int, int]
    ) -> cudf.DataFrame | None:
        import cudf
        import dupekit

        if minhash_df is None or len(minhash_df) == 0:
            return None
        if not getattr(self, "_marin_checked", False):
            _check_native(dupekit)
            self._marin_checked = True
        signatures = minhash_df[self.minhash_field].to_arrow()
        batch = pa.RecordBatch.from_arrays([signatures], names=["signature"])
        buckets = dupekit.transform(
            batch,
            [
                dupekit.Transformation.MinHashLSH(
                    input_col="signature",
                    output_col="buckets",
                    num_bands=self.num_bands,
                )
            ],
        )["buckets"]
        from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_LSH_BUCKET_FIELD

        frames = []
        for band in range(*band_range):
            frame = minhash_df[[self.id_field]].copy()
            keys = cudf.Series.from_arrow(lsh_band_keys(buckets, band))
            keys.index = frame.index
            frame[CURATOR_LSH_BUCKET_FIELD] = keys
            frames.append(frame)
        return cudf.concat(frames, ignore_index=True)


@dataclass
class MarinLSHStage(LSHStage):
    actor_class = MarinLSHActor


def _read_tasks(tasks: list[FileGroupTask]) -> list[dict[str, Any]]:
    paths = [path for task in tasks for path in task.data]
    return [row for path in paths for row in pq.ParquetFile(path).read().to_pylist()]


def _verify_signatures(tasks: list[FileGroupTask] | None, expected_count: int, params: MinHashParams) -> None:
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_DEFAULT_MINHASH_FIELD

    seen = set()
    for task in tasks or []:
        for path in task.data:
            for batch in pq.ParquetFile(path).iter_batches(
                batch_size=1024, columns=[CURATOR_DEDUP_ID_STR, CURATOR_DEFAULT_MINHASH_FIELD]
            ):
                ids = batch[CURATOR_DEDUP_ID_STR].to_pylist()
                signature = batch[CURATOR_DEFAULT_MINHASH_FIELD]
                if (
                    not pa.types.is_list(signature.type)
                    or signature.type.value_type != pa.uint64()
                    or signature.null_count
                    or signature.flatten().null_count
                    or pc.any(pc.not_equal(pc.list_value_length(signature), params.num_perms)).as_py()
                    or len(set(ids)) != len(ids)
                    or seen & set(ids)
                ):
                    msg = "NeMo MinHash must emit complete uint64 signatures and unique document IDs"
                    raise ContractError(msg)
                seen.update(ids)
    if seen != set(range(expected_count)):
        msg = "NeMo MinHash omitted input documents; an incomplete job cannot become singleton candidates"
        raise ContractError(msg)


def _edge_vertices(tasks: list[FileGroupTask]) -> set[int]:
    vertices = set()
    for task in tasks:
        for path in task.data:
            for batch in pq.ParquetFile(path).iter_batches(
                columns=[f"{CURATOR_DEDUP_ID_STR}_x", f"{CURATOR_DEDUP_ID_STR}_y"]
            ):
                for column in batch.columns:
                    vertices.update(column.to_pylist())
    return vertices


def _input(
    rows: list[dict[str, Any]], folder: Path, *, normalized_order: bool = False
) -> tuple[list[dict[str, Any]], FileGroupTask]:
    ordered = sorted(rows, key=normalized_source_order if normalized_order else canonical_source_order)
    path = folder / "ranked-input.parquet"
    table = pa.table(
        {
            CURATOR_DEDUP_ID_STR: pa.array(range(len(ordered)), type=pa.int64()),
            "text": pa.array([row["text"] for row in ordered], type=pa.string()),
            "trace_content_hash": pa.array([row["trace_content_hash"] for row in ordered], type=pa.string()),
            "trace_record_id": pa.array([row["trace_record_id"] for row in ordered], type=pa.string()),
        }
    )
    if path.exists():
        raise FileExistsError(path)
    ParquetWriter(path=str(folder), mode="ignore").write_data(
        DocumentBatch(data=table, dataset_name="marin_dedup_input"),
        str(path),
    )
    return ordered, FileGroupTask(data=[str(path)], dataset_name="marin_dedup_input")


def exact_attributes(
    rows: list[dict[str, Any]], folder: Path, *, normalized_order: bool = False
) -> list[dict[str, Any]]:
    if not rows:
        return []
    folder.mkdir(parents=True, exist_ok=False)
    ordered, task = _input(rows, folder, normalized_order=normalized_order)
    result = ExactDeduplicationWorkflow(
        output_path=str(folder),
        assign_id=False,
        id_field=CURATOR_DEDUP_ID_STR,
        precomputed_hash_field="trace_content_hash",
        order_fields=[CURATOR_DEDUP_ID_STR],
    ).run(initial_tasks=[task])
    excluded = [row[CURATOR_DEDUP_ID_STR] for row in _read_tasks(result.pipeline_tasks["identification"])]
    if len(set(excluded)) != len(excluded) or not set(excluded) <= set(range(len(ordered))):
        msg = "NeMo exact removal IDs are duplicated or outside the input mapping"
        raise ContractError(msg)
    removals = set(excluded)
    representatives = {}
    for index, row in enumerate(ordered):
        if index not in removals:
            if row["trace_content_hash"] in representatives:
                msg = "NeMo exact grouping retained multiple representatives for one content hash"
                raise ContractError(msg)
            representatives[row["trace_content_hash"]] = row["trace_record_id"]
    if set(representatives) != {row["trace_content_hash"] for row in ordered}:
        msg = "NeMo exact grouping removed every member of a duplicate group"
        raise ContractError(msg)
    return [
        {
            "trace_record_id": row["trace_record_id"],
            "exact_duplicate": index in removals,
            "exact_group": row["trace_content_hash"],
            "exact_representative_record_id": representatives[row["trace_content_hash"]],
        }
        for index, row in enumerate(ordered)
    ]


def candidate_attributes(rows: list[dict[str, Any]], folder: Path, params: MinHashParams) -> list[dict[str, Any]]:
    from nemo_curator.stages.deduplication.fuzzy.buckets_to_edges import BucketsToEdgesStage
    from nemo_curator.stages.deduplication.fuzzy.connected_components import ConnectedComponentsStage

    if not rows:
        return []
    folder.mkdir(parents=True, exist_ok=False)
    ordered, task = _input(rows, folder)
    executor = RayActorPoolExecutor()
    signatures = Pipeline(
        name="marin_minhash",
        stages=[
            ParquetReaderStage(allow_empty=True),
            MarinMinHashStage(str(folder), params),
        ],
    ).run(executor=executor, initial_tasks=[task])
    _verify_signatures(signatures, len(ordered), params)
    lsh_stage = MarinLSHStage(
        num_bands=params.num_bands,
        minhashes_per_band=params.num_perms // params.num_bands,
        output_path=str(folder),
        bands_per_iteration=min(5, params.num_bands),
    )
    buckets = Pipeline(
        name="marin_lsh",
        stages=[lsh_stage],
    ).run(executor=executor, initial_tasks=signatures)
    if {Path(path).parent.resolve() for task in buckets or [] for path in task.data} != {
        Path(path).resolve() for path in lsh_stage.output_paths
    }:
        msg = "NeMo LSH did not return every planned band iteration"
        raise ContractError(msg)
    edges = (
        Pipeline(name="marin_bucket_edges", stages=[BucketsToEdgesStage(output_path=str(folder))]).run(
            executor=executor,
            initial_tasks=buckets,
        )
        if buckets
        else []
    )
    if len(edges or []) != len(buckets or []):
        msg = "Every LSH partition needs its corresponding edge output"
        raise ContractError(msg)
    nonempty_edges = [
        task for task in (edges or []) if any(pq.ParquetFile(path).metadata.num_rows for path in task.data)
    ]
    components = (
        Pipeline(name="marin_connected_components", stages=[ConnectedComponentsStage(output_path=str(folder))]).run(
            executor=executor,
            initial_tasks=nonempty_edges,
        )
        if nonempty_edges
        else []
    )
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_FUZZY_DUPLICATE_GROUP_FIELD

    labels = {}
    for value in _read_tasks(components or []):
        index = value[CURATOR_DEDUP_ID_STR]
        if index not in range(len(ordered)) or index in labels:
            msg = "NeMo connected-components mapping is not a unique subset of the input"
            raise ContractError(msg)
        labels[index] = value[CURATOR_FUZZY_DUPLICATE_GROUP_FIELD]
    if set(labels) != _edge_vertices(nonempty_edges):
        msg = "Connected components omitted edge vertices; failed work cannot be published as unique data"
        raise ContractError(msg)
    groups = {}
    for index, row in enumerate(ordered):
        key = ("cc", labels[index]) if index in labels else ("singleton", index)
        groups.setdefault(key, []).append(row["trace_record_id"])
    result = []
    for index, row in enumerate(ordered):
        key = ("cc", labels[index]) if index in labels else ("singleton", index)
        members = groups[key]
        result.append(
            {
                "trace_record_id": row["trace_record_id"],
                "dup_cluster_id": min(members),
                "candidate_cluster_size": len(members),
                "text_truncated": len(row["text"]) > params.text_cap_chars,
                "compared_prefix_chars": min(len(row["text"]), params.text_cap_chars),
                "cc_converged": True,
                "cc_backend": "nemo_cugraph",
            }
        )
    return result
