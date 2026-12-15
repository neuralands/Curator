# SPDX-License-Identifier: Apache-2.0
"""Native GPU candidate generation and keep-one selection with traced occurrences."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s02_curation.file_detection import (
    EXACT_SCHEMA,
    _component_proof,
    _signature_proof,
    _vertex_proof,
    task_rows,
)
from curator_pretrain.stages.s02_curation.native_inputs import minhash_stage
from curator_pretrain.stages.s02_curation.native_policy import NativeMinHashParams

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    import cudf
    from nemo_curator.stages.base import ProcessingStage
    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.stages.s02_curation.file_detection import DetectionIndex

NATIVE_SCHEMA = pa.schema(
    [
        *EXACT_SCHEMA,
        ("dup_cluster_id", pa.string()),
        ("candidate_cluster_size", pa.int64()),
        ("fuzzy_duplicate", pa.bool_()),
        ("dup_representative_record_id", pa.string()),
        ("dup_representative_source", pa.string()),
        ("fuzzy_retained_by_profile", pa.bool_()),
        ("dedup_implementation", pa.string()),
    ]
)


DOMAIN_FUZZY_SCHEMA = pa.schema([f for f in NATIVE_SCHEMA if not f.name.startswith("exact_")])


def native_fuzzy(
    index: DetectionIndex,
    policy: dict,
    *,
    target_bytes: int,
    shard_rows: int,
    input_mode: str = "native",
    batch_bytes: int = 0,
    task_window: int = 1,
    shuffle_pool_bytes: int = 0,
) -> dict:
    from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
    from nemo_curator.pipeline import Pipeline
    from nemo_curator.stages.deduplication.fuzzy.buckets_to_edges import BucketsToEdgesStage
    from nemo_curator.stages.deduplication.fuzzy.connected_components import ConnectedComponentsStage
    from nemo_curator.stages.deduplication.fuzzy.identify_duplicates import IdentifyDuplicatesStage
    from nemo_curator.stages.deduplication.fuzzy.lsh.stage import LSHStage
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    class PriorityDuplicates(IdentifyDuplicatesStage):
        """Apply frozen source/occurrence priority before native keep-first."""

        def _get_removal_ids(self, frame: cudf.DataFrame) -> cudf.DataFrame:
            return super()._get_removal_ids(frame.sort_values(self.document_id_field))

    params = NativeMinHashParams(**policy["minhash"])
    tasks = index.native_input_tasks(target_bytes=target_bytes, shard_rows=shard_rows)
    for table in ("signatures", "vertices"):
        index.db.execute(f"CREATE TABLE {table} (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    index.db.execute("CREATE TABLE components (numeric_id INTEGER PRIMARY KEY, label TEXT NOT NULL) WITHOUT ROWID")
    folder = index.folder / "native-fuzzy"
    executor = RayActorPoolExecutor()

    def run(name: str, stages: list[ProcessingStage], inputs: list[FileGroupTask]) -> list[FileGroupTask]:
        return Pipeline(name=name, stages=stages).run(executor=executor, initial_tasks=inputs) or []

    signatures = (
        run(
            "nemo_native_minhash",
            [
                minhash_stage(
                    input_mode=input_mode,
                    batch_bytes=batch_bytes,
                    task_window=task_window,
                    output_path=str(folder),
                    char_ngrams=params.char_ngrams,
                    num_hashes=params.num_perms,
                    seed=params.seed,
                    use_64bit_hash=params.use_64_bit_hash,
                    normalize_text=params.normalize_text,
                    pool=False,
                ),
            ],
            tasks,
        )
        if tasks
        else []
    )
    _signature_proof(index, signatures, params)
    buckets = []
    if tasks:
        lsh = LSHStage(
            output_path=str(folder),
            num_bands=params.num_bands,
            minhashes_per_band=params.minhashes_per_band,
            bands_per_iteration=params.bands_per_iteration,
            rmm_pool_size=shuffle_pool_bytes or "auto",
        )
        buckets = run("nemo_native_lsh", [lsh], signatures)
        if {Path(path).parent.resolve() for task in buckets for path in task.data} != {
            Path(path).resolve() for path in lsh.output_paths
        }:
            msg = "Native LSH omitted a planned band iteration"
            raise ContractError(msg)
    edges = run("nemo_native_edges", [BucketsToEdgesStage(output_path=str(folder))], buckets) if buckets else []
    if len(edges) != len(buckets):
        msg = "Every native LSH partition requires a completed edge result"
        raise ContractError(msg)
    nonempty = [task for task in edges if any(pq.ParquetFile(p).metadata.num_rows for p in task.data)]
    _vertex_proof(index, nonempty)
    components = (
        run("nemo_native_components", [ConnectedComponentsStage(output_path=str(folder))], nonempty)
        if nonempty
        else []
    )
    _component_proof(index, components)
    index.db.execute("CREATE TABLE fuzzy_excluded (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    if components:
        keep_one = PriorityDuplicates(output_path=str(folder), rmm_pool_size=shuffle_pool_bytes or "auto")
        removed = run("nemo_native_keep_one", [keep_one], components)
        index.db.executemany(
            "INSERT INTO fuzzy_excluded VALUES (?)",
            ((row[CURATOR_DEDUP_ID_STR],) for row in task_rows(removed)),
        )
    _fuzzy_selection_proof(index)
    metrics = [
        item._metadata["minhash_input_metrics"] for item in signatures if "minhash_input_metrics" in item._metadata
    ]
    return {
        "input_mode": input_mode,
        "logical_tasks": len(tasks),
        "signature_outputs": len(signatures),
        "decoded_bytes": sum(v["decoded_bytes"] for v in metrics),
        "read_worker_seconds": sum(v["read_s"] for v in metrics),
        "consumer_wait_seconds": sum(v["wait_s"] for v in metrics),
        "max_tasks_combined": max((v["combined_tasks"] for v in metrics), default=0),
        "compute_groups": len({v["work_group_id"] for v in metrics}),
    }


def _fuzzy_selection_proof(index: DetectionIndex) -> None:
    if index.db.execute(
        "SELECT 1 FROM fuzzy_excluded e LEFT JOIN components c USING(numeric_id) WHERE c.numeric_id IS NULL LIMIT 1"
    ).fetchone():
        msg = "Native fuzzy removal invented an occurrence"
        raise ContractError(msg)
    index.db.execute(
        "CREATE TABLE grouped AS SELECT d.numeric_id,coalesce('cc:'||c.label,'single:'||d.numeric_id) AS cluster_key FROM documents d LEFT JOIN components c USING(numeric_id)"
    )
    index.db.execute("CREATE INDEX grouped_key ON grouped(cluster_key,numeric_id)")
    if index.db.execute(
        "SELECT cluster_key FROM grouped LEFT JOIN fuzzy_excluded USING(numeric_id) GROUP BY cluster_key HAVING SUM(fuzzy_excluded.numeric_id IS NULL)!=1 LIMIT 1"
    ).fetchone():
        msg = "Native fuzzy removal must retain one representative per component"
        raise ContractError(msg)
    if index.db.execute(
        "SELECT 1 FROM (SELECT min(numeric_id) AS expected FROM grouped GROUP BY cluster_key) p JOIN fuzzy_excluded e ON p.expected=e.numeric_id LIMIT 1"
    ).fetchone():
        msg = "Native Fuzzy did not retain the frozen first-priority representative"
        raise ContractError(msg)
    index.quota()


def native_attributes(index: DetectionIndex, keep_fuzzy: Callable[[dict], bool], *, fuzzy_only: bool = False) -> None:
    """Project native decisions to the complete frozen cohort; do not recompare text."""
    index.db.execute(
        "CREATE TABLE fuzzy_winners AS SELECT cluster_key,min(g.numeric_id) AS representative,count(*) AS size FROM grouped g GROUP BY cluster_key"
    )
    exact_columns = "NULL,NULL" if fuzzy_only else "e.numeric_id,r.identity"
    exact_table = (
        ""
        if fuzzy_only
        else """JOIN winners ew ON d.hash=ew.hash
        JOIN documents r ON ew.representative=r.numeric_id
        LEFT JOIN excluded e ON d.numeric_id=e.numeric_id"""
    )
    query = f"""SELECT d.numeric_id,d.identity,d.hash,{exact_columns},g.cluster_key,w.size,
        f.numeric_id,fr.identity,fr.source,d.body
        FROM documents d {exact_table}
        JOIN grouped g ON g.numeric_id=d.numeric_id
        JOIN fuzzy_winners w USING(cluster_key)
        JOIN documents fr ON fr.numeric_id=w.representative
        LEFT JOIN fuzzy_excluded f ON f.numeric_id=d.numeric_id ORDER BY d.numeric_id"""

    def rows() -> Iterator[dict]:
        for (
            native_id,
            identity,
            fingerprint,
            exact,
            representative,
            _native_cluster,
            count,
            fuzzy,
            fuzzy_rep,
            source,
            body,
        ) in index.db.execute(query):
            exempt = keep_fuzzy(json.loads(body))
            reason = (
                "exact_duplicate"
                if exact is not None
                else (
                    "fuzzy_retained_by_profile"
                    if fuzzy is not None and exempt
                    else "fuzzy_duplicate"
                    if fuzzy is not None
                    else "not_marked_duplicate"
                )
            )
            yield {
                "trace_record_id": identity,
                "trace_native_dedup_id": native_id,
                **(
                    {}
                    if fuzzy_only
                    else {
                        "exact_group": fingerprint,
                        "exact_duplicate": exact is not None,
                        "exact_representative_record_id": representative,
                    }
                ),
                "dup_cluster_id": "native:" + fuzzy_rep,
                "candidate_cluster_size": count,
                "fuzzy_duplicate": fuzzy is not None,
                "dup_representative_record_id": fuzzy_rep,
                "dup_representative_source": source,
                "fuzzy_retained_by_profile": exempt,
                "trace_clean_keep": reason not in {"exact_duplicate", "fuzzy_duplicate"},
                "trace_selection_reason": reason,
                "dedup_implementation": "nemo_native_md5_minhash_cc_v1",
            }

    index.add_attributes(rows())
    index.quota()
