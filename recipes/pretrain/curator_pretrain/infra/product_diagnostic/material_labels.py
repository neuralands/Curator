# SPDX-License-Identifier: Apache-2.0
"""Isolated, opt-in Global material label scheduling; native labels and index format remain authoritative."""

import json
import multiprocessing as mp
import threading
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core import file_labels as labels
from curator_pretrain.core.artifacts import Snapshot
from curator_pretrain.core.contracts import ContractError, canonical_json
from curator_pretrain.infra.artifact_io import io_parameters

from .file_labels import _one
from .write import _init

# Scope to independently produced Global evidence; use the existing projection and writer.
MATERIALS = {
    "index",
    "decisions",
    "ranges",
    "baseline_ranges",
    "probe_ranges",
    "global_exact",
    "fuzzy_candidates",
    "global_fuzzy",
    "mark_partition",
    "mark",
    "source_df",
    "global_df",
    "bloom",
}


def _selected(metadata):
    return metadata.get("material") in MATERIALS


class MaterialPool:
    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.pool = ProcessPoolExecutor(max_workers=limit, mp_context=mp.get_context("spawn"), initializer=_init)
        self.workers = min(3, limit)
        self.credits = threading.Semaphore(self.workers)
        self.lock = threading.Lock()

    def expand(self, log):
        with self.lock:
            if self.workers < self.limit:
                self.credits.release(self.limit - self.workers)
                self.workers = self.limit
                log.event("p0_global_material_pool_expanded", workers=self.workers)

    def close(self) -> None:
        self.pool.shutdown(wait=True, cancel_futures=True)

    def submit(self, fn, *args):
        self.credits.acquire()
        try:
            future = self.pool.submit(fn, *args)
        except BaseException:
            self.credits.release()
            raise
        future.add_done_callback(lambda _: self.credits.release())
        return future


def index_feature_targets(folder, metadata):
    """Use only features explicitly named by the sealed CUDA index receipt."""
    if metadata.get("material") != "index" or metadata.get("decontamination_backend") != "cuda":
        return frozenset()
    raw = folder / "df-assets/index/index-files.json"
    if not raw.exists() and not raw.is_symlink():
        return frozenset()
    receipt = labels._confined(folder, "df-assets/index/index-files.json")
    try:
        entries = json.loads(receipt.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        msg = "Unreadable or malformed Eval feature receipt"
        raise ContractError(msg) from exc
    if not isinstance(entries, list) or any(not isinstance(item, str) or not item for item in entries):
        msg = "Eval feature receipt must list relative shard paths"
        raise ContractError(msg)
    root = labels._confined(folder, "df-assets/index").resolve(strict=True)
    targets = set()
    for item in entries:
        rel = Path(item)
        if rel.is_absolute() or not rel.parts or ".." in rel.parts:
            msg = "Eval feature path is outside index"
            raise ContractError(msg)
        relative = (Path("df-assets/index") / rel).as_posix()
        shard = labels._confined(folder, relative)
        if not shard.is_file() or not shard.resolve(strict=True).is_relative_to(root):
            msg = "Missing or unconfined Eval feature shard"
            raise ContractError(msg)
        targets.add(relative)
    return frozenset(targets)


def write(snapshot, metadata, pool, workers):
    metadata["file_label_schema_version"] = labels.SCHEMA
    folder = snapshot.work
    artifact = snapshot.application.artifact_id
    batch = io_parameters(snapshot)["parquet_batch_rows"]
    pending = deque()
    buffer = []
    schema = labels.INDEX_SCHEMA.with_metadata(
        {labels.CONTEXT_KEY: canonical_json({"schema_version": labels.SCHEMA, "artifact_id": artifact})}
    )
    # Narrow Global result tables use bounded read batches; the ordered index uses its original flush size.
    result_batch = (
        max(batch, 256)
        if metadata.get("material")
        in {
            "global_exact",
            "fuzzy_candidates",
            "global_fuzzy",
            "ranges",
            "baseline_ranges",
            "probe_ranges",
            "mark",
            "mark_partition",
            "decisions",
        }
        else batch
    )
    features = index_feature_targets(folder, metadata)
    with (
        labels._confined(folder, labels.INDEX).open("xb") as output,
        pq.ParquetWriter(output, schema, compression="zstd") as index,
    ):

        def consume():
            buffer.append(pending.popleft().result())
            if len(buffer) >= batch:
                index.write_table(pa.Table.from_pylist(buffer, schema=schema))
                buffer.clear()

        try:
            for target in labels._targets(folder, metadata):
                if len(pending) == workers:
                    consume()
                target_batch = max(batch, 256) if target.relative in features else result_batch
                pending.append(
                    pool.submit(_one, folder, None, target.relative, metadata, artifact, target_batch, None, target)
                )
            while pending:
                consume()
            if buffer:
                index.write_table(pa.Table.from_pylist(buffer, schema=schema))
        finally:
            for future in pending:
                future.exception()


class MaterialSnapshot(Snapshot):
    """Override only independent file scheduling. The store always runs its original label audit."""

    def __init__(self, attempt: Snapshot, pool: MaterialPool) -> None:
        super().__init__(attempt.store, attempt.application, attempt.attempt_id, attempt.work)
        self.pool = pool

    def _write_file_labels(self, metadata: dict) -> None:
        if _selected(metadata):
            return write(self, metadata, self.pool, self.pool.workers)
        return super()._write_file_labels(metadata)

    def _inventory(self, metadata: dict) -> list[dict]:
        if _selected(metadata):
            from .inventory import inventory

            return inventory(self, metadata, workers=self.pool.workers)
        return super()._inventory(metadata)
