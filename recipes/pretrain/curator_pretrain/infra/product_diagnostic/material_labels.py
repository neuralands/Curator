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

from .file_labels import _one, audit_target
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


_active = None


class MaterialPool:
    def __init__(self):
        self.pool = ProcessPoolExecutor(max_workers=6, mp_context=mp.get_context("spawn"), initializer=_init)
        self.credits = threading.Semaphore(3)
        self.workers = 3
        self.lock = threading.Lock()

    def expand(self, log):
        with self.lock:
            if self.workers == 3:
                self.workers = 6
                self.credits.release(3)
                log.event("p0_global_material_pool_expanded", workers=6)

    def submit(self, fn, *args):
        self.credits.acquire()
        try:
            future = self.pool.submit(fn, *args)
        except BaseException:
            self.credits.release()
            raise
        future.add_done_callback(lambda _: self.credits.release())
        return future


def feed_drained(log):
    if _active is not None:
        _active.expand(log)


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
        raise ContractError("Unreadable or malformed Eval feature receipt") from exc
    if not isinstance(entries, list) or any(not isinstance(item, str) or not item for item in entries):
        raise ContractError("Eval feature receipt must list relative shard paths")
    root = labels._confined(folder, "df-assets/index").resolve(strict=True)
    targets = set()
    for item in entries:
        rel = Path(item)
        if rel.is_absolute() or not rel.parts or ".." in rel.parts:
            raise ContractError("Eval feature path is outside index")
        relative = (Path("df-assets/index") / rel).as_posix()
        shard = labels._confined(folder, relative)
        if not shard.is_file() or not shard.resolve(strict=True).is_relative_to(root):
            raise ContractError("Missing or unconfined Eval feature shard")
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


def validate(folder, manifest, verified, pool, workers):
    metadata = manifest["metadata"]
    artifact = manifest["artifact_id"]
    expected_paths = set()
    pending = deque()
    with pq.ParquetFile(labels._confined(folder, labels.INDEX)) as index:
        header = {"schema_version": labels.SCHEMA, "artifact_id": artifact}
        if not labels.INDEX_SCHEMA.equals(index.schema_arrow.remove_metadata()) or (
            index.schema_arrow.metadata or {}
        ).get(labels.CONTEXT_KEY) != canonical_json(header):
            raise ContractError("File-label index belongs to a different artifact/version")
        rows = (row for batch in index.iter_batches(batch_size=1024, use_threads=False) for row in batch.to_pylist())
        try:
            for target in labels._targets(folder, metadata, verified):
                row = next(rows, None)
                rel = labels.label_path(target.relative)
                if row is None or rel in expected_paths:
                    raise ContractError("Missing or duplicate file-label target")
                expected_paths.add(rel)
                if len(pending) == workers:
                    pending.popleft().result()
                pending.append(pool.submit(audit_target, folder, target, row, manifest, {rel: verified.get(rel)}))
            if next(rows, None) is not None:
                raise ContractError("Unexpected file-label index entries")
            while pending:
                pending.popleft().result()
        finally:
            for future in pending:
                future.exception()
    actual = {p.relative_to(folder).as_posix() for p in (folder / labels.DIRECTORY).rglob("*") if p.is_file()}
    if actual != expected_paths:
        raise ContractError("Missing or unexpected per-file label sidecars")


def install():
    original_write = Snapshot._write_file_labels
    original_validate = labels.validate_file_labels
    original_inventory = Snapshot._inventory
    global _active
    pool = MaterialPool()
    _active = pool

    def scheduled_write(self, metadata):
        if not _selected(metadata):
            return original_write(self, metadata)
        return write(self, metadata, pool, pool.workers)

    def scheduled_validate(folder, manifest, verified, *, required):
        if (
            not _selected(manifest["metadata"])
            or manifest["metadata"].get("file_label_schema_version") != labels.SCHEMA
        ):
            return original_validate(folder, manifest, verified, required=required)
        return validate(folder, manifest, verified, pool, pool.workers)

    def scheduled_inventory(self, metadata):
        if not _selected(metadata):
            return original_inventory(self, metadata)
        from .inventory import inventory

        return inventory(self, metadata)

    Snapshot._write_file_labels = scheduled_write
    labels.validate_file_labels = scheduled_validate
    Snapshot._inventory = scheduled_inventory

    def close():
        global _active
        pool.pool.shutdown(wait=True, cancel_futures=True)
        _active = None
        Snapshot._write_file_labels = original_write
        labels.validate_file_labels = original_validate
        Snapshot._inventory = original_inventory

    return close
