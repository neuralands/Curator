# SPDX-License-Identifier: Apache-2.0
"""Private L2 file scheduling using the unmodified core label writer per target.

The coordinator writes the same ordered index and uses the original output row-group size.
"""

import multiprocessing as mp
import os
import shutil
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import nullcontext

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core import file_labels as labels
from curator_pretrain.core.artifacts import CHANNELS
from curator_pretrain.core.contracts import ContractError, canonical_json
from curator_pretrain.infra.artifact_io import io_parameters

from .write import _init


def _one(folder, stage, rel, metadata, artifact_id, batch_rows, proof=None, target=None):
    from curator_pretrain.core.artifacts import file_sha256

    path = labels._confined(folder, rel)
    from curator_pretrain.infra.sealed_files import _identity

    before = path.stat()
    if target is None:
        with pq.ParquetFile(path) as parquet:
            digest = proof[1] if proof is not None and _identity(proof[0]) == _identity(before) else file_sha256(path)
            target = labels._Target(rel, digest, before.st_size, parquet.metadata.num_rows)
    schema, batches, mode = labels._projection(
        folder, target, batch_rows=batch_rows, logical=bool(metadata.get("logical_contract"))
    )
    relative = labels.label_path(rel)
    dest = labels._confined(folder, relative)
    dest.parent.mkdir(parents=True, exist_ok=True)
    schema = schema.with_metadata(
        {labels.CONTEXT_KEY: canonical_json(labels._context(target, metadata, artifact_id, mode))}
    )
    with dest.open("xb") as output, pq.ParquetWriter(output, schema, compression="zstd") as writer:
        count = labels._write_label_groups(writer, batches, batch_rows)
    if _identity(path.stat()) != _identity(before):
        raise ContractError("Label target changed during projection")
    return {
        "target_path": rel,
        "target_sha256": target.sha256,
        "target_bytes": target.size,
        "target_rows": target.rows,
        "storage": target.storage,
        "labels_path": relative,
        "labels_sha256": file_sha256(dest),
        "labels_rows": count,
        "mode": mode,
    }


class LabelPipeline:
    """Each adopted closed shard schedules native per-file projection immediately."""

    def __init__(self, snapshot, metadata, pool, transfer, workers=8):
        self.folder = snapshot.work
        self.metadata = metadata
        self.artifact_id = snapshot.application.artifact_id
        self.snapshot = snapshot
        self.batch_rows = io_parameters(snapshot)["parquet_batch_rows"]
        self.pool = pool
        self.transfer = transfer
        self.pending = deque()
        self.seen = set()
        self.rows = []
        self.workers = workers
        metadata["file_label_schema_version"] = labels.SCHEMA

    def _collect(self):
        row = self.pending.popleft().result()
        self.rows.append(row)
        self.transfer.start([self.folder / row["labels_path"]])

    def submit(self, paths):
        paths = [p for p in paths if p.relative_to(self.folder).as_posix() not in self.seen]
        if paths:
            self.transfer.start(paths)
        for path in paths:
            relative = path.relative_to(self.folder).as_posix()
            self.seen.add(relative)
            if len(self.pending) >= 2 * self.workers:
                self._collect()
            self.pending.append(
                self.pool.submit(
                    _one,
                    self.folder,
                    None,
                    relative,
                    self.metadata,
                    self.artifact_id,
                    max(self.batch_rows, 256),
                    self.snapshot._written_digests.get(path),
                )
            )

    def finish(self):
        self.submit(
            path for channel in sorted(CHANNELS) for path in sorted((self.folder / channel).rglob("*.parquet"))
        )
        while self.pending:
            self._collect()
        schema = labels.INDEX_SCHEMA.with_metadata(
            {labels.CONTEXT_KEY: canonical_json({"schema_version": labels.SCHEMA, "artifact_id": self.artifact_id})}
        )
        ordered = sorted(self.rows, key=lambda row: row["target_path"])
        if len(ordered) != len(self.seen):
            raise ContractError("Incomplete label coverage")
        with (
            (self.folder / labels.INDEX).open("xb") as stream,
            pq.ParquetWriter(stream, schema, compression="zstd") as index,
        ):
            for offset in range(0, len(ordered), self.batch_rows):
                index.write_table(pa.Table.from_pylist(ordered[offset : offset + self.batch_rows], schema=schema))
        self.transfer.start([self.folder / labels.INDEX])
        return {
            name: {"bytes": size, "sha256": digest}
            for row in ordered
            for name, size, digest in [
                (row["target_path"], row["target_bytes"], row["target_sha256"]),
                (row["labels_path"], (self.folder / row["labels_path"]).stat().st_size, row["labels_sha256"]),
            ]
        }


def write_labels(folder, metadata, artifact_id, *, batch_rows, workers=8):
    if (
        metadata.get("level") != "L2"
        or metadata.get("diagnostic_only") is not True
        or metadata.get("decontamination_backend")
    ):
        raise ContractError("This per-file scheduler is restricted to private L2 diagnostic corpus labels")
    if type(batch_rows) is not int or batch_rows < 1:
        raise ContractError("Invalid file label batch rows")
    workers = min(workers, max(1, len(os.sched_getaffinity(0)) - 2))
    stage = folder / ".label_staging"
    stage.mkdir(mode=0o700)
    schema = labels.INDEX_SCHEMA.with_metadata(
        {labels.CONTEXT_KEY: canonical_json({"schema_version": labels.SCHEMA, "artifact_id": artifact_id})}
    )
    paths = (path for channel in sorted(CHANNELS) for path in sorted((folder / channel).rglob("*.parquet")))
    ready = deque()
    buffered = []
    with (
        labels._confined(folder, labels.INDEX).open("xb") as output,
        pq.ParquetWriter(output, schema, compression="zstd") as index,
        ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init) as pool,
    ):

        def adopt(future):
            row = future.result()
            buffered.append(row)
            if len(buffered) >= batch_rows:
                index.write_table(pa.Table.from_pylist(buffered, schema=schema))
                buffered.clear()

        for i, path in enumerate(paths):
            if len(ready) == workers:
                adopt(ready.popleft())
            rel = path.relative_to(folder).as_posix()
            ready.append(pool.submit(_one, folder, stage / f"{i:08d}", rel, metadata, artifact_id, batch_rows))
        while ready:
            adopt(ready.popleft())
        if buffered:
            index.write_table(pa.Table.from_pylist(buffered, schema=schema))
    stage.rmdir()


def write(snapshot, metadata):
    metadata["file_label_schema_version"] = labels.SCHEMA
    write_labels(
        snapshot.work,
        metadata,
        snapshot.application.artifact_id,
        batch_rows=io_parameters(snapshot)["parquet_batch_rows"],
    )


def _verify_digest(folder, item):
    from curator_pretrain.core.artifacts import file_sha256

    path = labels._confined(folder, item["path"])
    if path.stat().st_size != item["bytes"] or file_sha256(path) != item["sha256"]:
        raise ContractError("Independent output file digest mismatch")


def audit_target(folder, target, item, manifest, verified):
    metadata = manifest["metadata"]
    artifact_id = manifest["artifact_id"]
    schema, batches, mode = labels._projection(folder, target, logical=bool(metadata.get("logical_contract")))
    rel = labels.label_path(target.relative)
    facts = verified.get(rel)
    expected = {
        "target_path": target.relative,
        "target_sha256": target.sha256,
        "target_bytes": target.size,
        "target_rows": target.rows,
        "storage": target.storage,
        "labels_path": rel,
        "labels_sha256": facts.get("sha256") if facts else None,
        "labels_rows": facts.get("rows") if facts else None,
        "mode": mode,
    }
    if item != expected or facts is None:
        raise ContractError("File-label index does not exactly cover the actual ordered data files")
    with pq.ParquetFile(labels._confined(folder, rel)) as file:
        if (
            not schema.equals(file.schema_arrow.remove_metadata())
            or (file.schema_arrow.metadata or {}).get(labels.CONTEXT_KEY)
            != canonical_json(labels._context(target, metadata, artifact_id, mode))
            or not labels._equal_batches(batches, file.iter_batches(batch_size=1024, use_threads=False))
        ):
            raise ContractError("Per-file labels differ from their actual file, artifact, row IDs or label values")


def audit(snapshot, metadata, inventory, *, pool=None, workers: int | None = None):
    """Independently hash all sealed files and run the original label validator per file.

    The original global ordered index schema and exact sidecar coverage are validated first;
    only the independent per-target projection checks are scheduled in parallel.
    """
    from concurrent.futures import ThreadPoolExecutor

    folder = snapshot.work
    artifact_id = snapshot.application.artifact_id
    if metadata.get("level") != "L2" or metadata.get("diagnostic_only") is not True:
        raise ContractError("Parallel audit is restricted to the private L2 rehearsal")
    if metadata.get("file_label_schema_version") != labels.SCHEMA:
        raise ContractError("Missing current file-label schema")
    workers = workers or min(11, max(1, len(os.sched_getaffinity(0)) - 1))
    with ThreadPoolExecutor(max_workers=min(4, workers)) as digest_pool:
        pending = deque()
        for item in inventory:
            if len(pending) >= workers:
                pending.popleft().result()
            pending.append(digest_pool.submit(_verify_digest, folder, item))
        while pending:
            pending.popleft().result()
    verified = {item["path"]: item for item in inventory}
    manifest = {"metadata": metadata, "artifact_id": artifact_id}
    expected_paths = set()
    stage = folder / ".label_audit_staging"
    stage.mkdir(mode=0o700)
    try:
        with pq.ParquetFile(labels._confined(folder, labels.INDEX)) as index:
            schema = index.schema_arrow
            header = {"schema_version": labels.SCHEMA, "artifact_id": artifact_id}
            if not labels.INDEX_SCHEMA.equals(schema.remove_metadata()) or (schema.metadata or {}).get(
                labels.CONTEXT_KEY
            ) != canonical_json(header):
                raise ContractError("File-label index has the wrong schema or header")
            rows = (
                row for batch in index.iter_batches(batch_size=1024, use_threads=False) for row in batch.to_pylist()
            )
            pending = deque()
            with (
                nullcontext(pool)
                if pool is not None
                else ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init)
            ) as pool:
                for i, target in enumerate(labels._targets(folder, metadata, verified)):
                    row = next(rows, None)
                    relative = labels.label_path(target.relative)
                    if (
                        not row
                        or row["target_path"] != target.relative
                        or row["labels_path"] != relative
                        or relative in expected_paths
                    ):
                        raise ContractError("File-label index has missing, unordered, or duplicate targets")
                    expected_paths.add(relative)
                    subset = {name: verified[name] for name in (target.relative, relative)}
                    if len(pending) >= workers:
                        pending.popleft().result()
                    pending.append(pool.submit(audit_target, folder, target, row, manifest, subset))
                if next(rows, None) is not None:
                    raise ContractError("Unexpected file-label index entries")
                while pending:
                    pending.popleft().result()
        actual = {p.relative_to(folder).as_posix() for p in (folder / labels.DIRECTORY).rglob("*") if p.is_file()}
        if actual != expected_paths:
            raise ContractError("Missing or unexpected per-file label sidecars")
    finally:
        shutil.rmtree(stage)
