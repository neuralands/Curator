# SPDX-License-Identifier: Apache-2.0
"""Stream document partitions with disk-backed identity checks and bounded writers."""

from __future__ import annotations

import sqlite3
import tempfile
from collections import Counter, OrderedDict
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import ArtifactStore, table_from_rows, validate_tracing_columns
from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef, ContractError, digest, file_sha256, new_id
from curator_pretrain.core.handoffs import (
    publish_control,
    read_control,
    require_corpus,
    row_fingerprint,
    source_view_metadata,
)
from curator_pretrain.infra.artifact_io import io_parameters
from curator_pretrain.stages.common.documents import (
    _check_schema,
    _data_shards,
    _declared_inputs,
    _record_bound,
    _references,
    _require,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import TracebackType

    from curator_pretrain.core.artifacts import Snapshot


class RecordIdentityIndex:
    """Use a bounded SQLite page cache instead of retaining every record ID in Python."""

    def __init__(
        self, directory: Path, maximum: int | None = None, *, track_views: bool = False, cache_kib: int | None = None
    ):
        self.directory = directory
        self.maximum = maximum
        self.count = 0
        self.track_views = track_views
        self._source_counts: Counter[str] = Counter()
        self.cache_kib = cache_kib if cache_kib is not None else io_parameters()["sqlite_cache_kib"]
        _require(
            type(self.cache_kib) is int and self.cache_kib > 0 and type(track_views) is bool,
            "Identity index cache must use positive KiB and track_views must be boolean",
        )
        _require(
            maximum is None or (type(maximum) is int and maximum > 0),
            "Identity index maximum must be positive or omitted",
        )
        self._temporary: tempfile.TemporaryDirectory[str] | None = None
        self._connection: sqlite3.Connection | None = None

    def __enter__(self) -> Self:
        self._temporary = tempfile.TemporaryDirectory(prefix="record-index-", dir=self.directory)
        self._connection = sqlite3.connect(Path(self._temporary.name) / "identities.sqlite")
        # This scratch index is discarded on failure; only the artifact transaction is published.
        self._connection.execute("PRAGMA journal_mode=OFF")
        self._connection.execute("PRAGMA synchronous=OFF")
        self._connection.execute("PRAGMA temp_store=FILE")
        self._connection.execute(f"PRAGMA cache_size=-{self.cache_kib}")
        self._connection.execute("PRAGMA mmap_size=0")
        self._connection.execute(
            "CREATE TABLE identities (record_id TEXT PRIMARY KEY, source_id TEXT, row_hash TEXT) WITHOUT ROWID"
        )
        return self

    def add(self, batch: pa.RecordBatch) -> list[str]:
        validate_tracing_columns(pa.Table.from_batches([batch]).select(sorted(PROTECTED_COLUMNS)))
        identities = batch["trace_record_id"].to_pylist()
        if self.maximum is not None and self.count + len(identities) > self.maximum:
            msg = "Documents exceed the configured workflow coordinator record limit"
            raise ContractError(msg)
        _require(self._connection is not None, "Record identity index is not open")
        try:
            rows = (
                ((row["trace_record_id"], row["trace_source_id"], row_fingerprint(row)) for row in batch.to_pylist())
                if self.track_views
                else ((identity, None, None) for identity in identities)
            )
            self._connection.executemany("INSERT INTO identities VALUES (?,?,?)", rows)
        except sqlite3.IntegrityError as exc:
            msg = "Document record IDs must be unique across all input shards"
            raise ContractError(msg) from exc
        self.count += len(identities)
        if self.track_views:
            self._source_counts.update(batch["trace_source_id"].to_pylist())
        return identities

    def verify_view(self, source_id: str, rows: dict[str, dict]) -> None:
        _require(
            self.track_views and self._connection is not None,
            "Source-view verification needs a live full-record index",
        )
        count = self._source_counts[source_id]
        _require(len(rows) == count, "A source view must cover its complete source cohort")
        for identity, row in rows.items():
            expected = self._connection.execute(
                "SELECT row_hash FROM identities WHERE record_id=? AND source_id=?", (identity, source_id)
            ).fetchone()
            _require(expected == (row_fingerprint(row),), "A source view changed its parent record")

    def __exit__(
        self, _exc_type: type[BaseException] | None, _exc: BaseException | None, _traceback: TracebackType | None
    ) -> None:
        if self._connection is not None:
            self._connection.close()
        if self._temporary is not None:
            self._temporary.cleanup()


class _TableWriter:
    def __init__(self, folder: Path, schema: pa.Schema):
        self.path = folder / f"{new_id('partition')}.parquet"
        self.schema = schema
        self.writer = pq.ParquetWriter(self.path, schema, compression="zstd")
        self.rows = 0

    def write(self, batch: pa.RecordBatch) -> None:
        self.writer.write_batch(batch)
        self.rows += batch.num_rows

    def close(self) -> None:
        self.writer.close()


class LineageWriter:
    """Write lineage batches into bounded shards without keeping a document-ID collection."""

    def __init__(self, snapshot: Snapshot, parent: ArtifactRef, *, shard_rows: int | None = None):
        self.snapshot, self.parent = snapshot, parent
        self.settings = io_parameters(snapshot)
        self.shard_rows = self.settings["partition_shard_rows"] if shard_rows is None else shard_rows
        _require(type(self.shard_rows) is int and self.shard_rows > 0, "Lineage shards need a positive row target")
        self._temporary: tempfile.TemporaryDirectory[str] | None = None
        self._writer: _TableWriter | None = None

    def __enter__(self) -> Self:
        self._temporary = tempfile.TemporaryDirectory(prefix="lineage-writer-", dir=self.snapshot.work.parent)
        return self

    def _finish(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self.snapshot.import_parquet("lineage", self._writer.path, file_sha256(self._writer.path))
            self._writer.path.unlink()
            self._writer = None

    def write(self, identities: list[str]) -> None:
        if not identities:
            return
        table = table_from_rows(
            [
                {
                    "input_artifact_id": self.parent.artifact_id,
                    "input_manifest_sha256": self.parent.manifest_sha256,
                    "input_record_id": identity,
                    "output_artifact_id": self.snapshot.application.artifact_id,
                    "output_record_id": identity,
                    "output_role": "data",
                    "application_id": self.snapshot.application.application_id,
                    "relation": "derived_from",
                }
                for identity in identities
            ]
        )
        for batch in table.to_batches(max_chunksize=self.settings["parquet_batch_rows"]):
            if self._writer is None:
                _require(self._temporary is not None, "Lineage writer is not open")
                self._writer = _TableWriter(Path(self._temporary.name), table.schema)
            self._writer.write(batch)
            if self._writer.rows >= self.shard_rows:
                self._finish()

    def __exit__(
        self, exc_type: type[BaseException] | None, _exc: BaseException | None, _traceback: TracebackType | None
    ) -> None:
        try:
            if exc_type is None:
                self._finish()
            elif self._writer is not None:
                self._writer.close()
        finally:
            if self._temporary is not None:
                self._temporary.cleanup()


class _VerifiedParentStore(ArtifactStore):
    """A private, sequential child-creation scope, never installed on the shared store."""

    def __init__(
        self,
        store: ArtifactStore,
        parent: ArtifactRef,
        manifest: dict[str, Any],
        view_index: RecordIdentityIndex | None = None,
    ):
        super().__init__(store.root, create=False)
        self.verification_metrics = store.verification_metrics
        self._verification_lock = store._verification_lock
        self.parent: ArtifactRef | None = parent
        self.manifest = manifest
        self.view_index = view_index

    def verify(self, ref: ArtifactRef) -> dict[str, Any]:
        if ref == self.parent:
            return self.manifest
        return super().verify(ref)

    def _validate_source_view(self, parent: ArtifactRef, source_id: str, rows: dict[str, dict]) -> None:
        _require(
            parent == self.parent and self.view_index is not None, "Source-view index is not bound to this parent"
        )
        self.view_index.verify_view(source_id, rows)


@contextmanager
def _verified_parent(
    store: ArtifactStore, parent: ArtifactRef, manifest: dict[str, Any], view_index: RecordIdentityIndex | None = None
) -> Iterator[ArtifactStore]:
    scoped = _VerifiedParentStore(store, parent, manifest, view_index)
    try:
        yield scoped
    finally:
        scoped.parent = None
        scoped.manifest = {}
        scoped.view_index = None


class _SourceWriters:
    def __init__(  # noqa: PLR0913
        self,
        snapshot: Snapshot,
        parent: ArtifactRef,
        sources: tuple[dict[str, Any], ...],
        store: ArtifactStore,
        shard_rows: int,
        maximum_open: int,
    ):
        self.snapshot, self.parent, self.store = snapshot, parent, store
        self.shard_rows, self.maximum_open = shard_rows, maximum_open
        self.sources: dict[str, dict[str, Any]] = {
            source["source_id"]: {"records": 0, "artifact": None, "revision": source["revision"]} for source in sources
        }
        self.children: dict[str, Snapshot] = {}
        self._writers: OrderedDict[str, tuple[_TableWriter, _TableWriter]] = OrderedDict()
        self._temporary: tempfile.TemporaryDirectory[str] | None = None

    def __enter__(self) -> Self:
        self._temporary = tempfile.TemporaryDirectory(prefix="source-writers-", dir=self.snapshot.work.parent)
        return self

    def _child(self, source_id: str) -> Snapshot:
        if source_id not in self.children:
            app = self.snapshot.application
            operation = f"source_partition:{app.application_id}:{self.snapshot.attempt_id}:{digest(source_id)}"
            child = self.store.new_application(
                app.pipeline_run_id,
                operation,
                {
                    "source_id": source_id,
                    "revision": self.sources[source_id]["revision"],
                    "partition_artifact_id": app.artifact_id,
                },
                (self.parent,),
            )
            self.children[source_id] = self.store.start_attempt(child)
        return self.children[source_id]

    def _finish(self, source_id: str) -> None:
        writers = self._writers.pop(source_id)
        child = self.children[source_id]
        for writer in writers:
            writer.close()
        for channel, writer in zip(("data", "lineage"), writers, strict=True):
            child.import_parquet(channel, writer.path, file_sha256(writer.path))
            writer.path.unlink()

    def write(self, source_id: str, batch: pa.RecordBatch) -> None:
        _require(source_id in self.sources, "Curated documents contain an undeclared source ID")
        if "trace_source_revision" in batch.schema.names:
            column = batch["trace_source_revision"]
            value_type = column.type.value_type if pa.types.is_dictionary(column.type) else column.type
            revision = self.sources[source_id]["revision"]
            _require(
                (pa.types.is_string(value_type) or pa.types.is_large_string(value_type))
                and (
                    (revision is None and column.null_count == batch.num_rows)
                    or (revision is not None and column.null_count == 0 and pc.all(pc.equal(column, revision)).as_py())
                ),
                "Document source revision differs from the declared source revision",
            )
        child = self._child(source_id)
        lineage = table_from_rows(
            [
                {
                    "input_artifact_id": self.parent.artifact_id,
                    "input_manifest_sha256": self.parent.manifest_sha256,
                    "input_record_id": identity,
                    "output_artifact_id": child.application.artifact_id,
                    "output_record_id": identity,
                    "output_role": "data",
                    "application_id": child.application.application_id,
                    "relation": "derived_from",
                }
                for identity in batch["trace_record_id"].to_pylist()
            ]
        )
        writers = self._writers.get(source_id)
        if writers is not None and not writers[0].schema.equals(batch.schema, check_metadata=True):
            self._finish(source_id)
            writers = None
        if writers is None:
            if len(self._writers) >= self.maximum_open:
                self._finish(next(iter(self._writers)))
            _require(self._temporary is not None, "Source writers are not open")
            folder = Path(self._temporary.name)
            writers = self._writers[source_id] = (
                _TableWriter(folder, batch.schema),
                _TableWriter(folder, lineage.schema),
            )
        self._writers.move_to_end(source_id)
        writers[0].write(batch)
        writers[1].write(lineage.to_batches()[0])
        self.sources[source_id]["records"] += batch.num_rows
        if writers[0].rows >= self.shard_rows:
            self._finish(source_id)

    def __exit__(
        self, exc_type: type[BaseException] | None, _exc: BaseException | None, _traceback: TracebackType | None
    ) -> None:
        try:
            if exc_type is None:
                for source_id in list(self._writers):
                    self._finish(source_id)
        finally:
            for writers in self._writers.values():
                for writer in writers:
                    writer.close()
            if self._temporary is not None:
                self._temporary.cleanup()


def _sources(sources: tuple[dict[str, Any], ...]) -> dict[str, str]:
    _require(
        bool(sources)
        and all(
            isinstance(source, dict)
            and isinstance(source.get("source_id"), str)
            and bool(source["source_id"])
            and (source.get("revision") is None or (isinstance(source["revision"], str) and bool(source["revision"])))
            for source in sources
        ),
        "Source partitions require nonempty source IDs and revisions",
    )
    result = {source["source_id"]: source["revision"] for source in sources}
    _require(len(result) == len(sources), "Source partitions require distinct source IDs")
    return result


def partition_sources(
    snapshot: Snapshot,
    parent: ArtifactRef,
    sources: tuple[dict[str, Any], ...],
    *,
    shard_rows: int | None = None,
    maximum_open_writers: int | None = None,
) -> dict[str, Any]:
    """Decode the corpus once and atomically publish references to independent source artifacts."""
    _declared_inputs(snapshot, (parent,))
    _sources(sources)
    settings = io_parameters(snapshot)
    shard_rows = settings["partition_shard_rows"] if shard_rows is None else shard_rows
    maximum_open_writers = settings["maximum_open_writers"] if maximum_open_writers is None else maximum_open_writers
    _require(
        type(shard_rows) is int and shard_rows > 0 and type(maximum_open_writers) is int and maximum_open_writers > 0,
        "Partition shard sizes and writer capacity must be positive integers",
    )
    manifest = snapshot.store.verify(parent)
    evidence = require_corpus(snapshot.store, parent, minimum_level="L1")
    _require(
        evidence.get("representation", "text") == "text",
        "Source partitioning requires a current untokenized corpus and preserves its level",
    )
    maximum = _record_bound(snapshot)
    with (
        RecordIdentityIndex(
            snapshot.work.parent, maximum, track_views=True, cache_kib=settings["sqlite_cache_kib"]
        ) as identities,
        _verified_parent(snapshot.store, parent, manifest, identities) as scoped,
    ):
        with _SourceWriters(snapshot, parent, sources, scoped, shard_rows, maximum_open_writers) as writers:
            for path, _ in _data_shards(snapshot.store, parent):
                parquet = pq.ParquetFile(path)
                _check_schema(parquet)
                for batch in parquet.iter_batches(batch_size=settings["parquet_batch_rows"]):
                    identities.add(batch)
                    _require(batch["text"].null_count == 0, "Document text must be non-null")
                    groups: dict[str, list[int]] = {}
                    for index, source in enumerate(batch["trace_source_id"].to_pylist()):
                        groups.setdefault(source, []).append(index)
                    for source, indices in groups.items():
                        writers.write(source, batch.take(pa.array(indices, type=pa.int32())))
            total = identities.count
            _require(
                total == manifest["counts"].get("data", 0), "Source partition count differs from its sealed input"
            )
        # No child is sealed until every input row has passed the global checks.
        snapshot.store.verify(parent)
        for source_id, child in writers.children.items():
            metadata = {
                **source_view_metadata(scoped, parent, source_id),
                "workflow_kind": "documents",
                "source_id": source_id,
                "source_revision": writers.sources[source_id]["revision"],
                "records": writers.sources[source_id]["records"],
                "partition_artifact_id": snapshot.application.artifact_id,
                "partition_application_id": snapshot.application.application_id,
                "partition_attempt_id": snapshot.attempt_id,
                "coordinator_record_limit": maximum,
                "identity_index": "sqlite",
                "eligible_for_training": False,
                "artifact_io": {
                    **settings,
                    "partition_shard_rows": shard_rows,
                    "maximum_open_writers": maximum_open_writers,
                },
            }
            writers.sources[source_id]["artifact"] = child.commit(metadata).to_dict()
    snapshot.store.verify(parent)
    result = {
        "workflow_kind": "source_partitions",
        "parent_artifact": parent.to_dict(),
        "records": total,
        "sources": writers.sources,
        "coordinator_record_limit": maximum,
        "identity_index": "sqlite",
        "eligible_for_training": False,
    }
    return publish_control(snapshot, result)


def verify_source_partitions(
    store: ArtifactStore,
    ref: ArtifactRef,
    sources: tuple[dict[str, Any], ...],
    parent: ArtifactRef,
) -> dict[str, ArtifactRef | None]:
    """Validate the complete index and its child references on both cache hits and resume."""
    expected = _sources(sources)
    manifest = store.verify(ref)
    metadata = read_control(store, ref)
    index = metadata
    _require(
        metadata == index
        and metadata.get("workflow_kind") == "source_partitions"
        and metadata.get("eligible_for_training") is False
        and metadata.get("parent_artifact") == parent.to_dict()
        and parent in _references(manifest["inputs"]),
        "Source partition index must bind its exact sealed parent",
    )
    entries = metadata.get("sources")
    _require(isinstance(entries, dict) and set(entries) == set(expected), "Source partition index is incomplete")
    parent_manifest = store.verify(parent)
    evidence = require_corpus(store, parent, minimum_level="L1")
    result: dict[str, ArtifactRef | None] = {}
    seen: set[ArtifactRef] = set()
    total = 0
    for source_id, revision in expected.items():
        entry = entries[source_id]
        _require(
            isinstance(entry, dict)
            and entry.get("revision") == revision
            and type(entry.get("records")) is int
            and entry["records"] >= 0,
            "Source partition revision or count is invalid",
        )
        count = entry["records"]
        total += count
        if count == 0:
            _require(entry.get("artifact") is None, "Empty sources must not reference document artifacts")
            result[source_id] = None
            continue
        child_ref = _references([entry.get("artifact")])[0]
        _require(child_ref not in seen, "Each source requires its own document artifact")
        seen.add(child_ref)
        child = store.verify(child_ref)
        required = {
            "workflow_kind": "documents",
            "source_id": source_id,
            "source_revision": revision,
            "records": count,
            "partition_artifact_id": ref.artifact_id,
            "partition_application_id": manifest["application_id"],
            "partition_attempt_id": manifest["attempt_id"],
            "level": evidence["level"],
            "processing_role": "corpus_view",
            "view_parent_artifact_id": parent.artifact_id,
            "eligible_for_training": False,
        }
        _require(
            all(child["metadata"].get(key) == value for key, value in required.items())
            and _references(child["inputs"]) == (parent,)
            and child["counts"].get("data") == count
            and child["counts"].get("lineage") == count,
            "Source partition child is not bound to its source, parent and partition attempt",
        )
        _data_shards(store, child_ref)
        result[source_id] = child_ref
    _require(
        total == metadata.get("records") == parent_manifest["counts"].get("data", 0),
        "Source partition totals do not match their sealed parent",
    )
    store.verify(ref)
    store.verify(parent)
    return result
