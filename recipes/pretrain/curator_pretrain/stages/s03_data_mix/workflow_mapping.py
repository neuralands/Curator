# SPDX-License-Identifier: Apache-2.0
"""Bind retained domain assignments and Megatron document positions to a frozen Pool."""

from __future__ import annotations

import hashlib
import sqlite3
import sys
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ArtifactRef, ContractError, file_sha256
from curator_pretrain.core.handoffs import publish_control, read_control, require_corpus
from curator_pretrain.core.reports import DOMAIN_COUNT
from curator_pretrain.infra.artifact_io import io_parameters
from curator_pretrain.stages.s03_data_mix.workflow_index import read_domain_index

if TYPE_CHECKING:
    from collections.abc import Iterator

    from curator_pretrain.core.artifacts import Snapshot

_COLUMNS = [
    "trace_record_id",
    "domain_id",
    "trace_source_id",
    "trace_source_snapshot_id",
    "trace_source_revision",
    "document_artifact_id",
]
_DOMAIN_SCHEMA = pa.schema([(name, pa.string()) for name in _COLUMNS])
_INDEX_SCHEMA = pa.schema(
    [*_DOMAIN_SCHEMA, ("document_index", pa.int64()), ("token_start", pa.int64()), ("token_count", pa.int64())]
)


def _text_batches(path: Path, columns: list[str], *, batch_rows: int | None = None) -> Iterator[pa.RecordBatch]:
    if not path.is_file():
        msg = f"Missing document mapping input: {path.name}"
        raise ContractError(msg)
    parquet = pq.ParquetFile(path)
    schema = parquet.schema_arrow
    for name in columns:
        if schema.names.count(name) != 1:
            msg = f"Document mapping requires column {name} in {path.name}"
            raise ContractError(msg)
        dtype = schema.field(name).type
        if pa.types.is_dictionary(dtype):
            dtype = dtype.value_type
        if not (pa.types.is_string(dtype) or pa.types.is_large_string(dtype)):
            msg = f"Document mapping requires string column {name}"
            raise ContractError(msg)
    yield from parquet.iter_batches(columns=columns, batch_size=batch_rows or io_parameters()["mapping_batch_rows"])


@contextmanager
def _registry(snapshot: Snapshot) -> Iterator[sqlite3.Connection]:
    # Use an on-disk primary key for global membership and duplicate checks.
    with (
        TemporaryDirectory(prefix="document-registry-", dir=snapshot.work.parent) as scratch,
        closing(sqlite3.connect(Path(scratch) / "documents.sqlite")) as db,
    ):
        db.execute(
            "CREATE TABLE docs (id TEXT PRIMARY KEY NOT NULL CHECK(id <> ''), domain TEXT, "
            "source TEXT NOT NULL CHECK(source <> ''), snapshot TEXT NOT NULL CHECK(snapshot <> ''), "
            "revision TEXT, artifact TEXT NOT NULL) WITHOUT ROWID"
        )
        db.execute("ALTER TABLE docs ADD COLUMN token_hash TEXT")
        db.execute("ALTER TABLE docs ADD COLUMN expected_tokens INTEGER")
        db.execute("PRAGMA temp_store=FILE")
        db.execute(f"PRAGMA cache_size=-{io_parameters(snapshot)['sqlite_cache_kib']}")
        db.execute(
            "CREATE TEMP TABLE batch (id TEXT UNIQUE NOT NULL CHECK(id <> ''), "
            "domain TEXT NOT NULL CHECK(domain <> ''))"
        )
        try:
            yield db
        except sqlite3.IntegrityError as exc:
            msg = "Document mapping contains a duplicate, empty or null identity"
            raise ContractError(msg) from exc


def _consume(db: sqlite3.Connection, ids: list[str], domains: list[str]) -> pa.Table:
    db.execute("DELETE FROM batch")
    db.executemany("INSERT INTO batch VALUES (?, ?)", zip(ids, domains, strict=True))
    rows = db.execute(
        "SELECT b.id,b.domain,d.source,d.snapshot,d.revision,d.artifact "
        "FROM batch b JOIN docs d ON b.id=d.id WHERE d.domain IS NULL OR d.domain=b.domain "
        "ORDER BY b.rowid"
    ).fetchall()
    if len(rows) != len(ids):
        msg = "Unknown, repeated or wrong-domain trace_record_id in document mapping"
        raise ContractError(msg)
    db.execute("DELETE FROM docs WHERE id IN (SELECT id FROM batch)")
    return pa.Table.from_arrays(
        [pa.array([row[i] for row in rows], type=pa.string()) for i in range(len(_COLUMNS))], schema=_DOMAIN_SCHEMA
    )


def _load_pool_documents(db: sqlite3.Connection, snapshot: Snapshot, pool: ArtifactRef) -> None:
    from curator_pretrain.stages.common.documents import verify_pool

    verify_pool(snapshot.store, pool)
    for item in snapshot.store.verify(pool)["metadata"]["documents"]:
        ref = ArtifactRef(**item)
        meta = require_corpus(snapshot.store, ref)
        for shard in sorted((snapshot.store.root / ref.relative_path / "data").glob("*.parquet")):
            columns = ["trace_record_id", "trace_source_id", "trace_source_snapshot_id"]
            if "trace_source_revision" in pq.read_schema(shard).names:
                columns.append("trace_source_revision")
            for batch in _text_batches(shard, columns, batch_rows=io_parameters(snapshot)["mapping_batch_rows"]):
                data = batch.to_pydict()
                revisions = data.get("trace_source_revision", [meta.get("source_revision")] * batch.num_rows)
                db.executemany(
                    "INSERT INTO docs (id,domain,source,snapshot,revision,artifact) VALUES (?, NULL, ?, ?, ?, ?)",
                    zip(
                        data["trace_record_id"],
                        data["trace_source_id"],
                        data["trace_source_snapshot_id"],
                        revisions,
                        [ref.artifact_id] * batch.num_rows,
                        strict=True,
                    ),
                )
        snapshot.store.verify(ref)


def _declared_domains(metadata: dict, observed: set[str], pruned: int) -> list[str]:
    if len(observed) != DOMAIN_COUNT:
        msg = f"Domain assignment must retain exactly {DOMAIN_COUNT} domains"
        raise ContractError(msg)
    declared = metadata.get("pruned_documents", 0)
    if type(declared) is not int or declared != pruned:
        msg = f"Domain mapping omits {pruned} Pool documents; declare that exact pruned_documents count"
        raise ContractError(msg)
    domain_ids = sorted(observed)
    declared_domains = metadata.get("domain_ids", domain_ids)
    if not isinstance(declared_domains, list) or not all(isinstance(x, str) for x in declared_domains):
        msg = "domain_ids must list the retained domain names"
        raise ContractError(msg)
    if sorted(declared_domains) != domain_ids:
        msg = "Declared domain_ids differ from the retained assignments"
        raise ContractError(msg)
    return declared_domains


def publish_domain_map(
    metadata: dict, snapshot: Snapshot, pool: ArtifactRef, *, expected_domains: int | None = None
) -> None:
    """Join adapter-provided retained assignments to the canonical source identities before commit."""
    if pool not in snapshot.application.inputs or metadata.get("pool_artifact_id") != pool.artifact_id:
        msg = "Domain assignments must declare the exact frozen Pool as an input"
        raise ContractError(msg)
    if expected_domains not in {None, DOMAIN_COUNT}:
        msg = "The project domain taxonomy must contain exactly twenty domains"
        raise ContractError(msg)
    files = sorted((snapshot.work / "raw" / "assignments").glob("*.parquet"))
    if not files:
        msg = "domains must return raw/assignments/*.parquet with trace_record_id and domain_id"
        raise ContractError(msg)
    observed = set()
    retained_count = 0
    with TemporaryDirectory(prefix="domain-map-", dir=snapshot.work.parent) as temporary:
        target = Path(temporary) / "domain_documents.parquet"
        with _registry(snapshot) as db, pq.ParquetWriter(target, _DOMAIN_SCHEMA) as writer:
            _load_pool_documents(db, snapshot, pool)
            for path in files:
                for batch in _text_batches(
                    path, ["trace_record_id", "domain_id"], batch_rows=io_parameters(snapshot)["mapping_batch_rows"]
                ):
                    ids, domains = (column.to_pylist() for column in batch.columns)
                    writer.write_table(_consume(db, ids, domains))
                    observed.update(domains)
                    retained_count += len(ids)
            pruned = db.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
        output = snapshot.import_parquet("attributes", target, file_sha256(target))
    declared_domains = _declared_domains(metadata, observed, pruned)
    metadata.update(
        workflow_kind="domain_documents",
        domain_ids=declared_domains,
        document_map=output.relative_to(snapshot.work).as_posix(),
        mapped_documents=retained_count,
        pruned_documents=pruned,
    )
    for path in files:
        snapshot.import_parquet("attributes", path, file_sha256(path))
        path.unlink()
    (snapshot.work / "raw" / "assignments").rmdir()
    (snapshot.work / "raw").rmdir()
    metadata.update(publish_control(snapshot, metadata))


def _external_prefix(snapshot: Snapshot, domain: dict, cache_root: Path) -> Path:
    relative, inventory = domain.get("prefix"), domain.get("token_count")
    if (
        not isinstance(relative, str)
        or Path(relative).is_absolute()
        or Path(relative).as_posix() != relative
        or ".." in Path(relative).parts
    ):
        msg = "Domain prefix must be a canonical relative path in the external Megatron cache"
        raise ContractError(msg)
    prefix = (cache_root / relative).resolve()
    if not prefix.is_relative_to(cache_root) or prefix.is_relative_to(snapshot.work):
        msg = "The Megatron cache cannot escape its root or live inside a formal artifact"
        raise ContractError(msg)
    if not all(Path(str(prefix) + ext).is_file() for ext in (".bin", ".idx", ".documents.parquet")):
        msg = "Domain index files must be sealed and nonempty"
        raise ContractError(msg)
    if type(inventory) is not int or inventory <= 0:
        msg = "Each indexed domain must declare its positive token count"
        raise ContractError(msg)
    return prefix


def _ordered_domain(
    snapshot: Snapshot, db: sqlite3.Connection, domain: dict, writer: pq.ParquetWriter, cache_root: Path
) -> int:
    name, inventory = domain["domain_id"], domain["token_count"]
    prefix = _external_prefix(snapshot, domain, cache_root)
    checksums = {ext: file_sha256(Path(str(prefix) + ext)) for ext in (".bin", ".idx", ".documents.parquet")}
    index = read_domain_index(prefix, inventory, chunk_sequences=io_parameters(snapshot)["index_chunk_sequences"])
    tokens = np.memmap(Path(str(prefix) + ".bin"), dtype=index.token_dtype, mode="r")
    document_count = len(index.document_indices) - 1
    position = offset = 0
    for batch in _text_batches(
        Path(str(prefix) + ".documents.parquet"),
        ["trace_record_id"],
        batch_rows=io_parameters(snapshot)["mapping_batch_rows"],
    ):
        end = position + batch.num_rows
        if end > document_count:
            msg = "Ordered document IDs exceed the .idx document count"
            raise ContractError(msg)
        identities = batch.column(0).to_pylist()
        boundaries = index.document_token_offsets(position, end)
        for identity, start, stop in zip(identities, boundaries[:-1], boundaries[1:], strict=True):
            expected = db.execute("SELECT token_hash,expected_tokens FROM docs WHERE id=?", (identity,)).fetchone()
            digest = hashlib.sha256(np.asarray(tokens[int(start) : int(stop)], dtype="<u4").tobytes()).hexdigest()
            if expected != (digest, int(stop - start)):
                msg = "Megatron tokens differ from the frozen Qwen-tokenized L3 document"
                raise ContractError(msg)
        mapped = _consume(db, identities, [name] * batch.num_rows)
        offset = int(boundaries[-1])
        mapped = mapped.append_column("document_index", pa.array(range(position, end), type=pa.int64()))
        mapped = mapped.append_column("token_start", pa.array(boundaries[:-1]))
        writer.write_table(mapped.append_column("token_count", pa.array(np.diff(boundaries))))
        position = end
    if position != document_count or offset != index.token_count:
        msg = "Ordered document IDs do not cover the entire Megatron index"
        raise ContractError(msg)
    if any(file_sha256(Path(str(prefix) + ext)) != value for ext, value in checksums.items()):
        msg = "Megatron cache changed while its mapping was validated"
        raise ContractError(msg)
    domain["cache_sha256"] = checksums
    return position


def _tokenized_parent(snapshot: Snapshot, metadata: dict) -> ArtifactRef:
    ids = (metadata.get("text_parent_artifact_id"), metadata.get("tokenized_parent_artifact_id"))
    refs = {ref.artifact_id: ref for ref in snapshot.application.inputs}
    if any(not isinstance(identity, str) or identity not in refs for identity in ids):
        msg = "Index provenance requires both frozen L3 text and tokenized artifacts as direct inputs"
        raise ContractError(msg)
    text, tokenized = (require_corpus(snapshot.store, refs[identity], minimum_level="L3") for identity in ids)
    if (
        text.get("representation", "text") != "text"
        or tokenized.get("representation") != "tokenized"
        or tokenized.get("text_parent_artifact_id") != ids[0]
        or not tokenized.get("tokenizer_id", "").startswith("Qwen/")
    ):
        msg = "Index provenance consumes matching Qwen L3 representations; L2 tokenization is prohibited"
        raise ContractError(msg)
    for key in ("domain_mapping_artifact_id", "tokenizer_id", "tokenizer_revision"):
        if key in metadata and metadata[key] != tokenized[key]:
            msg = "Index provenance cannot override its frozen L3 policy or tokenizer"
            raise ContractError(msg)
        metadata[key] = tokenized[key]
    return refs[ids[1]]


def _load_tokenized(db: sqlite3.Connection, snapshot: Snapshot, tokenized: ArtifactRef) -> None:
    for path in sorted((snapshot.store.root / tokenized.relative_path / "data").glob("*.parquet")):
        for batch in pq.ParquetFile(path).iter_batches(
            columns=[
                "trace_record_id",
                "domain_id",
                "input_ids",
                "token_count",
                "trace_source_id",
                "trace_source_snapshot_id",
                "trace_source_revision",
            ],
            batch_size=io_parameters(snapshot)["mapping_batch_rows"],
        ):
            for row in batch.to_pylist():
                fingerprint = hashlib.sha256(np.asarray(row["input_ids"], dtype="<u4").tobytes()).hexdigest()
                updated = db.execute(
                    "UPDATE docs SET token_hash=?,expected_tokens=? WHERE id=? AND domain=? AND source=? AND snapshot=? AND revision IS ? AND token_hash IS NULL",
                    (
                        fingerprint,
                        row["token_count"],
                        row["trace_record_id"],
                        row["domain_id"],
                        row["trace_source_id"],
                        row["trace_source_snapshot_id"],
                        row["trace_source_revision"],
                    ),
                )
                if updated.rowcount != 1:
                    msg = "L3 tokenized records differ from the retained document/domain cohort"
                    raise ContractError(msg)
    if db.execute("SELECT 1 FROM docs WHERE token_hash IS NULL LIMIT 1").fetchone():
        msg = "L3 tokenized records do not cover every retained domain document"
        raise ContractError(msg)
    snapshot.store.verify(tokenized)


def _mapping_inputs(metadata: dict, snapshot: Snapshot, mapping: ArtifactRef) -> tuple:
    if mapping not in snapshot.application.inputs:
        msg = "Indexed mapping must declare the exact domain assignment as an input"
        raise ContractError(msg)
    domain_manifest = snapshot.store.verify(mapping)
    domain_control = read_control(snapshot.store, mapping)
    domain_ids = domain_control.get("domain_ids", [])
    if (
        domain_control.get("workflow_kind") != "domain_documents"
        or not isinstance(domain_ids, list)
        or len(domain_ids) != DOMAIN_COUNT
        or any(not isinstance(name, str) or not name for name in domain_ids)
        or len(set(domain_ids)) != DOMAIN_COUNT
    ):
        msg = "Index provenance needs a verified twenty-domain document mapping"
        raise ContractError(msg)
    pool_id = domain_manifest["metadata"].get("pool_artifact_id")
    shared_pool = any(
        ref.artifact_id == pool_id and ref.to_dict() in domain_manifest["inputs"]
        for ref in snapshot.application.inputs
    )
    if (
        not shared_pool
        or metadata.get("document_domain_map_artifact_id") != mapping.artifact_id
        or metadata.get("pool_artifact_id") != pool_id
    ):
        msg = "Indexed mapping must reference the exact domain assignment and frozen Pool"
        raise ContractError(msg)
    tokenized = _tokenized_parent(snapshot, metadata)
    relative = Path(domain_manifest["metadata"].get("document_map", ""))
    if relative.is_absolute() or ".." in relative.parts or relative.parts[:1] != ("attributes",):
        msg = "Domain document mappings must be frozen Parquet attribute tables"
        raise ContractError(msg)
    src = snapshot.store.root / mapping.relative_path / relative
    cache_root = Path(metadata.get("cache_root", "")).expanduser()
    if not cache_root.is_absolute() or not cache_root.is_dir():
        msg = "Index provenance requires an existing absolute external cache_root"
        raise ContractError(msg)
    cache_root = cache_root.resolve()
    for forbidden in (snapshot.store.root / "artifacts", snapshot.store.root / "sources", snapshot.work):
        if cache_root.is_relative_to(forbidden.resolve()):
            msg = "Megatron binaries are rebuildable external caches, not formal Parquet artifacts"
            raise ContractError(msg)
    domains = metadata.get("domains")
    if not isinstance(domains, list) or not domains:
        msg = "Expected nonempty indexed domains"
        raise ContractError(msg)
    pool_ref = next(ref for ref in snapshot.application.inputs if ref.artifact_id == pool_id)
    return src, tokenized, pool_ref, cache_root, domains


def _load_retained(
    db: sqlite3.Connection, snapshot: Snapshot, src: Path, pool: ArtifactRef, mapping: ArtifactRef
) -> None:
    _load_pool_documents(db, snapshot, pool)
    for batch in _text_batches(src, _COLUMNS, batch_rows=io_parameters(snapshot)["mapping_batch_rows"]):
        for identity, domain, source, origin, revision, artifact in zip(
            *(column.to_pylist() for column in batch.columns), strict=True
        ):
            expected = db.execute(
                "SELECT source,snapshot,revision,artifact FROM docs WHERE id=? AND domain IS NULL", (identity,)
            ).fetchone()
            if expected != (source, origin, revision, artifact):
                msg = "Document map provenance differs from its frozen Pool"
                raise ContractError(msg)
            db.execute("UPDATE docs SET domain=? WHERE id=?", (domain, identity))
    control = read_control(snapshot.store, mapping)
    observed = {row[0] for row in db.execute("SELECT DISTINCT domain FROM docs WHERE domain IS NOT NULL")}
    retained = db.execute("SELECT COUNT(*) FROM docs WHERE domain IS NOT NULL").fetchone()[0]
    pruned = db.execute("SELECT COUNT(*) FROM docs WHERE domain IS NULL").fetchone()[0]
    if (
        observed != set(control["domain_ids"])
        or retained != control.get("mapped_documents")
        or pruned != control.get("pruned_documents")
    ):
        msg = "Domain mapping counts or identities differ from the frozen Pool"
        raise ContractError(msg)
    db.execute("DELETE FROM docs WHERE domain IS NULL")


def _write_index_domains(
    snapshot: Snapshot, db: sqlite3.Connection, domains: list[dict], writer: pq.ParquetWriter, cache_root: Path
) -> int:
    names, prefixes = set(), set()
    mapped_count = 0
    for domain in domains:
        if not isinstance(domain, dict) or not isinstance(domain.get("domain_id"), str) or not domain["domain_id"]:
            msg = "Indexed domain requires a domain_id"
            raise ContractError(msg)
        if not isinstance(domain.get("prefix"), str) or domain["prefix"] in prefixes or domain["domain_id"] in names:
            msg = "Indexed domains require unique prefixes and identities"
            raise ContractError(msg)
        prefixes.add(domain["prefix"])
        names.add(domain["domain_id"])
        mapped_count += _ordered_domain(snapshot, db, domain, writer, cache_root)
    if db.execute("SELECT 1 FROM docs LIMIT 1").fetchone():
        msg = "Indexed documents do not cover all retained domain assignments"
        raise ContractError(msg)
    return mapped_count


def publish_index_map(metadata: dict, snapshot: Snapshot, mapping: ArtifactRef) -> None:
    """Validate actual cached tokens against the frozen Qwen L3 Parquet representation."""
    src, tokenized, pool_ref, cache_root, domains = _mapping_inputs(metadata, snapshot, mapping)
    with TemporaryDirectory(prefix="index-map-", dir=snapshot.work.parent) as temporary:
        target = Path(temporary) / "indexed_documents.parquet"
        with _registry(snapshot) as db, pq.ParquetWriter(target, _INDEX_SCHEMA) as writer:
            _load_retained(db, snapshot, src, pool_ref, mapping)
            _load_tokenized(db, snapshot, tokenized)
            mapped_count = _write_index_domains(snapshot, db, domains, writer, cache_root)
        output = snapshot.import_parquet("attributes", target, file_sha256(target))
    metadata.update(
        workflow_kind="indexed_documents",
        document_map=output.relative_to(snapshot.work).as_posix(),
        mapped_documents=mapped_count,
        index_validation="cpu_verified",
    )
    metadata.update(publish_control(snapshot, metadata))


# Old plugin imports resolve to this implementation without an eager package import.
sys.modules[__name__.replace(".s03_data_mix.", ".s04_data_mix.")] = sys.modules[__name__]
sys.modules[__name__.replace(".s04_data_mix.", ".s03_data_mix.")] = sys.modules[__name__]
