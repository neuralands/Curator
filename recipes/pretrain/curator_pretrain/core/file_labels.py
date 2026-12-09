# SPDX-License-Identifier: Apache-2.0
"""One immutable Parquet label sidecar per original file or published table."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, canonical_json, file_sha256
from curator_pretrain.core.handoffs import row_fingerprint
from curator_pretrain.core.labels import source_file_labels

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

SCHEMA = "file-labels-v1"
INDEX = "file_label_index.parquet"
DIRECTORY = "labels"
CONTEXT_KEY = b"curator_pretrain.file_labels"
MAX_FILENAME_BYTES = 255
PAYLOAD_COLUMNS = frozenset({"text", "input_ids", "embedding", "source_payload_json", "payload_json"})
INDEX_SCHEMA = pa.schema(
    [
        ("target_path", pa.string()),
        ("target_sha256", pa.string()),
        ("target_bytes", pa.int64()),
        ("target_rows", pa.int64()),
        ("storage", pa.string()),
        ("labels_path", pa.string()),
        ("labels_sha256", pa.string()),
        ("labels_rows", pa.int64()),
        ("mode", pa.string()),
    ]
)


def label_path(target: str) -> str:
    relative = Path(target)
    if relative.is_absolute() or not relative.parts or ".." in relative.parts:
        msg = "File labels require a confined artifact-relative target"
        raise ContractError(msg)
    candidate = relative.with_suffix(".parquet")
    if len(candidate.name.encode("utf-8")) > MAX_FILENAME_BYTES:
        from curator_pretrain.core.contracts import digest

        candidate = candidate.with_name(digest(target) + ".parquet")
    return (Path(DIRECTORY) / candidate).as_posix()


def _confined(folder: Path, relative: str) -> Path:
    path = folder / relative
    root = folder.resolve(strict=True)
    if not path.resolve().is_relative_to(root) or any(
        item.is_symlink() for item in [path, *path.parents] if item != root and item.is_relative_to(folder)
    ):
        msg = "File-label paths cannot escape the artifact or use symlinks"
        raise ContractError(msg)
    return path


@dataclass(frozen=True)
class _Target:
    relative: str
    sha256: str
    size: int
    rows: int | None
    storage: str = "artifact"
    raw_object: dict | None = None
    file_row: dict | None = None


def _targets(folder: Path, metadata: dict, verified: dict | None = None) -> Iterator[_Target]:
    from curator_pretrain.core.artifacts import CHANNELS

    if metadata.get("level") == "L0":
        for row in source_file_labels(metadata):
            relative = f"raw/{row['file_order']:06d}-{row['name']}"
            obj = None
            if metadata.get("raw_storage"):
                obj = metadata["raw_objects"][row["file_order"]]["object"]
            elif verified is not None and (
                verified.get(relative, {}).get("sha256") != row["sha256"]
                or verified.get(relative, {}).get("bytes") != row["bytes"]
            ):
                msg = "A raw file label differs from the actual sealed original"
                raise ContractError(msg)
            yield _Target(
                relative, row["sha256"], row["bytes"], None, metadata.get("raw_storage", "artifact"), obj, row
            )
    for channel in sorted(CHANNELS):
        for candidate in sorted((folder / channel).rglob("*.parquet")):
            relative = candidate.relative_to(folder).as_posix()
            path = _confined(folder, relative)
            facts = verified.get(relative) if verified is not None else None
            if verified is not None and facts is None:
                msg = "A labeled table is missing from the verified inventory"
                raise ContractError(msg)
            with pq.ParquetFile(path) as parquet:
                yield _Target(
                    relative,
                    facts["sha256"] if facts else file_sha256(path),
                    facts["bytes"] if facts else path.stat().st_size,
                    parquet.metadata.num_rows,
                )


def _context(target: _Target, metadata: dict, artifact_id: str, mode: str) -> dict:
    return {
        "schema_version": SCHEMA,
        "artifact_id": artifact_id,
        "artifact_kind": metadata.get("artifact_kind", "corpus"),
        "artifact_level": metadata.get("level"),
        "representation": metadata.get("representation", "text") if metadata.get("level") != "L0" else "raw",
        "target_path": target.relative,
        "target_sha256": target.sha256,
        "target_bytes": target.size,
        "target_rows": target.rows,
        "storage": target.storage,
        "raw_object": target.raw_object,
        "mode": mode,
    }


def _projection(
    folder: Path, target: _Target, *, batch_rows: int = 1024
) -> tuple[pa.Schema, Iterator[pa.RecordBatch], str]:
    if target.file_row is not None:
        # Manifest JSON canonicalization must not change the Parquet column order.
        table = pa.Table.from_pylist([{key: target.file_row[key] for key in sorted(target.file_row)}])
        return table.schema, iter(table.to_batches()), "file"
    parquet = pq.ParquetFile(_confined(folder, target.relative))
    columns = [name for name in parquet.schema_arrow.names if name not in PAYLOAD_COLUMNS]
    if columns:
        schema = pa.schema([parquet.schema_arrow.field(name) for name in columns])

        def batches() -> Iterator[pa.RecordBatch]:
            try:
                yield from parquet.iter_batches(columns=columns, batch_size=batch_rows, use_threads=False)
            finally:
                parquet.close()

        return schema, batches(), "records"
    parquet.close()
    table = pa.table({"target_path": [target.relative], "target_sha256": [target.sha256]})
    return table.schema, iter(table.to_batches()), "file"


def _explicit_targets(folder: Path, relatives: Iterable[str]) -> Iterator[_Target]:
    for relative in relatives:
        path = _confined(folder, relative)
        if path.suffix != ".parquet":
            msg = "Explicit label targets must be Parquet tables"
            raise ContractError(msg)
        with pq.ParquetFile(path) as parquet:
            yield _Target(relative, file_sha256(path), path.stat().st_size, parquet.metadata.num_rows)


def write_file_labels(  # noqa: PLR0913
    folder: Path,
    metadata: dict,
    artifact_id: str,
    *,
    batch_rows: int,
    relative_targets: Iterable[str] | None = None,
    extra_context: dict | None = None,
) -> None:
    """Project labels only; no body/model/tokenization computation is performed."""
    if type(batch_rows) is not int or batch_rows < 1:
        msg = "File-label batch_rows must be a positive integer"
        raise ContractError(msg)
    buffered = []
    index_schema = INDEX_SCHEMA.with_metadata(
        {CONTEXT_KEY: canonical_json({"schema_version": SCHEMA, "artifact_id": artifact_id})}
    )
    targets = _targets(folder, metadata) if relative_targets is None else _explicit_targets(folder, relative_targets)
    with (
        _confined(folder, INDEX).open("xb") as output,
        pq.ParquetWriter(output, index_schema, compression="zstd") as index,
    ):
        for target in targets:
            schema, batches, mode = _projection(folder, target, batch_rows=batch_rows)
            relative = label_path(target.relative)
            path = _confined(folder, relative)
            path.parent.mkdir(parents=True, exist_ok=True)
            context = _context(target, metadata, artifact_id, mode)
            if extra_context is not None:
                context["native_context"] = extra_context
            schema = schema.with_metadata({CONTEXT_KEY: canonical_json(context)})
            count = 0
            with path.open("xb") as destination, pq.ParquetWriter(destination, schema, compression="zstd") as writer:
                for batch in batches:
                    # Bound even sources with large or unequal physical row groups.
                    for offset in range(0, batch.num_rows, batch_rows):
                        piece = batch.slice(offset, batch_rows)
                        writer.write_batch(piece)
                        count += piece.num_rows
            buffered.append(
                {
                    "target_path": target.relative,
                    "target_sha256": target.sha256,
                    "target_bytes": target.size,
                    "target_rows": target.rows,
                    "storage": target.storage,
                    "labels_path": relative,
                    "labels_sha256": file_sha256(path),
                    "labels_rows": count,
                    "mode": mode,
                }
            )
            if len(buffered) >= batch_rows:
                index.write_table(pa.Table.from_pylist(buffered, schema=index_schema))
                buffered.clear()
        if buffered:
            index.write_table(pa.Table.from_pylist(buffered, schema=index_schema))


def _equal_batches(left: Iterator[pa.RecordBatch], right: Iterator[pa.RecordBatch]) -> bool:
    a, b = next(left, None), next(right, None)
    i = j = 0
    while a is not None and b is not None:
        count = min(a.num_rows - i, b.num_rows - j)
        x, y = pa.Table.from_batches([a.slice(i, count)]), pa.Table.from_batches([b.slice(j, count)])
        if not x.equals(y) and [row_fingerprint(row) for row in x.to_pylist()] != [
            row_fingerprint(row) for row in y.to_pylist()
        ]:
            return False
        i, j = i + count, j + count
        if i == a.num_rows:
            a, i = next(left, None), 0
        if j == b.num_rows:
            b, j = next(right, None), 0
    return a is None and b is None


def validate_file_labels(folder: Path, manifest: dict, verified: dict, *, required: bool) -> None:
    metadata, artifact_id = manifest["metadata"], manifest["artifact_id"]
    if metadata.get("file_label_schema_version") is None and not required:
        return
    if metadata.get("file_label_schema_version") != SCHEMA:
        msg = "Published datasets require the current per-file label schema"
        raise ContractError(msg)
    expected_paths = set()
    with pq.ParquetFile(_confined(folder, INDEX)) as index:
        expected_header = {"schema_version": SCHEMA, "artifact_id": artifact_id}
        if not INDEX_SCHEMA.equals(index.schema_arrow.remove_metadata()) or (index.schema_arrow.metadata or {}).get(
            CONTEXT_KEY
        ) != canonical_json(expected_header):
            msg = "File-label index belongs to a different artifact/version"
            raise ContractError(msg)
        rows = (row for batch in index.iter_batches(batch_size=1024, use_threads=False) for row in batch.to_pylist())
        for target in _targets(folder, metadata, verified):
            item = next(rows, None)
            schema, batches, mode = _projection(folder, target)
            relative = label_path(target.relative)
            path = _confined(folder, relative)
            expected_paths.add(relative)
            facts = verified.get(relative)
            expected = {
                "target_path": target.relative,
                "target_sha256": target.sha256,
                "target_bytes": target.size,
                "target_rows": target.rows,
                "storage": target.storage,
                "labels_path": relative,
                "labels_sha256": facts.get("sha256") if facts else None,
                "labels_rows": facts.get("rows") if facts else None,
                "mode": mode,
            }
            if item != expected or facts is None:
                msg = "File-label index does not exactly cover the actual ordered data files"
                raise ContractError(msg)
            with pq.ParquetFile(path) as labels:
                if (
                    not schema.equals(labels.schema_arrow.remove_metadata())
                    or (labels.schema_arrow.metadata or {}).get(CONTEXT_KEY)
                    != canonical_json(_context(target, metadata, artifact_id, mode))
                    or not _equal_batches(batches, labels.iter_batches(batch_size=1024, use_threads=False))
                ):
                    msg = "Per-file labels differ from their actual file, artifact, row IDs or label values"
                    raise ContractError(msg)
        if next(rows, None) is not None:
            msg = "Unexpected file-label index entries"
            raise ContractError(msg)
    actual = {p.relative_to(folder).as_posix() for p in (folder / DIRECTORY).rglob("*") if p.is_file()}
    if actual != expected_paths:
        msg = "Missing or unexpected per-file label sidecars"
        raise ContractError(msg)


def label_links(folder: Path, manifest: dict, targets: set[str]) -> list[dict[str, Any]]:
    """Resolve only the files already matched by trace, without another dataset scan."""
    if manifest["metadata"].get("file_label_schema_version") != SCHEMA:
        return []
    result = []
    for target in sorted(targets):
        path = _confined(folder, label_path(target))
        with pq.ParquetFile(path) as labels:
            context = json.loads(labels.schema_arrow.metadata[CONTEXT_KEY])
        result.append(
            {"data_path": str(folder / target), "labels_path": str(path), "target_sha256": context["target_sha256"]}
        )
    return result
