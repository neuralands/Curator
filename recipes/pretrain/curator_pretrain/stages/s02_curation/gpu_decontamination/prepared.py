# SPDX-License-Identifier: Apache-2.0
"""Reuse verified GPU reference material across compatible protection groups in one run."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s02_curation.gpu_decontamination.df import DFDropFiles

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot
    from curator_pretrain.core.contracts import ArtifactRef

DROP_FILES = "drop-files.parquet"
DROP_SCHEMA = pa.schema([("source", pa.string()), ("relative_path", pa.string()), ("sha256", pa.string())])


def material_key(evaluation: dict, policy: dict, sources: tuple[ArtifactRef, ...], batch_rows: int) -> str:
    """The domain seal is checked by its caller; only identical index and DF inputs may share computation."""
    fields = ("status", "catalog_sha256", "targets", "files", "reference_validation_policies", "manifest_directory")
    return digest(
        {
            "format": 1,
            "material": {k: evaluation[k] for k in fields},
            "policy": policy,
            "ordered_df_sources": [s.to_dict() for s in sources],
            "eval_batch_rows": batch_rows,
        }
    )


def save_drop_locations(folder: Path, drops: DFDropFiles) -> None:
    """Serialize relative paths so a sealed snapshot can move from staging into the store."""
    rows = [
        (owner, Path(path).relative_to(folder).as_posix(), sha)
        for owner, files in [*drops.sources.items(), (None, drops.global_files)]
        for path, sha in files
    ]
    table = pa.Table.from_arrays(
        [pa.array([r[i] for r in rows], type=field.type) for i, field in enumerate(DROP_SCHEMA)], schema=DROP_SCHEMA
    )
    pq.write_table(table, folder / DROP_FILES, compression="zstd")


def _open_drops(folder: Path) -> DFDropFiles:
    sources = pq.read_table(folder / "denominators.parquet", columns=["source_id"])["source_id"].to_pylist()
    if len(set(sources)) != len(sources):
        raise ContractError("Repeated source denominator in the frozen GPU DF material")
    drops = DFDropFiles({s: [] for s in sources}, [])
    plan = pq.ParquetFile(folder / DROP_FILES).read()
    if not plan.schema.equals(DROP_SCHEMA):
        raise ContractError("Frozen GPU DF locations have an incompatible schema")
    for row in plan.to_pylist():
        relative = Path(row["relative_path"])
        path = folder / relative
        if relative.is_absolute() or ".." in relative.parts or not path.is_file() or path.is_symlink():
            raise ContractError("GPU DF location escapes the sealed material or is missing")
        dest = drops.global_files if row["source"] is None else drops.sources[row["source"]]
        dest.append((str(path), row["sha256"]))
    return drops


def copy_prepared(store: ArtifactStore, parent: ArtifactRef, snapshot: Snapshot, key: str) -> tuple[Path, DFDropFiles]:
    """Copy independently verifiable files. Each protection result keeps its own replayable evidence."""
    original = store.verify(parent)
    if original["metadata"].get("gpu_eval_material_key") != key:
        raise ContractError("Frozen evaluation or ordered DF samples changed")
    src = store.root / parent.relative_path
    with (src / "files.jsonl").open(encoding="utf-8") as index:
        for line in index:
            record = json.loads(line)
            relative = Path(record["path"])
            if relative.parts[0] not in {"eval-index", "df-assets", "attributes"}:
                continue
            if relative.is_absolute() or ".." in relative.parts:
                raise ContractError("Invalid path in a prepared reference inventory")
            source = src / relative
            if relative.parts[0] == "attributes":
                snapshot.import_parquet("attributes", source, record["sha256"])
                continue
            target = snapshot.work / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            with source.open("rb") as reader, target.open("xb") as writer:
                shutil.copyfileobj(reader, writer, length=1024 * 1024)
            if file_sha256(target) != record["sha256"]:
                raise ContractError("Prepared reference bytes changed during reuse")
    return snapshot.work / "eval-index" / "bloom-cache.parquet", _open_drops(snapshot.work / "df-assets")
