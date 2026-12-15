# SPDX-License-Identifier: Apache-2.0
"""Versioned raw byte references shared by publication, verification and readers."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, file_sha256

RAW_OBJECT_SCHEMA = "raw-object-v1"
SHA256_HEX_LENGTH = 64


def confined_file(root: Path, relative_path: str) -> Path:
    if not isinstance(relative_path, str):
        msg = "Raw object relative path must be a string"
        raise ContractError(msg)
    relative = Path(relative_path)
    if not relative_path or relative.is_absolute() or any(part in {".", ".."} for part in relative.parts):
        msg = "Raw objects require a confined relative path"
        raise ContractError(msg)
    root = root.resolve(strict=True)
    path = root / relative
    if any(parent.is_symlink() for parent in [path, *path.parents] if parent != root and parent.is_relative_to(root)):
        msg = "Raw object references cannot use symlinks as immutable storage"
        raise ContractError(msg)
    resolved = path.resolve(strict=True)
    if not resolved.is_relative_to(root) or not resolved.is_file() or resolved.name.endswith(".part"):
        msg = "Raw object lies outside its authorized root or is not a completed regular file"
        raise ContractError(msg)
    return resolved


@dataclass(frozen=True)
class RawObjectRef:
    schema_version: str
    storage_root: str
    relative_path: str
    bytes: int
    sha256: str

    def path(self, authorized_roots: list[str]) -> Path:
        if not isinstance(self.storage_root, str):
            msg = "Raw object storage root must be a string"
            raise ContractError(msg)
        root = Path(self.storage_root)
        if (
            self.schema_version != RAW_OBJECT_SCHEMA
            or not root.is_absolute()
            or self.storage_root not in authorized_roots
            or str(root.resolve(strict=True)) != self.storage_root
        ):
            msg = "Raw object root/schema was not explicitly authorized for this import"
            raise ContractError(msg)
        if (
            type(self.bytes) is not int
            or self.bytes < 0
            or not isinstance(self.sha256, str)
            or len(self.sha256) != SHA256_HEX_LENGTH
            or any(char not in "0123456789abcdef" for char in self.sha256)
        ):
            msg = "Raw object needs an actual byte count and SHA-256"
            raise ContractError(msg)
        path = confined_file(root, self.relative_path)
        if path.stat().st_size != self.bytes:
            msg = "Raw object byte count changed"
            raise ContractError(msg)
        return path


def validate_raw_objects(
    folder: Path,
    metadata: dict,
    *,
    authorized_roots: list[str],
    verify_bytes: bool = True,
    checksum: Callable[[Path], str] = file_sha256,
) -> None:
    entries, objects = metadata.get("files", []), metadata.get("raw_objects", [])
    roots = metadata.get("raw_object_roots")
    if (
        metadata.get("level") != "L0"
        or metadata.get("raw_storage") != RAW_OBJECT_SCHEMA
        or not roots
        or roots != authorized_roots
        or (folder / "raw").exists()
        or (folder / "data").exists()
    ):
        msg = "Referenced raw bytes require a separate L0 storage contract and explicit roots"
        raise ContractError(msg)
    if (
        not entries
        or not isinstance(objects, list)
        or len(objects) != len(entries)
        or [entry.get("file_order") for entry in entries] != list(range(len(entries)))
    ):
        msg = "Raw object inventory must exactly cover the ordered source file set"
        raise ContractError(msg)
    table = pq.ParquetFile(folder / "raw_objects.parquet").read().to_pylist()
    if table != objects:
        msg = "Raw object routing table differs from its manifest"
        raise ContractError(msg)
    for entry, item in zip(entries, objects, strict=True):
        if (
            not isinstance(item, dict)
            or set(item) != {"file_order", "object"}
            or item["file_order"] != entry["file_order"]
        ):
            msg = "Raw object routing differs from the declared source inventory"
            raise ContractError(msg)
        ref = RawObjectRef(**item["object"])
        path = ref.path(roots)
        if (
            ref.bytes != entry["bytes"]
            or ref.sha256 != entry["sha256"]
            or path.name != entry["name"]
            or (verify_bytes and checksum(path) != ref.sha256)
        ):
            msg = "Referenced raw bytes differ from their sealed source inventory"
            raise ContractError(msg)


def raw_file_path(folder: Path, entry: dict, metadata: dict | None = None) -> Path:
    """Resolve both legacy copied originals and explicitly imported byte objects."""
    if metadata is None:
        metadata = json.loads((folder / "manifest.json").read_text())["metadata"]
    if metadata.get("raw_storage") != RAW_OBJECT_SCHEMA:
        return confined_file(folder / "raw", f"{entry['file_order']:06d}-{entry['name']}")
    objects = metadata["raw_objects"]
    index = entry["file_order"]
    if type(index) is not int or not 0 <= index < len(objects) or objects[index]["file_order"] != index:
        msg = "Raw file is not present in the sealed object inventory"
        raise ContractError(msg)
    ref = RawObjectRef(**objects[index]["object"])
    if ref.sha256 != entry["sha256"] or ref.bytes != entry["bytes"]:
        msg = "Reader's raw inventory differs from its sealed object reference"
        raise ContractError(msg)
    return ref.path(metadata["raw_object_roots"])


def verify_reference_manifest(folder: Path, manifest: dict, *, checksum: Callable[[Path], str] = file_sha256) -> None:
    if manifest["metadata"].get("raw_storage") is None:
        if manifest["schema_version"] != "1.0":
            msg = "Manifest schema 2.0 currently requires explicit raw object storage"
            raise ContractError(msg)
        return
    if manifest["schema_version"] != "2.0":
        msg = "Raw object references require manifest schema 2.0"
        raise ContractError(msg)
    roots = manifest["operation"]["effective_parameters"].get("raw_object_roots", [])
    if manifest["metadata"].get("raw_objects") != manifest["operation"]["effective_parameters"].get("raw_objects"):
        msg = "Raw object references differ from the declared producer inputs"
        raise ContractError(msg)
    validate_raw_objects(folder, manifest["metadata"], authorized_roots=roots, checksum=checksum)
