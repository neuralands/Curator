# SPDX-License-Identifier: Apache-2.0
"""Explicit bridge from download receipts to the existing L0 publisher."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, MARIN_COMMIT, ContractError, digest, file_sha256
from curator_pretrain.orchestration.config import _bounds
from curator_pretrain.orchestration.tracked_run import TrackedRun
from curator_pretrain.registry.source_recipes import validate_source_scope
from curator_pretrain.stages.s01_normalize.raw_objects import RAW_OBJECT_SCHEMA, RawObjectRef, confined_file

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot


def _receipt(entry: dict, row: dict, plan: dict) -> None:
    if (
        row.get("status") != "completed"
        or row.get("file_id") != entry["file_id"]
        or row.get("plan_id") != plan["plan_id"]
        or row.get("target") != entry["target"]
        or row.get("source_revision") != plan["source_revision"]
        or row.get("original_path") != entry["original_path"]
        or type(row.get("downloaded_bytes")) is not int
        or not row.get("sha256")
    ):
        msg = "Download receipt is incomplete or belongs to another plan/file/revision"
        raise ContractError(msg)
    if entry.get("sha256") is not None and entry["sha256"] != row["sha256"]:
        msg = "Download receipt differs from the upstream planned checksum"
        raise ContractError(msg)
    if entry.get("size") is not None and entry["size"] != row["downloaded_bytes"]:
        msg = "Download receipt differs from the planned byte count"
        raise ContractError(msg)


def _receipts(root: Path, plan: dict, scope: str) -> dict[str, dict]:
    if scope == "frozen_subset":
        return {}
    folder = confined_file(root, plan["directory"] + "/manifest.json").parent
    manifest_file = folder / "manifest.json"
    success = json.loads((folder / "_SUCCESS").read_text())
    manifest = json.loads(manifest_file.read_text())
    if (
        success.get("manifest_sha256") != file_sha256(manifest_file)
        or manifest.get("status") != "completed"
        or manifest.get("plan_id") != plan["plan_id"]
        or manifest.get("source_revision") != plan["source_revision"]
    ):
        msg = "A download _SUCCESS alone is not a sealed Curator L0 or a valid completed source"
        raise ContractError(msg)
    receipt = confined_file(folder, manifest["receipts"]["path"])
    if file_sha256(receipt) != manifest["receipts"]["sha256"]:
        msg = "Download receipt table checksum mismatch"
        raise ContractError(msg)
    rows = pq.ParquetFile(receipt).read().to_pylist()
    by_id = {row["file_id"]: row for row in rows}
    if len(by_id) != len(rows) or set(by_id) != {entry["file_id"] for entry in plan["files"]}:
        msg = "Completed download receipts do not cover their entire source plan"
        raise ContractError(msg)
    return by_id


def _planned_files(root: Path, plan: dict, source: dict, scope: str) -> tuple[dict, list[str]]:
    planned = {}
    for entry in plan["files"]:
        relative = Path(entry["target"])
        original = Path(entry["original_path"])
        if relative.is_absolute() or original.is_absolute() or ".." in (*relative.parts, *original.parts):
            msg = "Download plan paths must be relative and confined"
            raise ContractError(msg)
        planned[str(root / relative)] = entry
    paths = sorted(str(Path(name).resolve(strict=True)) for name in source["files"])
    if (
        len(planned) != len(plan["files"])
        or len({entry["file_id"] for entry in plan["files"]}) != len(plan["files"])
        or not set(paths) <= set(planned)
        or len(set(paths)) != len(paths)
        or (scope == "complete" and set(paths) != set(planned))
    ):
        msg = "Select exactly the complete download plan or explicitly declare a frozen subset"
        raise ContractError(msg)
    return planned, paths


def _normalization_scope(source: dict, files: list[dict]) -> None:
    if source.get("resolved_source_recipe", {}).get("status") == "wired":
        validate_source_scope(source, files)


def prepare_import(
    source: dict, plan_file: Path, object_root: Path, scope: str, *, maximum_bytes: int | None = None
) -> dict:
    if scope not in {"complete", "frozen_subset"}:
        msg = "L0 import scope must be complete or an explicitly frozen subset"
        raise ContractError(msg)
    root = object_root.resolve(strict=True)
    if not root.is_dir():
        msg = "An import needs an explicitly authorized existing raw object directory"
        raise ContractError(msg)
    plan_file = confined_file(root, plan_file.resolve(strict=True).relative_to(root).as_posix())
    plan_sha256 = file_sha256(plan_file)
    plan = json.loads(plan_file.read_text())
    if (
        plan.get("schema_version") != "1.0"
        or plan.get("level") != "L0"
        or not isinstance(plan.get("files"), list)
        or not plan["files"]
    ):
        msg = "Unsupported download plan schema or empty file scope"
        raise ContractError(msg)
    if (
        source["source_id"] not in {plan.get("source_id"), *plan.get("marin_registry_names", [])}
        or not source.get("revision")
        or source["revision"] != plan.get("source_revision")
        or not isinstance(plan.get("marin_commit"), str)
        or not plan["marin_commit"]
        or len(plan["marin_commit"]) != len(MARIN_COMMIT)
        or any(char not in "0123456789abcdef" for char in plan["marin_commit"])
    ):
        msg = "Import source identity/revision must match its pinned download plan; method and download pins stay separate"
        raise ContractError(msg)
    planned, paths = _planned_files(root, plan, source, scope)
    if maximum_bytes is not None and sum(Path(filename).stat().st_size for filename in paths) > maximum_bytes:
        msg = "Referenced originals exceed limits.max_input_bytes; review and explicitly set the L0 import budget"
        raise ContractError(msg)
    receipts = _receipts(root, plan, scope)
    files, objects, evidence = [], [], []
    for index, filename in enumerate(paths):
        entry = planned[filename]
        row = receipts.get(entry["file_id"])
        if row is None:
            receipt_file = confined_file(root, "metadata/l0-transfer/files/" + entry["file_id"] + ".json")
            row = json.loads(receipt_file.read_text())
        _receipt(entry, row, plan)
        ref = RawObjectRef(
            RAW_OBJECT_SCHEMA,
            str(root),
            Path(filename).relative_to(root).as_posix(),
            row["downloaded_bytes"],
            row["sha256"],
        )
        path = ref.path([str(root)])
        if file_sha256(path) != ref.sha256:
            msg = "Downloaded raw bytes changed after their completion receipt"
            raise ContractError(msg)
        files.append(
            {
                "file_order": index,
                "name": path.name,
                "relative_name": entry["original_path"],
                "bytes": ref.bytes,
                "sha256": ref.sha256,
            }
        )
        objects.append({"file_order": index, "object": asdict(ref)})
        evidence.append(
            {
                "file_order": index,
                "download_file_id": entry["file_id"],
                "plan_id": plan["plan_id"],
                "original_path": entry["original_path"],
                "sha256": ref.sha256,
                "bytes": ref.bytes,
                "receipt_status": "completed",
            }
        )
    _normalization_scope(source, files)
    if file_sha256(plan_file) != plan_sha256:
        msg = "The download plan changed during import verification"
        raise ContractError(msg)
    return {
        "source_id": source["source_id"],
        "revision": source["revision"],
        "files": files,
        "raw_objects": objects,
        "raw_object_roots": [str(root)],
        "evidence": evidence,
        "bridge": {
            "schema_version": "1.0",
            "scope": scope,
            "plan_id": plan["plan_id"],
            "plan_sha256": plan_sha256,
            "download_reference_commit": plan["marin_commit"],
            "method_reference_commit": MARIN_COMMIT,
        },
    }


class L0ImportRun(TrackedRun):
    def __init__(  # noqa: PLR0913
        self, config: dict, source_id: str, plan: Path, root: Path, scope: str, resume_run_id: str | None = None
    ):
        sources = [source for source in config["sources"] if source["source_id"] == source_id]
        if len(sources) != 1:
            msg = "Select exactly one configured source for L0 import"
            raise ContractError(msg)
        self.source = sources[0]
        self.prepared = prepare_import(self.source, plan, root, scope, maximum_bytes=_bounds(config)[1])
        super().__init__(
            config,
            execution_mode="l0_download_bridge",
            resume_run_id=resume_run_id,
            execution_context={
                "import": {
                    key: value for key, value in self.prepared.items() if key not in {"evidence", "raw_objects"}
                }
            },
        )

    def _run(self, until: str) -> dict:
        if until != "ingest":
            msg = "L0 import only seals original bytes; normalize uses the NeMo run --from-l0 entry point"
            raise ContractError(msg)
        prepared = self.prepared
        snapshot_id = "snapshot_" + digest(
            {"source": prepared["source_id"], "revision": prepared["revision"], "files": prepared["files"]}
        )

        def apply(snapshot: Snapshot) -> dict:
            objects = prepared["raw_objects"]
            pq.write_table(pa.Table.from_pylist(objects), snapshot.work / "raw_objects.parquet", compression="zstd")
            snapshot.write_rows(
                "reports", [{**row, "source_snapshot_id": snapshot_id} for row in prepared["evidence"]]
            )
            metadata = {
                **{
                    key: prepared[key] for key in ("source_id", "revision", "files", "raw_objects", "raw_object_roots")
                },
                "source_snapshot_id": snapshot_id,
                "raw_storage": RAW_OBJECT_SCHEMA,
                "l0_import": prepared["bridge"],
                "role": self.source.get("role", "training"),
                "data_types": self.source.get("data_types", ["other"]),
                "language": self.source.get("language"),
                **(
                    {"processing_domain": self.source["processing_domain"]}
                    if self.source.get("processing_domain")
                    else {}
                ),
                "level": "L0",
                "normalization_status": "not_started",
                "level_schema_version": LEVEL_SCHEMA_VERSION,
                "eligible_for_training": False,
            }
            (snapshot.work / ".provenance.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n")
            return metadata

        parameters = {key: value for key, value in prepared.items() if key != "evidence"}
        parameters["source_labels"] = {
            **(
                {"processing_domain": self.source["processing_domain"]} if self.source.get("processing_domain") else {}
            ),
            "language": self.source.get("language"),
            "data_types": self.source.get("data_types", ["other"]),
            "role": self.source.get("role", "training"),
        }
        ref = self._execute(
            "import_l0:" + self.source["source_id"],
            parameters,
            (),
            apply,
            "source_" + digest(self.source["source_id"])[:16],
        )
        return {
            **self._finish([ref], "stopped_after_ingest"),
            "next_stage": "normalize",
            "eligible_for_training": False,
        }
