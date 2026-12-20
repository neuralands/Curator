# SPDX-License-Identifier: Apache-2.0
"""Product Global dispatch only. One input task and receipt per sealed shard."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING

from nemo_curator.tasks import FileGroupTask

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s02_curation.decontamination import _freeze_coverage_reports
from curator_pretrain.stages.s02_curation.evaluation_references import create_reference_tables
from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import GPUFeatureIndexStage

if TYPE_CHECKING:
    from curator_pretrain.infra.runtime import NativeSession

_MAX_FILES = 16
_MAX_SHARDS = 256


@dataclass
class RoutedIndex(GPUFeatureIndexStage):
    def process(self, task: FileGroupTask) -> FileGroupTask:
        if len(task.data) != 1 or task.data[0] not in self.entry["routes"]:
            msg = "Unbound reference task"
            raise ContractError(msg)
        shard = task.data[0]
        i = self.entry["routes"][shard]
        stage = replace(
            self, entry=self.entry["entries"][i], output_folder=str(Path(self.output_folder).parent / f"index-{i:06d}")
        )
        output = GPUFeatureIndexStage.process(stage, task)
        output._metadata = dict(output._metadata or {}, index_shard=shard)
        return output


def _ordered_receipts(outputs: list[FileGroupTask], routes: dict[str, int], folder: Path) -> list[str]:
    """Ray can return shards out of order. Bind each output to its sealed input before publishing."""
    receipts = {}
    for result in outputs:
        shard = (result._metadata or {}).get("index_shard")
        if shard not in routes or shard in receipts or not result.data:
            msg = "Invalid evaluation receipt"
            raise ContractError(msg)
        dest = folder / f"index-{routes[shard]:06d}"
        for j, value in enumerate(result.data):
            expected = dest / f"{digest([shard])}-{j:06d}.parquet"
            if Path(value) != expected or not expected.is_file():
                msg = "Misrouted evaluation receipt"
                raise ContractError(msg)
        receipts[shard] = result.data
    if receipts.keys() != routes.keys():
        msg = "Missing evaluation receipt"
        raise ContractError(msg)

    return [path for shard in routes for path in receipts[shard]]


def _freeze(path: Path, sealed: Path, entry: dict) -> Path:
    if file_sha256(path) != entry["sha256"]:
        msg = "Evaluation input changed after preflight"
        raise ContractError(msg)
    frozen = sealed / f"{entry['sha256']}.parquet"
    if not frozen.exists():
        with path.open("rb") as reader, frozen.open("xb") as writer:
            shutil.copyfileobj(reader, writer)
    if file_sha256(frozen) != entry["sha256"]:
        msg = "Evaluation input changed while being frozen"
        raise ContractError(msg)
    return frozen


def _verify_sources(originals: dict[int, tuple[Path, str]]) -> None:
    for original, pin in originals.values():
        if file_sha256(original) != pin:
            msg = "Evaluation input changed while its index was being built"
            raise ContractError(msg)


def _check_receipts(paths: list[str]) -> None:
    if not paths or len(paths) != len(set(paths)):
        msg = "Expected unique GPU feature receipts"
        raise ContractError(msg)


def build_group(  # noqa: PLR0913 - same call contract as build_eval_index
    manifest: dict,
    folder: Path,
    policy: dict,
    executor: object,
    *,
    session: NativeSession,
    batch_rows: int,
    index_only: bool,
) -> Path:
    if not index_only or policy.get("backend") != "cuda" or session is None:
        msg = "Grouped Global scheduling requires an index-only CUDA session"
        raise ContractError(msg)
    folder.mkdir(parents=True, exist_ok=False)
    sealed = folder / "sealed-inputs"
    sealed.mkdir()
    _freeze_coverage_reports(manifest, folder / "sealed-coverage")
    paths, entries, originals, routes = [], {}, {}, {}
    sequence = 0

    def flush() -> None:
        nonlocal sequence
        if routes:
            stage = RoutedIndex(
                entry={"routes": dict(routes), "entries": dict(entries)},
                policy=policy,
                output_folder=str(folder / f"index-{min(entries):06d}"),
                batch_rows=batch_rows,
            )
            tasks = [FileGroupTask(data=[shard], dataset_name="sealed_eval") for shard in routes]
            outputs = session.pipeline(f"marin_eval_index_group_{sequence}", [stage], executor, tasks)
            sequence += 1
            paths.extend(_ordered_receipts(outputs or [], routes, folder))
        _verify_sources(originals)
        entries.clear()
        originals.clear()
        routes.clear()

    for i, entry in enumerate(manifest["files"]):
        path = Path(manifest["manifest_directory"]) / entry["path"]
        frozen = _freeze(path, sealed, entry)
        refs = create_reference_tables(
            frozen, entry, folder / "reference-tables" / digest(entry), batch_rows=batch_rows
        )
        if len(entries) >= _MAX_FILES or len(routes) + len(refs) > _MAX_SHARDS:
            flush()
        if not refs:
            msg = "Empty sealed evaluation reference"
            raise ContractError(msg)
        rule = manifest["reference_validation_policies"][entry["reference_id"]]
        for ref in refs:
            if len(routes) >= _MAX_SHARDS:
                flush()
            entries[i] = dict(
                entry,
                text_field="protected_text",
                record_id_field="record_id",
                require_self_match=rule["require_self_match"],
            )
            originals[i] = (path, entry["sha256"])
            if str(ref) in routes:
                msg = "Repeated evaluation shard"
                raise ContractError(msg)
            routes[str(ref)] = i
    flush()
    _check_receipts(paths)
    (folder / "index-files.json").write_text(json.dumps([str(Path(p).relative_to(folder)) for p in paths]))
    return folder
