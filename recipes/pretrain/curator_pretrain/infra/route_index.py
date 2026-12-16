# SPDX-License-Identifier: Apache-2.0
"""Narrow route inventory for sealed Parquet files. Logical ordering never depends on worker completion."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import BinaryIO

    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.core.contracts import ArtifactRef

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.fragments import FragmentContext, new_fragment_folder, seal_fragment


def _count_routes(batch: pa.RecordBatch, domains: pa.Array, recipes: dict, counts: Counter) -> None:
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    for key in ("primary_domain", "trace_processing_routes"):
        values = batch[key]
        if not pc.all(pc.equal(pc.list_value_length(values), 1)).as_py() or not pc.list_flatten(values).cast(
            domains.type
        ).equals(domains):
            message = "needs_review: conflicting or non-singleton record route"
            raise ContractError(message)
    for entry in pc.value_counts(domains).to_pylist():
        domain, n = entry["values"], entry["counts"]
        if domain not in DOMAIN_KEYS:
            message = "needs_review: unknown processing domain"
            raise ContractError(message)
        counts[domain] += n
        policies = pc.unique(
            pc.filter(batch["trace_active_domain_recipe_sha256"], pc.equal(domains, domain))
        ).to_pylist()
        if len(policies) != 1 or recipes.setdefault(domain, policies[0]) != policies[0]:
            message = "A physical shard cannot claim conflicting active route versions"
            raise ContractError(message)


def route_inventory(parquet: pq.ParquetFile) -> dict | None:
    """One bounded projection per row group, shared by all downstream views."""
    columns = {
        "primary_domain",
        "processing_domain",
        "trace_processing_routes",
        "trace_active_domain_recipe_sha256",
        "trace_l0_certificate_sha256",
    }
    if "trace_l0_file_receipt" in parquet.schema_arrow.names:
        columns.add("trace_l0_file_receipt")
    if "trace_route_variant" in parquet.schema_arrow.names:
        return None
    if not columns.issubset(parquet.schema_arrow.names) or not parquet.metadata.num_rows:
        return None

    recipes, groups = {}, []
    for group in range(parquet.num_row_groups):
        counts = Counter()
        for batch in parquet.iter_batches(
            row_groups=[group], columns=sorted(columns), batch_size=4096, use_threads=False
        ):
            domains = batch["processing_domain"]
            if "trace_l0_file_receipt" in columns:
                if pc.any(pc.equal(pc.is_valid(batch["trace_l0_certificate_sha256"]),
                                   pc.is_valid(batch["trace_l0_file_receipt"]))).as_py():
                    raise ContractError("Expected exactly one L0 binding per routed record")
            elif batch["trace_l0_certificate_sha256"].null_count:
                return None
            if any(batch[key].null_count for key in columns - {"trace_l0_certificate_sha256","trace_l0_file_receipt"}):
                return None
            _count_routes(batch, domains, recipes, counts)
        if sum(counts.values()) != parquet.metadata.row_group(group).num_rows:
            message = "Route index does not cover its row group"
            raise ContractError(message)
        groups.append(dict(counts))
    return {"groups": groups, "recipes": recipes}


def copy_file(reader: BinaryIO, writer: BinaryIO) -> str:
    """Try clone-on-write, never a hardlink. Unsupported filesystems get an independent byte copy."""
    import errno
    import shutil
    import sys

    if sys.platform.startswith("linux"):
        import fcntl

        try:
            fcntl.ioctl(writer.fileno(), 0x40049409, reader.fileno())  # Linux FICLONE
        except OSError as exc:
            if exc.errno not in {errno.EOPNOTSUPP, errno.EXDEV, errno.EINVAL, errno.ENOTTY, errno.ENOSYS, errno.EPERM}:
                raise
            writer.seek(0)
            writer.truncate()
            reader.seek(0)
        else:
            return "reflink"
    shutil.copyfileobj(reader, writer, length=1024 * 1024)
    return "copy"


def _indexed_inputs(snapshot: Snapshot, merge: bool) -> dict:
    app = snapshot.application
    files = {}
    for parent in app.inputs:
        meta = snapshot.store.verify(parent)["metadata"]
        if merge and meta["level"] != "L1":
            continue
        folder = snapshot.store.root / parent.relative_path
        with (folder / "files.jsonl").open() as inventory:
            for line in inventory:
                item = json.loads(line)
                if item["path"].startswith("data/") and (merge or item.get("route_index")):
                    files[str(folder / item["path"])] = (parent, item)
    return files


def _forward(snapshot: Snapshot, task: FileGroupTask, parent: ArtifactRef, item: dict, empty: bool) -> FileGroupTask:
    app = snapshot.application
    context = FragmentContext(
        snapshot.work.parent,
        app.application_id,
        snapshot.attempt_id,
        parent.artifact_id,
        "data",
        parent.manifest_sha256,
    )
    folder = new_fragment_folder(context)
    folder.mkdir()
    payload = folder / "data.parquet"
    original = Path(task.data[0])
    if empty:
        pq.write_table(pq.read_schema(original).empty_table(), payload, compression="zstd")
        method = "empty"
    else:
        with original.open("rb") as reader, payload.open("xb") as writer:
            method = copy_file(reader, writer)
    receipt = seal_fragment(context, task._metadata["project_partition_id"], payload, framework_task_id=task.task_id)
    if not empty and json.loads(receipt.read_bytes())["sha256"] != item["sha256"]:
        message = "Passthrough differs from the verified parent shard"
        raise ContractError(message)
    from dataclasses import replace

    return replace(
        task,
        data=[str(payload)],
        _metadata={
            **task._metadata,
            "project_fragment_receipt": str(receipt),
            "transfer_mode": method,
        },
    )


def reuse_files(snapshot: Snapshot, tasks: list[FileGroupTask]) -> tuple[list[FileGroupTask], list[FileGroupTask]]:
    app = snapshot.application
    op = app.operation
    merge = op.startswith("nemo_merge_sources:")
    assign = op.startswith("nemo_domain_routes")
    view = op.startswith("nemo_domain_view:routes:")
    if not (merge or assign or view) or not tasks:
        return tasks, []
    files = _indexed_inputs(snapshot, merge)
    waiting, ready = [], []
    for task in tasks:
        found = files.get(str(task.data[0])) if len(task.data) == 1 else None
        if found is None:
            waiting.append(task)
            continue
        parent, item = found
        if task._metadata["project_input_artifact_id"] != parent.artifact_id:
            message = "Passthrough partition has a different parent"
            raise ContractError(message)
        info = item.get("route_index")
        if assign:
            recipes = app.parameters["domain_plan"]["recipes"]
            if any(recipes.get(d, {}).get("sha256") != sha for d, sha in info["recipes"].items()):
                waiting.append(task)
                continue
        empty = False
        if view:
            domains = set(app.parameters["domains"])
            selected = [i for i, counts in enumerate(info["groups"]) if domains.intersection(counts)]
            if selected and not set(info["recipes"]).issubset(domains):
                task._metadata["project_view_groups"] = selected
                waiting.append(task)
                continue
            empty = not selected
        ready.append(_forward(snapshot, task, parent, item, empty))
    return waiting, ready
