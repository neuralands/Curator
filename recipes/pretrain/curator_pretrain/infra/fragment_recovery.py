# SPDX-License-Identifier: Apache-2.0
"""Adopt complete immutable worker bundles without changing old receipts."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import _json_new
from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.infra.fragments import FragmentContext, new_fragment_folder, seal_fragment

if TYPE_CHECKING:
    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.core.artifacts import Snapshot


def _plan(snapshot: Snapshot, tasks: list[FileGroupTask], channels: tuple[str, ...]) -> dict:
    app = snapshot.application
    planned = {
        task._metadata["project_partition_id"]: {
            "input_artifact_id": task._metadata["project_input_artifact_id"],
            "files": task.data,
            "partition_metadata": {
                key: value
                for key, value in task._metadata.items()
                if key.startswith("project_") and not key.endswith("_receipt")
            },
        }
        for task in tasks
    }
    if len(planned) != len(tasks) or len(set(channels)) != len(channels) or "data" not in channels:
        msg = "Checkpoint plans require unique logical tasks and a complete channel declaration"
        raise ContractError(msg)
    return {
        "schema_version": "partition-checkpoint-v1",
        "step_fingerprint": app.reuse_fingerprint or app.recipe_fingerprint,
        "inputs": [ref.to_dict() for ref in app.inputs],
        "tasks": planned,
        "required_channels": sorted(channels),
    }


def _previous_attempts(snapshot: Snapshot) -> list[Path]:
    app = snapshot.application
    applications = {(app.pipeline_run_id, app.application_id)}
    mode = snapshot.store.run_info(app.pipeline_run_id)["config"]["automation"]["cache_mode"]
    if app.reuse_fingerprint and mode == "verified":
        from curator_pretrain.core.reuse import FINGERPRINT_SCHEMA

        folder = snapshot.store.root / "cache" / FINGERPRINT_SCHEMA / app.reuse_fingerprint / "requests"
        for path in sorted(folder.glob("*.json")):
            value = json.loads(path.read_text())
            previous = snapshot.store.load_application(value["pipeline_run_id"], value["application_id"])
            if (
                previous.reuse_identity == app.reuse_identity
                and not (snapshot.store.root / previous.relative_path / "_SUCCESS").exists()
            ):
                applications.add((previous.pipeline_run_id, previous.application_id))
    result = []
    for run_id, application_id in sorted(applications):
        folder = snapshot.store.root / "runs" / run_id / "applications" / application_id / "attempts"
        result.extend(
            path
            for path in sorted(folder.glob("*"))
            if path.is_dir() and path.resolve() != snapshot.work.parent.resolve()
        )
    return result


def _checkpoint_json(path: Path) -> dict | None:
    try:
        value = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _payload_valid(path: Path, receipt: dict) -> bool:
    if not isinstance(receipt.get("payload"), str) or type(receipt.get("rows")) is not int:
        return False
    payload = path.parent / receipt["payload"]
    if payload.is_symlink() or payload.parent.resolve() != path.parent.resolve():
        msg = "Checkpoint payload escapes its producer directory"
        raise ContractError(msg)
    try:
        return (
            file_sha256(payload) == receipt.get("sha256")
            and pq.ParquetFile(payload).metadata.num_rows == receipt["rows"]
        )
    except (OSError, ValueError):
        return False


def _bundles(attempt: Path, plan: dict) -> dict[str, dict[str, tuple[Path, dict]]]:
    plan_file = attempt / "partition-plan.json"
    if _checkpoint_json(plan_file) != plan:
        return {}
    plan_hash = file_sha256(plan_file)
    bundles: dict[str, dict] = {}
    for path in sorted((attempt / "fragments").glob("*/receipt.json")):
        if path.is_symlink() or not path.resolve(strict=True).is_relative_to(
            (attempt / "fragments").resolve(strict=True)
        ):
            msg = "A checkpoint receipt escapes its producer attempt"
            raise ContractError(msg)
        receipt = _checkpoint_json(path)
        if receipt is None:
            continue
        task, channel = receipt.get("task_id"), receipt.get("channel")
        if task not in plan["tasks"] or channel not in plan["required_channels"]:
            msg = "An old checkpoint contains an unknown task or output channel"
            raise ContractError(msg)
        if (
            receipt.get("partition_plan_sha256") != plan_hash
            or receipt.get("partition_contract_sha256") != digest(plan["tasks"][task])
            or receipt.get("attempt_id") != attempt.name
            or receipt.get("application_id") != attempt.parent.parent.name
            or receipt.get("input_artifact_id") != plan["tasks"][task]["input_artifact_id"]
            or receipt.get("output_order")
            != plan["tasks"][task].get("partition_metadata", {}).get("project_output_order")
        ):
            msg = "Checkpoint receipt does not belong to its sealed producer/task plan"
            raise ContractError(msg)
        if not _payload_valid(path, receipt):
            continue
        bundle = bundles.setdefault(task, {})
        if channel in bundle:
            msg = "Duplicate checkpoint receipts claim the same producer task/channel"
            raise ContractError(msg)
        bundle.setdefault(channel, (path, receipt))
    return {task: bundle for task, bundle in bundles.items() if set(bundle) == set(plan["required_channels"])}


def recover_tasks(
    snapshot: Snapshot, tasks: list[FileGroupTask], channels: tuple[str, ...]
) -> tuple[list[FileGroupTask], list[FileGroupTask]]:
    """Persist the full plan before workers run; recover only complete task bundles."""
    from nemo_curator.tasks import FileGroupTask

    plan = _plan(snapshot, tasks, channels)
    _json_new(snapshot.work.parent / "partition-plan.json", plan)
    _json_new(snapshot.work / "partition-plan.json", plan)
    recovered = {}
    for attempt in _previous_attempts(snapshot):
        for task_id, bundle in _bundles(attempt, plan).items():
            if task_id in recovered and {channel: receipt["sha256"] for channel, (_, receipt) in bundle.items()} != {
                channel: receipt["sha256"] for channel, (_, receipt) in recovered[task_id].items()
            }:
                msg = "Different attempts produced incompatible complete checkpoints for the same task"
                raise ContractError(msg)
            recovered.setdefault(task_id, bundle)
    pending, outputs = [], []
    for task in tasks:
        identity = task._metadata["project_partition_id"]
        if identity not in recovered:
            pending.append(task)
            continue
        snapshot.publication_guard()
        metadata = dict(task._metadata)
        for channel, (old_path, receipt) in recovered[identity].items():
            context = FragmentContext(
                snapshot.work.parent,
                snapshot.application.application_id,
                snapshot.attempt_id,
                receipt["input_artifact_id"],
                channel,
            )
            folder = new_fragment_folder(context)
            folder.mkdir()
            payload = folder / "data.parquet"
            old_receipt_hash = file_sha256(old_path)
            shutil.copyfile(old_path.parent / receipt["payload"], payload)
            if (
                file_sha256(payload) != receipt["sha256"]
                or file_sha256(old_path.parent / receipt["payload"]) != receipt["sha256"]
                or file_sha256(old_path) != old_receipt_hash
            ):
                msg = "A checkpoint changed while being adopted"
                raise ContractError(msg)
            new_path = seal_fragment(
                context,
                identity,
                payload,
                adopted_from={
                    "receipt_path": str(old_path.relative_to(snapshot.store.root)),
                    "receipt": receipt,
                    "receipt_sha256": old_receipt_hash,
                    "application_id": receipt["application_id"],
                    "attempt_id": receipt["attempt_id"],
                    "payload_sha256": receipt["sha256"],
                    "step_fingerprint": plan["step_fingerprint"],
                },
            )
            key = "project_fragment_receipt" if channel == "data" else f"project_{channel}_receipt"
            metadata[key] = str(new_path)
        outputs.append(
            FileGroupTask(
                dataset_name=task.dataset_name,
                data=[str(Path(metadata["project_fragment_receipt"]).parent / "data.parquet")],
                _metadata=metadata,
            )
        )
    snapshot.store.event(
        snapshot.application.pipeline_run_id,
        "partitions_planned",
        application_id=snapshot.application.application_id,
        attempt_id=snapshot.attempt_id,
        planned=len(tasks),
        adopted=len(outputs),
        pending=len(pending),
        plan_sha256=file_sha256(snapshot.work.parent / "partition-plan.json"),
    )
    return pending, outputs
