# SPDX-License-Identifier: Apache-2.0
"""Bounded Ray dispatch for independent train→evaluate trials, without phase barriers.

The callback uses the project's training/evaluation adapters. This module only
owns resource slots and deadlines; it cannot approve a mixture or a checkpoint.
"""

from __future__ import annotations

import math
import time
from collections import deque
from copy import deepcopy
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, canonical_json

if TYPE_CHECKING:
    from collections.abc import Callable

SETTINGS = {
    "workers",
    "cpus_per_worker",
    "gpus_per_worker",
    "queue_timeout_s",
    "trial_timeout_s",
    "poll_interval_s",
    "max_worker_restarts",
}


def validate_scheduling(settings: dict[str, Any]) -> None:
    if not isinstance(settings, dict) or set(settings) != SETTINGS:
        msg = "Proxy scheduling requires the complete versioned stage-4 settings"
        raise ContractError(msg)
    for key in ("workers", "max_worker_restarts"):
        if type(settings[key]) is not int or settings[key] < (1 if key == "workers" else 0):
            msg = f"Invalid proxy scheduling integer: {key}"
            raise ContractError(msg)
    for key in SETTINGS - {"workers", "max_worker_restarts"}:
        value = settings[key]
        if (
            type(value) not in (int, float)
            or not math.isfinite(value)
            or value < (0 if key == "gpus_per_worker" else 1e-12)
        ):
            msg = f"Invalid proxy scheduling resource/deadline: {key}"
            raise ContractError(msg)
    if settings["gpus_per_worker"] not in {0, 1}:
        msg = "Independent single-GPU trials reserve one whole GPU; zero is for CPU validation"
        raise ContractError(msg)


class _TrialWorker:
    def __init__(self, execute: Callable[[dict], dict]):
        self.execute = execute

    def ready(self) -> str:
        import ray

        return str(ray.get_runtime_context().get_node_id())

    def run(self, trial: dict) -> dict:
        return self.execute(trial)


def dispatch_trials(  # noqa: C901,PLR0912
    trials: list[dict[str, Any]],
    execute: Callable[[dict], dict],
    settings: dict[str, Any],
    *,
    on_result: Callable[[dict], None],
) -> list[dict[str, Any]]:
    """Dispatch a bounded plan to an existing Ray cluster and persist each result.

    Each trial needs a unique ``trial_id`` and frozen adapter/input configuration.
    ``execute`` runs both training and evaluation and must supervise subprocesses
    inside its Ray worker. ``on_result`` persists a Parquet report through the
    artifact API before that worker takes its next trial. Failures are reported,
    never converted to scores or automatically retried from a different seed.
    """
    import ray

    validate_scheduling(settings)
    identities = [trial.get("trial_id") for trial in trials]
    if (
        not callable(execute)
        or not callable(on_result)
        or any(not isinstance(x, str) or not x for x in identities)
        or len(set(identities)) != len(identities)
    ):
        msg = "Proxy trials need unique IDs, an execution adapter and a report writer"
        raise ContractError(msg)
    canonical_json(trials)
    if not ray.is_initialized():
        msg = "Connect the existing NeMo RayClient before dispatching proxy trials"
        raise ContractError(msg)
    waiting, slots, results = deque(deepcopy(trials)), {}, []
    worker_type = ray.remote(_TrialWorker).options(
        num_cpus=settings["cpus_per_worker"], num_gpus=settings["gpus_per_worker"], max_restarts=0, max_task_retries=0
    )

    def start(slot_id: int, restarts: int) -> None:
        actor = worker_type.remote(execute)
        slots[slot_id] = {
            "actor": actor,
            "ref": actor.ready.remote(),
            "state": "queued",
            "since": time.monotonic(),
            "restarts": restarts,
            "node_id": None,
        }

    def record(
        trial: dict, status: str, *, value: object = None, error: str | None = None, node_id: str | None = None
    ) -> None:
        report = {"trial_id": trial["trial_id"], "status": status, "result": value, "error": error, "node_id": node_id}
        on_result(deepcopy(report))
        results.append(report)

    try:
        for index in range(min(settings["workers"], len(waiting))):
            start(index, 0)
        while slots and (waiting or any(slot["state"] == "running" for slot in slots.values())):
            references = {slot["ref"]: index for index, slot in slots.items()}
            completed, _ = ray.wait(list(references), num_returns=1, timeout=settings["poll_interval_s"])
            for reference in completed:
                index = references[reference]
                slot = slots[index]
                try:
                    value = ray.get(reference)
                except ray.exceptions.RayError as exc:
                    if slot["state"] == "running":
                        record(slot["trial"], "failed", error=f"{type(exc).__name__}: {exc}", node_id=slot["node_id"])
                    _retire_slot(ray, slots, index, settings, start, bool(waiting))
                    continue
                if slot["state"] == "running":
                    record(slot["trial"], "completed", value=value, node_id=slot["node_id"])
                else:
                    slot["node_id"] = value
                if waiting:
                    slot.update(trial=waiting.popleft(), state="running", since=time.monotonic())
                    slot["ref"] = slot["actor"].run.remote(slot["trial"])
                else:
                    ray.kill(slot["actor"], no_restart=True)
                    del slots[index]
            _expire_slots(ray, slots, settings, record, start, bool(waiting))
        while waiting:
            record(
                waiting.popleft(),
                "queue_timeout",
                error="No resource slot became available within its bounded restart/deadline policy",
            )
    finally:
        for slot in slots.values():
            ray.kill(slot["actor"], no_restart=True)
    return results


def _retire_slot(ray: Any, slots: dict, index: int, settings: dict, start: Callable, waiting: bool) -> None:  # noqa: ANN401,PLR0913
    slot = slots.pop(index)
    ray.kill(slot["actor"], no_restart=True)
    if waiting and slot["restarts"] < settings["max_worker_restarts"]:
        start(index, slot["restarts"] + 1)


def _expire_slots(ray: Any, slots: dict, settings: dict, record: Callable, start: Callable, waiting: bool) -> None:  # noqa: ANN401,PLR0913
    now = time.monotonic()
    for index, slot in list(slots.items()):
        deadline = settings["trial_timeout_s"] if slot["state"] == "running" else settings["queue_timeout_s"]
        if now - slot["since"] <= deadline:
            continue
        ready, _ = ray.wait([slot["ref"]], timeout=0)
        if ready:
            continue
        if slot["state"] == "running":
            record(slot["trial"], "timed_out", error="Trial exceeded its execution deadline", node_id=slot["node_id"])
        _retire_slot(ray, slots, index, settings, start, waiting)
