# SPDX-License-Identifier: Apache-2.0
"""Immutable node events and exclusive ownership without timeout-based stealing."""

from __future__ import annotations

import json
import math
import os
import socket
import threading
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Self

from curator_pretrain.core.artifacts import _json_new, _now
from curator_pretrain.core.contracts import ContractError, digest, new_id, validate_id

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from curator_pretrain.core.artifacts import ArtifactStore


class ExecutionBlockedError(ContractError):
    """A live or unproven owner prevents this computation from starting."""


class OwnershipLostError(ContractError):
    """An operation is no longer authorized to publish."""


class ExecutionJournal:
    def __init__(self, store: ArtifactStore, run_id: str):
        self.store, self.run_id = store, validate_id(run_id)

    def record(self, node_id: str, state: str, **details: object) -> None:
        folder = self.store.root / "runs" / self.run_id / "nodes" / validate_id(node_id)
        number = len(list(folder.glob("*.json")))
        while True:
            try:
                _json_new(
                    folder / f"{number:09d}.json", {"time": _now(), "node_id": node_id, "state": state, **details}
                )
                break
            except FileExistsError:
                number += 1

    @staticmethod
    def status(root: Path, run_id: str) -> dict[str, Any]:
        folder = root.resolve(strict=True) / "runs" / validate_id(run_id)
        if not (folder / "run.json").is_file():
            msg = "Unknown run; status inspection does not create a tracking root"
            raise ContractError(msg)
        nodes = {}
        for node in sorted((folder / "nodes").glob("*")):
            events = [json.loads(path.read_text()) for path in sorted(node.glob("*.json"))]
            if events:
                nodes[node.name] = {**events[-1], "events": events}
        run_events = [json.loads(path.read_text()) for path in (folder / "events").glob("*.json")]
        partitions = [event for event in run_events if event.get("event") == "partitions_planned"]
        return {
            "pipeline_run_id": run_id,
            "nodes": nodes,
            "last_run_event": max(run_events, key=lambda event: event["time"]) if run_events else None,
            "partition_attempts": sorted(partitions, key=lambda event: event["time"]),
        }


class ExecutionClaim:
    """Atomic hard-link creation; stale claims block until explicitly reconciled."""

    def __init__(self, store: ArtifactStore, run_id: str, key: str, *, heartbeat_s: float = 10):
        if isinstance(heartbeat_s, bool) or not math.isfinite(heartbeat_s) or heartbeat_s <= 0:
            msg = "Heartbeat interval must be a positive finite number of seconds"
            raise ContractError(msg)
        self.store, self.run_id = store, run_id
        self.key, self.token = digest(key), new_id("owner")
        self.path = store.root / "claims" / f"{self.key}.json"
        self.heartbeat = store.root / "runs" / run_id / "heartbeats" / f"{self.token}.json"
        self.interval = heartbeat_s
        self.stopped = threading.Event()
        self.lost = threading.Event()
        self.thread: threading.Thread | None = None
        self.owner = {
            "token": self.token,
            "pipeline_run_id": run_id,
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "logical_key": key,
            "job_name": os.environ.get("CRATER_JOB_NAME") or os.environ.get("POD_NAME"),
            "created_at": _now(),
            "takeover": "disabled",
        }

    def assert_owned(self) -> None:
        try:
            owner = json.loads(self.path.read_text())
        except (OSError, ValueError) as exc:
            msg = "Execution ownership disappeared; publication is prohibited"
            raise OwnershipLostError(msg) from exc
        if self.lost.is_set() or owner != self.owner:
            msg = "Execution owner changed or heartbeat failed; publication is prohibited"
            raise OwnershipLostError(msg)

    def _beat(self) -> None:
        while not self.stopped.wait(self.interval):
            try:
                self.assert_owned()
                temporary = self.heartbeat.with_name(new_id("heartbeat") + ".json")
                _json_new(temporary, {**self.owner, "heartbeat_at": _now()})
                os.replace(temporary, self.heartbeat)
            except (OSError, ContractError):
                self.lost.set()
                return

    def __enter__(self) -> Self:
        try:
            _json_new(self.path, self.owner)
        except FileExistsError as exc:
            msg = "resource_unavailable: another or unproven coordinator owns this computation; automatic takeover is disabled"
            raise ExecutionBlockedError(msg) from exc
        try:
            self.heartbeat.parent.mkdir(parents=True, exist_ok=True)
            _json_new(self.heartbeat, {**self.owner, "heartbeat_at": _now()})
            self.thread = threading.Thread(target=self._beat, name=f"curator-{self.token}", daemon=True)
            self.thread.start()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_exc: object) -> None:
        self.stopped.set()
        if self.thread is not None:
            self.thread.join()
        try:
            if json.loads(self.path.read_text()) == self.owner:
                self.path.unlink()
        except FileNotFoundError:
            pass


@contextmanager
def claimed_execution(store: ArtifactStore, run_id: str, key: str, settings: dict) -> Iterator[ExecutionClaim]:
    deadline = time.monotonic() + settings["claim_wait_timeout_s"]
    while True:
        claim = ExecutionClaim(store, run_id, key, heartbeat_s=settings["heartbeat_interval_s"])
        try:
            claim.__enter__()
        except ExecutionBlockedError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(min(settings["poll_interval_s"], max(0, deadline - time.monotonic())))
        else:
            try:
                yield claim
            finally:
                claim.__exit__()
            return
