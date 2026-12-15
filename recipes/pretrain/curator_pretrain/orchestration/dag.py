# SPDX-License-Identifier: Apache-2.0
"""A bounded dependency coordinator; data execution stays in NeMo callbacks."""

from __future__ import annotations

import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.infra.execution_journal import ExecutionJournal

if TYPE_CHECKING:
    from collections.abc import Callable

    from curator_pretrain.orchestration.tracked_run import TrackedRun


class DependencyBlockedError(ContractError):
    def __init__(self, reason: str, message: str):
        self.reason = reason
        super().__init__(message)


@dataclass(frozen=True)
class Node:
    name: str
    dependencies: tuple[str, ...]
    execute: Callable[[dict[str, Any]], Any]


class DependencyGraph:
    def __init__(self, run: TrackedRun, nodes: list[Node]):
        self.run = run
        self.journal = ExecutionJournal(run.store, run.run_id)
        self.nodes = {node.name: node for node in nodes}
        self.ready_at = {}
        if len(self.nodes) != len(nodes) or any(set(node.dependencies) - self.nodes.keys() for node in nodes):
            msg = "DAG nodes must be unique and every dependency must be declared"
            raise ContractError(msg)
        remaining, reachable = set(self.nodes), set()
        while ready := {name for name in remaining if set(self.nodes[name].dependencies) <= reachable}:
            reachable.update(ready)
            remaining -= ready
        if remaining:
            msg = "The requested dependency graph contains a cycle"
            raise ContractError(msg)

    def _record(self, name: str, state: str, **details: object) -> None:
        self.journal.record("graph_" + digest(name), state, graph_node=name, **details)

    def execute(self) -> dict[str, Any]:
        values, outcomes, pending, running = {}, {}, set(self.nodes), {}
        self.started = time.monotonic()
        for node in self.nodes.values():
            self._record(node.name, "planned", dependencies=list(node.dependencies))
        with ThreadPoolExecutor(max_workers=self.run.automation["max_ready_nodes"]) as executor:
            try:
                while pending or running:
                    self._submit(executor, pending, running, values, outcomes)
                    if not running:
                        continue
                    completed, _ = wait(
                        running, timeout=self.run.automation["poll_interval_s"], return_when=FIRST_COMPLETED
                    )
                    for future in completed:
                        name = running.pop(future)
                        try:
                            values[name] = future.result()
                        except DependencyBlockedError as exc:
                            outcomes[name] = {"state": "blocked", "reason": exc.reason, "message": str(exc)}
                        except Exception as exc:  # noqa: BLE001 -- A failed node must not cancel independent nodes.
                            outcomes[name] = {
                                "state": "failed",
                                "reason": "execution_failure",
                                "error_type": type(exc).__name__,
                                "message": str(exc),
                            }
                        else:
                            outcomes[name] = {"state": "committed"}
                        self._record(
                            name, outcomes[name]["state"], **{k: v for k, v in outcomes[name].items() if k != "state"}
                        )
            except BaseException:
                self.run.cancelled.set()
                for future in running:
                    future.cancel()
                raise
        return {"values": values, "outcomes": outcomes}

    def _submit(self, executor: ThreadPoolExecutor, pending: set, running: dict, values: dict, outcomes: dict) -> None:
        now = time.monotonic()
        for name in pending:
            if all(dep in values for dep in self.nodes[name].dependencies):
                self.ready_at.setdefault(name, now)
        # FIFO by readiness, with deterministic ties. No late large source
        # can indefinitely displace an already runnable small source.
        for name in sorted(pending, key=lambda k: (self.ready_at.get(k, float("inf")), k)):
            dependencies = self.nodes[name].dependencies
            failed = [
                dependency
                for dependency in dependencies
                if outcomes.get(dependency, {}).get("state") in {"blocked", "failed"}
            ]
            if failed:
                outcomes[name] = {"state": "blocked", "reason": "missing_input", "dependencies": failed}
                self._record(name, "blocked", reason="missing_input", dependencies=failed)
                pending.remove(name)
            elif (
                all(dependency in values for dependency in dependencies)
                and len(running) < self.run.automation["max_ready_nodes"]
            ):
                self._record(
                    name,
                    "ready",
                    dependency_s=self.ready_at[name] - self.started,
                    queue_s=time.monotonic() - self.ready_at[name],
                    in_flight=len(running),
                )
                inputs = {dependency: values[dependency] for dependency in dependencies}
                running[executor.submit(self._invoke, name, inputs)] = name
                pending.remove(name)

    def _invoke(self, name: str, inputs: dict) -> object:
        start = time.monotonic()
        self.run.store.event(self.run.run_id, "dag_started", node=name, unix_ns=time.time_ns())
        try:
            return self.nodes[name].execute(inputs)
        finally:
            self.run.store.event(
                self.run.run_id, "dag_finished", node=name, unix_ns=time.time_ns(), wall_s=time.monotonic() - start
            )
