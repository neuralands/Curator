# SPDX-License-Identifier: Apache-2.0
"""Project artifact transactions; execution and data transforms belong to NeMo."""

from __future__ import annotations

import json
import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .artifacts import ArtifactStore, Snapshot, capture_code, code_identity
from .automation import automation_settings
from .config import RECIPE_DIR, REPOSITORY, _bounds, _validate_sections
from .contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError, digest
from .execution_journal import OwnershipLostError, claimed_execution

if TYPE_CHECKING:
    from collections.abc import Callable


class TrackedRun(ABC):
    @abstractmethod
    def _run(self, until: str) -> dict[str, Any]:
        raise NotImplementedError

    def __init__(
        self,
        config: dict[str, Any],
        *,
        execution_mode: str,
        resume_run_id: str | None = None,
        execution_context: dict[str, Any] | None = None,
    ):
        self.automation = automation_settings(config)
        self.cancelled = threading.Event()
        self.coordinator_guard = lambda: None
        config = {**config, "automation": self.automation}
        self.config = config
        self.execution_mode = execution_mode
        execution = {"mode": execution_mode}
        if execution_mode.startswith("nemo_"):
            execution["executor_config"] = config.get("execution", {}).get("executor_config", {})
        if execution_context is not None:
            execution["contribution"] = execution_context
        if not (REPOSITORY / ".git").exists():
            msg = "Run the coordinator from an editable Git checkout so code and source snapshots can be captured"
            raise ContractError(msg)
        if Path(config["tracking_root"]).resolve().is_relative_to(REPOSITORY):
            msg = "Data, run outputs and checkpoints must be outside the source repository"
            raise ContractError(msg)
        _validate_sections(config)
        self.max_records, self.max_input_bytes = _bounds(config)
        self.store = ArtifactStore(config["tracking_root"])
        if resume_run_id:
            previous = self.store.run_info(resume_run_id)
            code, _, _ = capture_code(REPOSITORY, RECIPE_DIR)
            if previous["config"] != config or previous["code"] != code or previous.get("execution") != execution:
                msg = "Resume requires exactly the original configuration, code and dependencies"
                raise ContractError(msg)
            self.run_id = resume_run_id
        else:
            self.run_id = self.store.create_run(config, REPOSITORY, RECIPE_DIR, execution=execution)
        self.resuming = resume_run_id is not None

    def _execute(
        self,
        operation: str,
        parameters: dict[str, Any],
        inputs: tuple[ArtifactRef, ...],
        callback: Callable[[Snapshot], dict[str, Any]],
        source_slug: str | None = None,
    ) -> ArtifactRef:
        from .orchestration import OperationRunner

        return OperationRunner(self).execute(operation, parameters, inputs, callback, source_slug)

    def _ingest(self, source: dict[str, Any], inventory: list[dict[str, Any]]) -> ArtifactRef:
        snapshot_id = "snapshot_" + digest(
            {"source": source["source_id"], "revision": source.get("revision"), "files": inventory}
        )
        parameters = {
            "source_id": source["source_id"],
            "revision": source.get("revision"),
            "files": inventory,
            "data_types": source.get("data_types", ["other"]),
            "language": source.get("language"),
            "role": source.get("role", "training"),
            "upstream_level": source.get("upstream_level"),
        }

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            for item, filename in zip(inventory, sorted(source["files"]), strict=True):
                snapshot.copy_raw(Path(filename), f"{item['file_order']:06d}-{item['name']}", item["sha256"])
            provenance = {
                **parameters,
                "source_snapshot_id": snapshot_id,
                "actual_input_paths": source["files"],
                "upstream_level": source.get("upstream_level"),
                "role": source.get("role", "training"),
                "data_types": source.get("data_types", ["other"]),
                "language": source.get("language"),
                "level": "L0",
                "level_schema_version": LEVEL_SCHEMA_VERSION,
            }
            (snapshot.work / ".provenance.json").write_text(
                json.dumps(provenance, ensure_ascii=False, indent=2) + "\n"
            )
            return provenance

        return self._execute(
            "ingest:" + source["source_id"], parameters, (), apply, "source_" + digest(source["source_id"])[:16]
        )

    def run(self, until: str = "verify") -> dict[str, Any]:
        try:
            with claimed_execution(self.store, self.run_id, "coordinator:" + self.run_id, self.automation) as owner:
                self.coordinator_guard = owner.assert_owned
                return self._run(until)
        except BaseException as exc:
            self.cancelled.set()
            self.store.event(
                self.run_id,
                "run_cancelled" if isinstance(exc, KeyboardInterrupt) else "run_failed",
                error_type=type(exc).__name__,
                message=str(exc),
            )
            raise

    def assert_publishable(self) -> None:
        if self.cancelled.is_set():
            msg = "The coordinator cancelled this operation; publication is prohibited"
            raise OwnershipLostError(msg)
        self.coordinator_guard()
        self.assert_frozen_request()

    def assert_frozen_request(self) -> None:
        frozen = self.store.run_info(self.run_id)
        current, _, _ = capture_code(REPOSITORY, RECIPE_DIR)
        if self.config != frozen["config"] or code_identity(current) != code_identity(frozen["code"]):
            msg = "Configuration, source or recorded dependencies changed during the run; start a new run"
            raise ContractError(msg)

    def _finish(self, refs: list[ArtifactRef], status: str) -> dict[str, Any]:
        result = {
            "pipeline_run_id": self.run_id,
            "execution_mode": self.execution_mode,
            "level_schema_version": LEVEL_SCHEMA_VERSION,
            "artifact_levels": {ref.artifact_id: self.store.verify(ref)["metadata"].get("level") for ref in refs},
            "status": status,
            "artifacts": [ref.to_dict() for ref in refs],
            "downstream_execution": "not_started",
            "verification_io": dict(self.store.verification_metrics),
        }
        self.store.event(self.run_id, "run_boundary", **{k: v for k, v in result.items() if k != "pipeline_run_id"})
        return result
