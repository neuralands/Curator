# SPDX-License-Identifier: Apache-2.0
"""Project artifact transactions; execution and data transforms belong to NeMo."""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .artifacts import ArtifactStore, Snapshot, capture_code
from .config import RECIPE_DIR, REPOSITORY, _bounds, _validate_sections
from .contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError, digest, file_sha256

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
        app = None
        if self.resuming:
            folder = self.store.root / "runs" / self.run_id / "applications"
            for path in folder.glob("*/application.json"):
                existing = self.store.load_application(self.run_id, path.parent.name)
                if existing.operation != operation:
                    continue
                if existing.parameters != parameters or existing.inputs != inputs:
                    msg = "Resume input contents or operation parameters changed; start a new run"
                    raise ContractError(msg)
                app = existing
                target = self.store.root / app.relative_path
                if (target / "_SUCCESS").exists():
                    ref = ArtifactRef(app.artifact_id, app.relative_path, file_sha256(target / "manifest.json"))
                    self.store.verify(ref)
                    self.store.register(ref)
                    return ref
        app = app or self.store.new_application(self.run_id, operation, parameters, inputs, source_slug)
        snapshot = self.store.start_attempt(app)
        try:
            metadata = callback(snapshot)
            return snapshot.commit({"execution_mode": self.execution_mode, **metadata})
        except BaseException as exc:
            self.store.event(
                self.run_id,
                "attempt_cancelled" if isinstance(exc, KeyboardInterrupt) else "attempt_failed",
                application_id=app.application_id,
                attempt_id=snapshot.attempt_id,
                error_type=type(exc).__name__,
                message=str(exc),
            )
            raise

    def _ingest(self, source: dict[str, Any], inventory: list[dict[str, Any]]) -> ArtifactRef:
        snapshot_id = "snapshot_" + digest(
            {"source": source["source_id"], "revision": source.get("revision"), "files": inventory}
        )
        parameters = {"source_id": source["source_id"], "revision": source.get("revision"), "files": inventory}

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
            return self._run(until)
        except BaseException as exc:
            self.store.event(
                self.run_id,
                "run_cancelled" if isinstance(exc, KeyboardInterrupt) else "run_failed",
                error_type=type(exc).__name__,
                message=str(exc),
            )
            raise

    def _finish(self, refs: list[ArtifactRef], status: str) -> dict[str, Any]:
        result = {
            "pipeline_run_id": self.run_id,
            "execution_mode": self.execution_mode,
            "level_schema_version": LEVEL_SCHEMA_VERSION,
            "artifact_levels": {ref.artifact_id: self.store.verify(ref)["metadata"].get("level") for ref in refs},
            "status": status,
            "artifacts": [ref.to_dict() for ref in refs],
            "downstream_execution": "not_started",
        }
        self.store.event(self.run_id, "run_boundary", **{k: v for k, v in result.items() if k != "pipeline_run_id"})
        return result
