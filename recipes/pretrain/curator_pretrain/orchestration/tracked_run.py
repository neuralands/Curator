# SPDX-License-Identifier: Apache-2.0
"""Project artifact transactions; execution and data transforms belong to NeMo."""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.artifacts import ArtifactStore, Snapshot, capture_code, code_identity
from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError
from curator_pretrain.infra.execution_journal import OwnershipLostError, claimed_execution
from curator_pretrain.orchestration.automation import automation_settings
from curator_pretrain.orchestration.config import _bounds, _validate_sections
from curator_pretrain.shared.paths import RECIPE_DIR, REPOSITORY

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
        from curator_pretrain.infra.artifact_io import effective_read_rows

        self.store = ArtifactStore(
            config["tracking_root"],
            share_file_checks=self.automation["input_verification"] == "run",
            read_batch_rows=effective_read_rows(config, config["artifact_io"]["parquet_batch_rows"]),
        )
        self.store.read_row_cap = config["artifact_io"]["parquet_batch_rows"]
        self.store.read_byte_cap = config["execution"]["batch_decoded_bytes"]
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
        from curator_pretrain.infra.operation_runner import OperationRunner

        context = getattr(self, "domain_execution", None)
        if context is not None and not operation.startswith(("ingest:", "import_l0:")):
            operation += ":domain=" + context["domain"]
            parameters = {**parameters, "domain_execution": context}
        if getattr(self, "df_only", False):
            operation += ":df_only"
        return OperationRunner(self).execute(operation, parameters, inputs, callback, source_slug)

    def _ingest(self, source: dict[str, Any], inventory: list[dict[str, Any]]) -> ArtifactRef:
        from curator_pretrain.stages.s01_normalize.ingestion import ingest_source

        return ingest_source(self, source, inventory)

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
        if getattr(self, "domain_parent", None) is not None:
            if self.config != self.domain_config_snapshot:
                msg = "Effective Domain settings changed during execution"
                raise ContractError(msg)
            self.domain_parent.assert_frozen_request()
            return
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
            "artifact_levels": {ref.artifact_id: self.store.audit(ref)["metadata"].get("level") for ref in refs},
            "status": status,
            "artifacts": [ref.to_dict() for ref in refs],
            "downstream_execution": "not_started",
            "verification_io": dict(self.store.verification_metrics),
        }
        session = getattr(self, "native_session", None)
        if session is not None:
            result["native_driver_lock"] = dict(session.metrics)
        self.store.event(self.run_id, "run_boundary", **{k: v for k, v in result.items() if k != "pipeline_run_id"})
        return result
