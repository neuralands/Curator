# SPDX-License-Identifier: Apache-2.0
"""Coordinate existing NeMo operation callbacks, immutable reuse and recovery."""

from __future__ import annotations

import errno
import time
from contextlib import nullcontext
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ArtifactRef, ContractError, file_sha256
from curator_pretrain.core.reuse import CacheConflictError, ReuseCache, ReuseRequest, request_identity
from curator_pretrain.infra.execution_journal import ExecutionBlockedError, ExecutionJournal, claimed_execution

if TYPE_CHECKING:
    from collections.abc import Callable

    from curator_pretrain.core.artifacts import Application
    from curator_pretrain.infra.execution_journal import ExecutionClaim
    from curator_pretrain.orchestration.tracked_run import TrackedRun


class OperationRunner:
    def __init__(self, run: TrackedRun):
        self.run = run
        self.store = run.store
        self.settings = run.automation
        self.cache = ReuseCache(self.store)
        self.journal = ExecutionJournal(self.store, run.run_id)

    def execute(
        self,
        operation: str,
        parameters: dict,
        inputs: tuple[ArtifactRef, ...],
        callback: Callable,
        source_slug: str | None = None,
    ) -> ArtifactRef:
        self.run.assert_frozen_request()
        executor = (
            getattr(self.run, "stream_tail_checks", None)
            if operation.startswith(("stream:mark_partition:", "stream:mark:", "stream:decisions:", "stream:diagnostic:"))
            else None
        )
        request = request_identity(
            self.store, self.run.run_id, operation, parameters, inputs, callback, code_verified=True,
            executor=executor,
        )
        # Identity can use the caller's operation-local manifest. Only independent
        # input checks and the fresh pre-publication audit may borrow idle workers.
        if executor is None and (checks := getattr(self.run, "private_parent_checks", None)) is not None:
            executor = checks(operation)
        node = "node_" + request.fingerprint
        self.journal.record(
            node,
            "planned",
            operation=operation,
            fingerprint=request.fingerprint,
            inputs=[ref.to_dict() for ref in inputs],
            reuse_identity=request.identity,
            cacheable=request.cacheable,
            reuse_reason=request.reason,
        )
        app = self._resume(operation, parameters, inputs)
        if app is not None and (ref := self._published(app)) is not None:
            return self._accepted(node, request, ref, "explicit_resume")
        if self.settings["cache_mode"] == "verified" and (ref := self._cache_hit(node, request)) is not None:
            return ref
        self.journal.record(node, "ready", operation=operation)
        try:
            with claimed_execution(self.store, self.run.run_id, request.fingerprint, self.settings) as owner:
                self.journal.record(node, "claimed", owner_token=owner.token)
                if self.settings["cache_mode"] == "verified" and (ref := self._cache_hit(node, request)) is not None:
                    return ref
                app = app or self.store.new_application(
                    self.run.run_id,
                    operation,
                    parameters,
                    inputs,
                    source_slug,
                    reuse_identity=request.identity
                    if request.cacheable and self.settings["cache_mode"] != "off"
                    else None,
                )
                if app.reuse_identity is not None:
                    self.cache.record_request(request, app)
                return self._compute(node, request, app, callback, owner, executor)
        except ExecutionBlockedError as exc:
            if self.settings["cache_mode"] == "verified" and (ref := self._cache_hit(node, request)) is not None:
                return ref
            self.journal.record(node, "blocked", reason="resource_unavailable", message=str(exc))
            raise

    def _resume(self, operation: str, parameters: dict, inputs: tuple[ArtifactRef, ...]) -> Application | None:
        found = []
        if self.run.resuming:
            folder = self.store.root / "runs" / self.run.run_id / "applications"
            for path in folder.glob("*/application.json"):
                existing = self.store.load_application(self.run.run_id, path.parent.name)
                if existing.operation != operation:
                    continue
                if existing.parameters != parameters or existing.inputs != inputs:
                    msg = "Resume input contents or operation parameters changed; start a new run"
                    raise ContractError(msg)
                found.append(existing)
        if len(found) > 1:
            msg = "Resume found multiple applications for the same logical operation"
            raise ContractError(msg)
        return found[0] if found else None

    def _published(self, app: Application) -> ArtifactRef | None:
        target = self.store.root / app.relative_path
        if not (target / "_SUCCESS").is_file():
            return None
        ref = ArtifactRef(app.artifact_id, app.relative_path, file_sha256(target / "manifest.json"))
        self.store.audit(ref)
        self.store.register(ref)
        return ref

    def _cache_hit(self, node: str, request: ReuseRequest) -> ArtifactRef | None:
        decision = self.cache.lookup(request)
        self.journal.record(node, "cache_checked", cache=decision)
        if decision["state"] == "conflict":
            self.journal.record(node, "failed", reason="integrity_failure", message=decision["reason"])
            raise CacheConflictError(decision["reason"])
        if decision["state"] == "hit":
            return self._accepted(node, request, ArtifactRef(**decision["artifact"]), "cross_run_cache")
        return None

    def _accepted(self, node: str, request: ReuseRequest, ref: ArtifactRef, reason: str) -> ArtifactRef:
        manifest = self.store.verify(ref)
        if manifest.get("reuse_identity") is not None and self.settings["cache_mode"] != "off":
            self.cache.register(request, ref)
        self.journal.record(
            node,
            "reused",
            artifact=ref.to_dict(),
            reason=reason,
            producer_run_id=manifest["pipeline_run_id"],
            producer_application_id=manifest["application_id"],
        )
        self.store.event(self.run.run_id, "artifact_reused", node_id=node, artifact=ref.to_dict(), reason=reason)
        return ref

    def _compute(
        self, node: str, request: ReuseRequest, app: Application, callback: Callable, owner: ExecutionClaim, executor=None
    ) -> ArtifactRef:
        transient = {errno.EAGAIN, errno.ETIMEDOUT, errno.ECONNRESET, errno.ENETUNREACH}
        for index in range(self.settings["max_attempts"]):
            if (ref := self._published(app)) is not None:
                return self._accepted(node, request, ref, "recovered_after_publication")
            snapshot = self.store.start_attempt(app)
            pool = getattr(self.run, "private_material_pool", None)
            if pool is not None and app.operation.startswith("stream:"):
                from curator_pretrain.infra.product_diagnostic.material_labels import MaterialSnapshot

                snapshot = MaterialSnapshot(snapshot, pool)

            def guard() -> None:
                self.run.assert_publishable()
                owner.assert_owned()

            snapshot.publication_guard = guard
            try:
                self.journal.record(node, "running", application_id=app.application_id, attempt_id=snapshot.attempt_id)
                inputs = (
                    self.store.verified_inputs(app.inputs, **({"executor": executor} if executor is not None else {}))
                    if self.settings.get("input_verification") in {"operation", "run"} and app.inputs
                    else nullcontext(None)
                )
                with inputs as snapshot.input_guard:
                    metadata = callback(snapshot)
                    registration = getattr(self.run, "stream_registration", None)
                    if registration is not None:
                        registration.computing_done(app.operation)
                    self.journal.record(node, "validating", attempt_id=snapshot.attempt_id)
                    ref = snapshot.commit({"execution_mode": self.run.execution_mode, **metadata})
                if app.reuse_identity is not None and metadata.get("processing_state") != "partial":
                    if registration is None:
                        self.cache.register(request, ref, producer=snapshot)
                    else:
                        registration.register(app.operation, self.cache, request, ref, snapshot)
                self.journal.record(node, "committed", artifact=ref.to_dict(), attempt_id=snapshot.attempt_id)
            except BaseException as exc:
                retry = (
                    isinstance(exc, OSError) and exc.errno in transient and index + 1 < self.settings["max_attempts"]
                )
                state = "retry_wait" if retry else "cancelled" if isinstance(exc, KeyboardInterrupt) else "failed"
                self.journal.record(
                    node, state, attempt_id=snapshot.attempt_id, error_type=type(exc).__name__, message=str(exc)
                )
                self.store.event(
                    self.run.run_id,
                    "attempt_" + state,
                    application_id=app.application_id,
                    attempt_id=snapshot.attempt_id,
                    error_type=type(exc).__name__,
                    message=str(exc),
                )
                if not retry:
                    raise
                time.sleep(min(self.settings["retry_max_s"], self.settings["retry_initial_s"] * 2**index))
            else:
                return ref
        msg = "Operation exhausted its bounded attempt budget"
        raise ContractError(msg)
