# SPDX-License-Identifier: Apache-2.0
"""Verified, immutable cross-run references; no computation or alternate publisher."""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.artifacts import Snapshot, _json_new, code_identity
from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION, validate_publication
from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError, digest, file_sha256

if TYPE_CHECKING:
    from collections.abc import Callable

    from curator_pretrain.core.artifacts import Application, ArtifactStore

FINGERPRINT_SCHEMA = "semantic-v2"


class CacheConflictError(ContractError):
    """The same declared computation produced incompatible immutable results."""


@dataclass(frozen=True)
class ReuseRequest:
    identity: dict[str, Any]
    cacheable: bool
    reason: str

    @property
    def fingerprint(self) -> str:
        return digest(self.identity)


def request_identity(  # noqa: PLR0913
    store: ArtifactStore,
    run_id: str,
    operation: str,
    parameters: dict[str, Any],
    inputs: tuple[ArtifactRef, ...],
    producer: Callable,
) -> ReuseRequest:
    """Separate immutable audit identity from the checked L0-L2 dependency closure."""
    run = store.run_info(run_id)
    manifests = [store.verify(ref) for ref in inputs]
    config = {key: value for key, value in run["config"].items() if key != "automation"}
    from curator_pretrain.shared.paths import REPOSITORY

    try:
        source = inspect.getsourcefile(producer)
    except TypeError:
        source = None
    recorded = run["code"]["source_files"]
    relative = (
        Path(source).resolve().relative_to(REPOSITORY).as_posix()
        if source and Path(source).resolve().is_relative_to(REPOSITORY)
        else None
    )
    matching = [relative] if relative in recorded and file_sha256(Path(source)) == recorded[relative] else []
    cacheable = len(matching) == 1
    reason = "full_audit_closure" if cacheable else "untracked_or_changed_producer"
    code = code_identity(run["code"])
    execution = run.get("execution")
    if cacheable:
        from curator_pretrain.core.semantic_identity import effective_configuration, semantic_code

        selected = effective_configuration(operation, run["config"])
        if selected is not None:
            try:
                code = semantic_code(REPOSITORY, Path(source), run["code"])
            except (OSError, ValueError, StopIteration, SyntaxError):
                reason = "full_audit_closure_unresolved_step_dependencies"
            else:
                config = selected
                reason = "l012_import_closure"
                execution = {key: (execution or {}).get(key) for key in ("mode", "executor_config")}
    identity = {
        "fingerprint_schema_version": FINGERPRINT_SCHEMA,
        "operation": operation,
        "parameters": parameters,
        "inputs": [
            {"role": f"ordered_input_{index}", **ref.to_dict(), "logical_digest": manifest["logical_digest"]}
            for index, (ref, manifest) in enumerate(zip(inputs, manifests, strict=True))
        ],
        "configuration": config,
        "code": code,
        "execution": execution,
        "producer": {
            "callable": getattr(producer, "__qualname__", type(producer).__qualname__),
            "module": getattr(producer, "__module__", type(producer).__module__),
            "source": matching[0] if cacheable else None,
        },
        "contracts": {
            "level_schema_version": LEVEL_SCHEMA_VERSION,
            "publication_schema_version": PUBLICATION_SCHEMA_VERSION,
        },
    }
    return ReuseRequest(identity, cacheable, reason)


def validate_cached_artifact(store: ArtifactStore, ref: ArtifactRef, request: ReuseRequest) -> dict[str, Any]:
    manifest = store.verify(ref)
    if manifest.get("reuse_identity") != request.identity or manifest.get("reuse_fingerprint") != request.fingerprint:
        msg = "Cached producer, inputs or fingerprint schema differ from the requested computation"
        raise ContractError(msg)
    metadata = manifest["metadata"]
    if metadata.get("artifact_kind") == "attributes" and metadata.get("processing_state") != "completed":
        msg = "Partial attributes cannot satisfy a completed cached computation"
        raise ContractError(msg)
    app = store.load_application(manifest["pipeline_run_id"], manifest["application_id"])
    if (
        app.reuse_identity != request.identity
        or app.reuse_fingerprint != request.fingerprint
        or app.artifact_id != ref.artifact_id
        or app.relative_path != ref.relative_path
    ):
        msg = "Cached artifact does not belong to its sealed producer application"
        raise ContractError(msg)
    snapshot = Snapshot(store, app, manifest["attempt_id"], store.root / ref.relative_path)
    snapshot.counts = dict(manifest["counts"])
    snapshot._validate_levels(metadata)
    validate_publication(snapshot, metadata)
    store.verify(ref)
    return manifest


class ReuseCache:
    def __init__(self, store: ArtifactStore):
        self.store = store

    def _folder(self, request: ReuseRequest) -> Path:
        return self.store.root / "cache" / FINGERPRINT_SCHEMA / request.fingerprint

    def record_request(self, request: ReuseRequest, application: Application) -> None:
        if not request.cacheable:
            return
        path = self._folder(request) / "requests" / f"{application.application_id}.json"
        value = {
            "identity": request.identity,
            "pipeline_run_id": application.pipeline_run_id,
            "application_id": application.application_id,
            "artifact_id": application.artifact_id,
            "relative_path": application.relative_path,
        }
        try:
            _json_new(path, value)
        except FileExistsError:
            if json.loads(path.read_text()) != value:
                msg = "Immutable cache request changed during resume"
                raise ContractError(msg) from None

    def lookup(self, request: ReuseRequest) -> dict[str, Any]:
        """Read-only lookup, including publication completed before cache indexing."""
        return self._lookup(request, {})

    def _lookup(self, request: ReuseRequest, verified: dict[ArtifactRef, dict]) -> dict[str, Any]:
        if not request.cacheable:
            return {"state": "disabled", "reason": request.reason, "candidates": []}
        candidates, diagnostics = dict(verified), []
        folder = self._folder(request)
        paths = sorted((folder / "entries").glob("*.json")) + sorted((folder / "requests").glob("*.json"))
        for path in paths:
            try:
                value = json.loads(path.read_text())
                if value.get("identity") != request.identity:
                    msg = "Cache entry identity mismatch"
                    raise ContractError(msg)
                if "artifact" in value:
                    ref = ArtifactRef(**value["artifact"])
                else:
                    app = self.store.load_application(value["pipeline_run_id"], value["application_id"])
                    destination = self.store.root / app.relative_path
                    if not (destination / "_SUCCESS").is_file():
                        continue
                    ref = ArtifactRef(app.artifact_id, app.relative_path, file_sha256(destination / "manifest.json"))
                if ref in candidates:
                    continue
                manifest = validate_cached_artifact(self.store, ref, request)
                candidates[ref] = manifest
            except (OSError, KeyError, TypeError, ValueError) as exc:
                diagnostics.append({"entry": path.name, "reason": type(exc).__name__, "message": str(exc)})
        digests = {manifest["logical_digest"] for manifest in candidates.values()}
        if len(digests) > 1:
            return {"state": "conflict", "reason": "different_results_for_same_identity", "candidates": diagnostics}
        if candidates:
            ref = min(candidates, key=lambda item: (candidates[item]["created_at"], item.artifact_id))
            return {
                "state": "hit",
                "reason": "verified_complete_artifact",
                "artifact": ref.to_dict(),
                "candidates": diagnostics,
            }
        return {
            "state": "miss",
            "reason": "integrity_failure" if diagnostics else "no_complete_entry",
            "candidates": diagnostics,
        }

    def register(self, request: ReuseRequest, ref: ArtifactRef) -> None:
        if not request.cacheable:
            return
        manifest = validate_cached_artifact(self.store, ref, request)
        # The producer's request entry also appears during lookup. Its complete
        # contract was checked above; do not replay that same contract a second time.
        previous = self._lookup(request, {ref: manifest})
        if previous["state"] == "conflict":
            raise CacheConflictError(previous["reason"])
        if previous["state"] == "hit" and ArtifactRef(**previous["artifact"]) != ref:
            other = self.store.verify(ArtifactRef(**previous["artifact"]))
            if other["logical_digest"] != manifest["logical_digest"]:
                msg = "A forced computation differs from a prior result with the same declared identity"
                raise CacheConflictError(msg)
        # Recheck actual sealed bytes after examining the other cache candidates.
        self.store.verify(ref)
        path = self._folder(request) / "entries" / f"{ref.artifact_id}.json"
        value = {
            "identity": request.identity,
            "artifact": ref.to_dict(),
            "producer_run_id": manifest["pipeline_run_id"],
            "producer_application_id": manifest["application_id"],
            "producer_attempt_id": manifest["attempt_id"],
            "logical_digest": manifest["logical_digest"],
        }
        try:
            _json_new(path, value)
        except FileExistsError:
            if json.loads(path.read_text()) != value:
                msg = "Immutable cache index entry conflict"
                raise CacheConflictError(msg) from None


def explain_node(root: Path, run_id: str, node_id: str) -> dict[str, Any]:
    """Revalidate a recorded computation without creating a run or repairing indexes."""
    from curator_pretrain.core.artifacts import ArtifactStore
    from curator_pretrain.infra.execution_journal import ExecutionJournal

    status = ExecutionJournal.status(root, run_id)
    node = status["nodes"].get(node_id)
    if node is None:
        msg = "Unknown node in the requested run"
        raise ContractError(msg)
    plans = [event for event in node["events"] if event["state"] == "planned" and "reuse_identity" in event]
    if not plans:
        msg = "This legacy node has no recorded reuse identity"
        raise ContractError(msg)
    plan = plans[-1]
    request = ReuseRequest(plan["reuse_identity"], plan["cacheable"], plan["reuse_reason"])
    if request.fingerprint != plan["fingerprint"] or node_id != "node_" + request.fingerprint:
        msg = "Recorded node identity does not match its fingerprint"
        raise ContractError(msg)
    return {
        "pipeline_run_id": run_id,
        "node_id": node_id,
        "fingerprint": request.fingerprint,
        "identity_scope": request.reason,
        "decision": ReuseCache(ArtifactStore(root, create=False)).lookup(request),
        "read_only": True,
    }
