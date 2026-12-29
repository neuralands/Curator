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


def request_identity(
    store: ArtifactStore,
    run_id: str,
    operation: str,
    parameters: dict[str, Any],
    inputs: tuple[ArtifactRef, ...],
    producer: Callable,
    *,
    code_verified: bool = False,
    executor=None,
) -> ReuseRequest:
    """Separate immutable audit identity from the checked L0-L2 dependency closure."""
    run = store.run_info(run_id)
    if executor is None:
        manifests = [store.verify(ref) for ref in inputs]
    else:
        from curator_pretrain.infra.parallel_checks import checked_map

        manifests = list(checked_map(executor, store.verify, inputs))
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
    mode=config.get("pipeline_mode")
    if cacheable and mode in {"test","product"}:
        # Full audit evidence remains in run_info. Exclude only the unselected
        # plan package and its template from the semantic implementation closure.
        unused="domain_test" if mode=="product" else "product"
        source_files={k:v for k,v in code["source_files"].items() if
            f"/orchestration/{unused}/" not in k and not k.endswith(f"/configs/pipelines/{unused}.json")}
        if mode=="test":
            source_files={k:v for k,v in source_files.items() if not (k.endswith("_eval.json") or "/configs/eval/" in k)}
        code={k:v for k,v in code.items() if k not in {"commit","implementation_patch_sha256"}}
        code["source_files"]=source_files
        code["selected_plan"]=mode
        if isinstance(parameters,dict) and parameters.get("material") in {"ranges","probe_ranges","baseline_ranges","baseline_source",
            "source_selection","logical_source","fuzzy_candidates","domain_exact","global_exact","index","bloom",
            "probes","source_df","global_df","mark","mark_partition"}:
            # The registry validates, strips and fingerprints the non-verification
            # projection of each *_parameters.json before admission. Retain
            # processing digests, input seals and any custom text hook code.
            config={k:v for k,v in config.items() if k not in {"verification_limits","release_approval"}}
            config["domain_hooks"]={d:spec["source_sha256"] for d,spec in config["domain_hooks"].items()}
            for domain,recipe in config["resolved_domain_plan"]["recipes"].items():
                filename=f"{domain}/{domain}_parameters.json"
                for path in list(source_files):
                    if path.endswith("/domain_recipes/"+filename):
                        source_files[path]=recipe["files"][filename]
            # Default carries only shared verification values outside its
            # independently bound processing contract.
            from curator_pretrain.registry.domain_catalog import load_recipe
            for path in list(source_files):
                if path.endswith("/domain_recipes/default/default_parameters.json"):
                    source_files[path]=load_recipe("default")["files"]["default/default_parameters.json"]
    if cacheable:
        from curator_pretrain.core.semantic_identity import effective_configuration, semantic_code

        selected = effective_configuration(operation, run["config"])
        if selected is not None:
            try:
                code = semantic_code(REPOSITORY, Path(source), run["code"], verified=code_verified)
            except (OSError, ValueError, StopIteration, SyntaxError):
                reason = "full_audit_closure_unresolved_step_dependencies"
            else:
                config = selected
                reason = "l012_import_closure"
                execution = {key: (execution or {}).get(key) for key in ("mode", "executor_config")}
    if cacheable and operation.startswith("stream:") and "streaming" in config:
        # Preserve the full source closure. Only scheduling/timing fields that cannot alter
        # occurrence membership, DF intervals or comparison order may be elided from the key.
        runtime_only = {"coalesce_ms", "aging_ms", "gpu_timeout_s", "partition_timeout_s", "first_decon_max_bypass_batches",
                        "gpu_low", "gpu_high", "prefetch_depth", "copy_buffers", "open_files"}
        config = {**config, "streaming": {k: v for k, v in config["streaming"].items() if k not in runtime_only}}
        reason = "stream_verified_dependencies"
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


def validate_cached_artifact(
    store: ArtifactStore, ref: ArtifactRef, request: ReuseRequest, producer: Snapshot | None = None,
) -> dict[str, Any]:
    verified = producer.consume_registration(ref) if producer and producer.store is store else None
    manifest = verified or store.verify(ref)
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
    if verified is not None and app == producer.application:
        store.event(app.pipeline_run_id, "registration_receipt", artifact=ref.artifact_id,
                    reused=True, extra_producer_audit_bytes=0, attempt=producer.attempt_id)
        return verified
    store.event(app.pipeline_run_id, "registration_receipt", artifact=ref.artifact_id,
                reused=False, reason="reopen_or_unreliable_identity")
    snapshot = Snapshot(store, app, manifest["attempt_id"], store.root / ref.relative_path)
    snapshot.counts = dict(manifest["counts"])
    snapshot._validate_levels(metadata)
    validate_publication(snapshot, metadata)
    store.audit(ref)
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

    def register(self, request: ReuseRequest, ref: ArtifactRef, *, producer: Snapshot | None = None) -> None:
        if not request.cacheable:
            return
        manifest = validate_cached_artifact(self.store, ref, request, producer)
        self._index(request, ref, manifest)

    def _index(self, request, ref, manifest):
        previous = self._lookup(request, {ref: manifest})
        if previous["state"] == "conflict":
            raise CacheConflictError(previous["reason"])
        if previous["state"] == "hit" and ArtifactRef(**previous["artifact"]) != ref:
            other = self.store.verify(ArtifactRef(**previous["artifact"]))
            if other["logical_digest"] != manifest["logical_digest"]:
                msg = "A forced computation differs from a prior result with the same declared identity"
                raise CacheConflictError(msg)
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
