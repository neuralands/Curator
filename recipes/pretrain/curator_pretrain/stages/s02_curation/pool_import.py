# SPDX-License-Identifier: Apache-2.0
"""Seal externally completed curation and CPT evidence without running or inventing experiments."""

from __future__ import annotations

import fcntl
import json
import math
import re
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import (
    ArtifactStore,
    _json_new,
    capture_code,
    code_identity,
    digest_bytes,
    validate_tracing_columns,
)
from curator_pretrain.core.contracts import (
    PROTECTED_COLUMNS,
    ArtifactRef,
    ContractError,
    assert_level,
    canonical_json,
    digest,
    file_sha256,
    require_eval,
    validate_id,
)
from curator_pretrain.core.handoffs import publish_control, require_corpus
from curator_pretrain.infra.artifact_io import io_parameters, validate_io
from curator_pretrain.shared.paths import RECIPE_DIR, REPOSITORY
from curator_pretrain.stages.common.documents import (
    _check_schema,
    _check_text_nulls,
    publish_pool,
    publish_pool_identity_validation,
    verify_pool,
)
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

if TYPE_CHECKING:
    from collections.abc import Callable

    from curator_pretrain.core.artifacts import Snapshot


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _object(value: object, keys: set[str], label: str) -> dict[str, Any]:
    _require(isinstance(value, dict) and not set(value) - keys, f"Unknown or invalid {label} fields")
    return dict(value)


def _string(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        msg = f"{label} must be a nonempty string"
        raise ContractError(msg)
    return value


def _integer(value: object, label: str, minimum: int = 1) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        msg = f"{label} must be an integer >= {minimum}"
        raise ContractError(msg)
    return value


def _parameters(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        msg = f"{label} must be a JSON object"
        raise ContractError(msg)
    try:
        canonical_json(value)
    except (TypeError, ValueError) as exc:
        msg = f"{label} must contain finite JSON values"
        raise ContractError(msg) from exc
    return deepcopy(value)


def _artifact(value: object, label: str) -> dict[str, str] | None:
    if value is None:
        return None
    result = _object(value, {"artifact_id", "relative_path", "manifest_sha256"}, label)
    for key in ("artifact_id", "relative_path", "manifest_sha256"):
        _string(result.get(key), f"{label}.{key}")
    validate_id(result["artifact_id"])
    relative = Path(result["relative_path"])
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        msg = f"{label}.relative_path must stay inside the artifact store"
        raise ContractError(msg)
    if not re.fullmatch(r"[0-9a-f]{64}", result["manifest_sha256"]):
        msg = f"{label}.manifest_sha256 must be a SHA-256 hex digest"
        raise ContractError(msg)
    return result


def _experiment(value: object, label: str) -> dict[str, Any]:
    keys = {"base_checkpoint", "tokenizer", "effective_token_budget", "seed", "training_parameters"}
    result = _object(value, keys, label)
    if set(result) != keys:
        msg = f"{label} must define checkpoint, tokenizer, effective token budget, seed and training parameters"
        raise ContractError(msg)
    for name in ("base_checkpoint", "tokenizer"):
        asset = _object(result[name], {"id", "revision"}, f"{label}.{name}")
        for key in ("id", "revision"):
            _string(asset.get(key), f"{label}.{name}.{key}")
        result[name] = asset
    result["effective_token_budget"] = _integer(result["effective_token_budget"], f"{label}.effective_token_budget")
    if not isinstance(result["seed"], int) or isinstance(result["seed"], bool):
        msg = f"{label}.seed must be an integer"
        raise ContractError(msg)
    result["training_parameters"] = _parameters(result["training_parameters"], f"{label}.training_parameters")
    return result


def _json(path: Path, expected_sha256: str | None = None) -> dict[str, Any]:
    _require(
        path.stat().st_size <= io_parameters()["max_evidence_bytes"], "Import JSON exceeds the evidence byte budget"
    )
    payload = path.read_bytes()
    if expected_sha256 is not None:
        _require(digest_bytes(payload) == expected_sha256, f"Import input changed before JSON parsing: {path}")
    value = json.loads(payload)
    canonical_json(value)
    _require(isinstance(value, dict), "Evidence must contain a finite JSON object")
    return value


def _file(value: object, folder: Path) -> dict[str, Any]:
    entry = _object(value, {"path", "sha256"}, "file")
    _require(isinstance(entry.get("path"), str) and bool(entry["path"]), "Evidence file needs a path")
    path = (folder / Path(entry["path"]).expanduser()).resolve(strict=True)
    _require(path.is_file(), f"Import input is not a regular file: {path}")
    checksum = file_sha256(path)
    _require(checksum == entry.get("sha256"), f"Import checksum mismatch: {path}")
    return {"path": str(path), "sha256": checksum, "bytes": path.stat().st_size}


def _evidence(value: object, folder: Path) -> dict[str, Any]:
    if isinstance(value, dict) and set(value) == {"artifact_ref"}:
        ref = _artifact(value["artifact_ref"], "evidence artifact_ref")
        _require(ref is not None, "Evidence artifact_ref cannot be null")
        return {"artifact_ref": ref}
    file = _file(value, folder)
    return {"file": file, "payload": _json(Path(file["path"]), file["sha256"])}


def _evaluation(path: Path) -> str:
    checksum = file_sha256(path)
    _json(path, checksum)
    verified = require_eval(str(path))
    _require(
        verified["manifest_sha256"] == checksum and file_sha256(path) == checksum,
        "Evaluation manifest changed during verification",
    )
    return checksum


def candidate_digest(source_id: str, revision: str, shards: list[dict[str, Any]]) -> str:
    """Bind external evidence to source revision and ordered shard bytes, independent of local paths."""
    return digest(
        {
            "source_id": source_id,
            "revision": revision,
            "shards": [{"sha256": shard["sha256"], "bytes": shard["bytes"]} for shard in shards],
        }
    )


def _document_files(value: object, folder: Path) -> dict[str, Any]:
    document = _object(value, {"artifact_ref", "files"}, "documents")
    _require(len(document) == 1, "documents requires exactly one of artifact_ref or files")
    if "artifact_ref" in document:
        return _evidence(document, folder)
    entries = document.get("files")
    _require(isinstance(entries, list) and bool(entries), "Document files must be nonempty")
    files = [_file(entry, folder) for entry in entries]
    _require(len({item["path"] for item in files}) == len(files), "Document shard paths must be unique")
    _require(all(Path(item["path"]).suffix == ".parquet" for item in files), "Document shards must be Parquet")
    return {"files": files}


def _bind_external(payload: dict[str, Any], identity: str, eval_sha: str) -> None:
    _require(payload.get("schema_version") == "1.0", "External evidence requires schema_version 1.0")
    _require(payload.get("candidate_digest") == identity, "External evidence does not bind these candidate bytes")
    _require(payload.get("eval_manifest_sha256") == eval_sha, "External evidence uses a different evaluation version")


def _report(value: dict[str, Any], identity: str, eval_sha: str) -> None:
    _bind_external(value, identity, eval_sha)
    _require(value.get("status") == "completed", "CPT report must describe a completed external experiment")
    _require(
        isinstance(value.get("experiment_id"), str) and bool(value["experiment_id"]),
        "CPT report needs an experiment_id",
    )
    experiment = _experiment(value.get("experiment"), "CPT report experiment")
    _require(value.get("control_fingerprint") == digest(experiment), "CPT controls do not match their fingerprint")
    tokens = value.get("effective_tokens")
    _require(
        isinstance(tokens, dict)
        and set(tokens) == {"baseline", "candidate"}
        and all(type(count) is int and count == experiment["effective_token_budget"] for count in tokens.values()),
        "CPT report must record completed baseline and candidate effective token budgets",
    )
    metrics = value.get("metrics")
    _require(
        isinstance(metrics, dict)
        and bool(metrics)
        and all(
            isinstance(name, str) and bool(name) and type(number) in {int, float} and math.isfinite(number)
            for name, number in metrics.items()
        ),
        "CPT report must contain named finite metrics",
    )


def _candidate(value: object, folder: Path, eval_sha: str) -> dict[str, Any]:
    result = _object(
        value,
        {"source_id", "revision", "documents", "decontamination", "evaluation", "decision", "data_types", "language"},
        "candidate",
    )
    assert_level("L0", result.get("data_types", ["other"]))
    _require(
        result.get("language") is None or (isinstance(result["language"], str) and bool(result["language"])),
        "Candidate language must be a nonempty string or null",
    )
    for name in ("source_id", "revision"):
        _require(
            isinstance(result.get(name), str) and bool(result[name].strip()), f"Candidate {name} must be nonempty"
        )
    document = _document_files(result.get("documents"), folder)
    identity = (
        digest(document["artifact_ref"])
        if "artifact_ref" in document
        else candidate_digest(result["source_id"], result["revision"], document["files"])
    )
    result["documents"], result["candidate_digest"] = document, identity
    if "files" in document:
        proof = _evidence(result.get("decontamination"), folder)
        _require("file" in proof, "New document shards require a decontamination evidence file")
        _bind_external(proof["payload"], identity, eval_sha)
        _require(proof["payload"].get("status") == "completed", "Decontamination evidence must be completed")
        _require(
            isinstance(proof["payload"].get("policy_version"), str) and bool(proof["payload"]["policy_version"]),
            "Decontamination evidence needs a policy_version",
        )
        result["decontamination"] = proof
    else:
        _require(
            "decontamination" not in result,
            "Existing document references already carry their decontamination evidence",
        )
    for name in ("evaluation", "decision"):
        result[name] = _evidence(result.get(name), folder)
    evaluation = result["evaluation"]
    if "file" in evaluation:
        _report(evaluation["payload"], identity, eval_sha)
        entries = evaluation["payload"].get("evidence_files", [])
        _require(
            isinstance(entries, list),
            "CPT report evidence_files must be a list when supplied",
        )
        evaluation["evidence_files"] = [_file(entry, Path(evaluation["file"]["path"]).parent) for entry in entries]
        _require(
            all(item["bytes"] > 0 for item in evaluation["evidence_files"]), "CPT evidence files must be nonempty"
        )
    decision = result["decision"]
    if "file" in decision:
        _bind_external(decision["payload"], identity, eval_sha)
        report_sha = (
            evaluation["file"]["sha256"] if "file" in evaluation else evaluation["artifact_ref"]["manifest_sha256"]
        )
        _require(
            decision["payload"].get("report_sha256") == report_sha, "Decision does not bind the supplied CPT report"
        )
        _require(
            decision["payload"].get("decision") == "approved", "Only an existing approved decision can enter a Pool"
        )
        _require(
            isinstance(decision["payload"].get("decision_policy_version"), str)
            and bool(decision["payload"]["decision_policy_version"]),
            "Approval needs a decision_policy_version",
        )
    return result


def load_import_manifest(path: Path) -> dict[str, Any]:
    """Validate external bytes and declared evidence; no store is created by this function."""
    path = path.expanduser().resolve(strict=True)
    checksum = file_sha256(path)
    value = _object(
        _json(path, checksum),
        {"schema_version", "eval_manifest", "candidates", "previous_pool", "artifact_io"},
        "import manifest",
    )
    _require(value.get("schema_version") == "1.0", "Import requires schema_version 1.0")
    _require(
        isinstance(value.get("eval_manifest"), str) and bool(value["eval_manifest"]),
        "Import needs a sealed eval_manifest",
    )
    evaluation = (path.parent / Path(value["eval_manifest"]).expanduser()).resolve(strict=True)
    eval_sha = _evaluation(evaluation)
    candidates = value.get("candidates")
    _require(isinstance(candidates, list) and bool(candidates), "Import needs at least one candidate")
    overrides = value.get("artifact_io", {})
    _require(isinstance(overrides, dict), "Import artifact_io must be an object")
    result = {
        "schema_version": "1.0",
        "manifest": {"path": str(path), "sha256": checksum},
        "artifact_io": validate_io({**io_parameters(), **overrides}),
        "eval_manifest": str(evaluation),
        "eval_manifest_sha256": eval_sha,
        "previous_pool": _artifact(value.get("previous_pool"), "previous_pool"),
        "candidates": [_candidate(candidate, path.parent, eval_sha) for candidate in candidates],
    }
    identities = [(candidate["source_id"], candidate["revision"]) for candidate in result["candidates"]]
    _require(len(set(identities)) == len(identities), "A source revision can appear only once per import")
    return result


def _check_document(path: Path, source_id: str, revision: str) -> None:
    parquet = pq.ParquetFile(path)
    _check_schema(parquet)
    _check_text_nulls(parquet)
    columns = sorted(PROTECTED_COLUMNS)
    if "trace_source_revision" in parquet.schema_arrow.names:
        columns.append("trace_source_revision")
    for batch in parquet.iter_batches(batch_size=4096, columns=columns):
        table = pa.Table.from_batches([batch])
        validate_tracing_columns(table)
        _require(
            pc.all(pc.equal(table["trace_source_id"], source_id)).as_py() is not False,
            "Imported documents contain a different source_id",
        )
        if "trace_source_revision" in table.column_names:
            _require(
                not table["trace_source_revision"].null_count
                and pc.all(pc.equal(table["trace_source_revision"], revision)).as_py() is not False,
                "Imported documents contain a different source revision",
            )


def _copy_evidence(snapshot: Snapshot, entry: dict[str, Any]) -> None:
    path = Path(entry["path"])
    _require(
        path.stat().st_size <= io_parameters(snapshot)["max_evidence_bytes"],
        "External evidence exceeds artifact_io.max_evidence_bytes",
    )
    payload = path.read_bytes()
    _require(
        digest_bytes(payload) == entry["sha256"] and file_sha256(path) == entry["sha256"],
        "External evidence changed during import",
    )
    snapshot.write_rows("attributes", [{"original_name": path.name, "sha256": entry["sha256"], "payload": payload}])


class _ImportRun:
    def __init__(self, root: Path, config: dict[str, Any], resume_run_id: str | None):
        self.store = ArtifactStore(root)
        self.config = config
        if resume_run_id:
            previous = self.store.run_info(resume_run_id)
            code, _, _ = capture_code(REPOSITORY, RECIPE_DIR)
            _require(
                previous["config"] == config
                and previous.get("execution", {}).get("mode") == "external_pool_import"
                and code_identity(previous["code"]) == code_identity(code),
                "Import resume requires unchanged evidence, configuration and code",
            )
            self.run_id = resume_run_id
        else:
            self.run_id = self.store.create_run(
                config, REPOSITORY, RECIPE_DIR, execution={"mode": "external_pool_import"}
            )
        self.applications = {}

    def operation(
        self, name: str, inputs: tuple[ArtifactRef, ...], callback: Callable[[Snapshot], dict[str, Any]]
    ) -> ArtifactRef:
        app = self.applications.get(name)
        parameters = {"import_manifest_sha256": self.config["manifest"]["sha256"]}
        if app is None:
            app = self.store.new_application(self.run_id, name, parameters, inputs)
            self.applications[name] = app
        _require(app.inputs == inputs and app.parameters == parameters, "Import node dependencies changed")
        target = self.store.root / app.relative_path
        if (target / "_SUCCESS").is_file():
            ref = ArtifactRef(app.artifact_id, app.relative_path, file_sha256(target / "manifest.json"))
            self.store.verify(ref)
            self.store.register(ref)
            return ref
        snapshot = self.store.start_attempt(app)
        metadata = callback(snapshot)
        if metadata.get("level") != "L0" and metadata.get("artifact_kind") != "handoff":
            metadata = publish_control(snapshot, metadata)
        for ref in inputs:
            self.store.verify(ref)
        return snapshot.commit({**metadata, "execution_mode": "external_pool_import"})

    def document(self, candidate: dict[str, Any], evidence: ArtifactRef) -> ArtifactRef:
        document = candidate["documents"]
        if "artifact_ref" in document:
            ref = ArtifactRef(**document["artifact_ref"])
            manifest = self.store.verify(ref)
            require_corpus(self.store, ref)
            _require(
                manifest["metadata"].get("decontamination_status") == "completed"
                and manifest["metadata"].get("evaluation_manifest_sha256") == self.config["eval_manifest_sha256"],
                "Existing documents lack matching decontamination evidence",
            )
            _require(
                manifest["metadata"].get("source_id") == candidate["source_id"]
                and manifest["metadata"].get("source_revision", manifest["metadata"].get("revision"))
                == candidate["revision"],
                "Existing documents must retain their sealed source and revision",
            )
            for path in sorted((self.store.root / ref.relative_path / "data").glob("*.parquet")):
                _check_document(path, candidate["source_id"], candidate["revision"])
            return ref

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            source = {
                "source_id": candidate["source_id"],
                "revision": candidate["revision"],
                "files": sorted(item["path"] for item in document["files"]),
            }
            inventory = source_inventory(source)
            expected = {item["path"]: item for item in document["files"]}
            for item, filename in zip(inventory, source["files"], strict=True):
                _require(
                    item["sha256"] == expected[filename]["sha256"] and item["bytes"] == expected[filename]["bytes"],
                    "External document bytes changed after the handoff manifest was checked",
                )
                snapshot.copy_raw(Path(filename), f"{item['file_order']:06d}-{item['name']}", item["sha256"])
            return {
                "level": "L0",
                "files": inventory,
                "revision": candidate["revision"],
                "source_snapshot_id": "snapshot_"
                + digest({"source": source["source_id"], "revision": source["revision"], "files": inventory}),
                "data_types": candidate.get("data_types", ["other"]),
                "language": candidate.get("language"),
                "role": "training",
                "actual_input_paths": source["files"],
                "upstream_level": None,
                "external_level_claim": "unverified_external_curation",
                "source_id": candidate["source_id"],
                "source_revision": candidate["revision"],
                "external_candidate_digest": candidate["candidate_digest"],
                "eligible_for_training": False,
                "evidence_origin": "external",
            }

        return self.operation("import_documents:" + candidate["candidate_digest"], (evidence,), apply)

    def report(self, candidate: dict[str, Any], document: ArtifactRef, evidence: ArtifactRef) -> ArtifactRef:
        report = candidate["evaluation"]
        if "artifact_ref" in report:
            ref = ArtifactRef(**report["artifact_ref"])
            manifest = self.store.verify(ref)
            _require(
                document.to_dict() in manifest["inputs"]
                and manifest["metadata"].get("candidate_artifact_id") == document.artifact_id,
                "Existing report must declare the exact imported candidate",
            )
            return ref

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            _copy_evidence(snapshot, report["file"])
            for _index, item in enumerate(report["evidence_files"]):
                _copy_evidence(snapshot, item)
            payload = report["payload"]
            return {
                "workflow_kind": "evaluation",
                "candidate_artifact_id": document.artifact_id,
                "external_candidate_digest": candidate["candidate_digest"],
                "eval_manifest_sha256": self.config["eval_manifest_sha256"],
                "metrics": payload["metrics"],
                "experiment": payload["experiment"],
                "experiment_id": payload["experiment_id"],
                "control_fingerprint": payload["control_fingerprint"],
                "effective_tokens": payload["effective_tokens"],
                "evidence_origin": "external",
            }

        return self.operation("import_evaluation:" + candidate["candidate_digest"], (document, evidence), apply)

    def decision(
        self, candidate: dict[str, Any], document: ArtifactRef, report: ArtifactRef, evidence: ArtifactRef
    ) -> ArtifactRef:
        decision = candidate["decision"]
        if "artifact_ref" in decision:
            ref = ArtifactRef(**decision["artifact_ref"])
            manifest = self.store.verify(ref)
            _require(
                manifest["metadata"].get("candidate_artifact_id") == document.artifact_id
                and manifest["metadata"].get("report_artifact_id") == report.artifact_id
                and document.to_dict() in manifest["inputs"]
                and report.to_dict() in manifest["inputs"],
                "Existing decision must bind the exact supplied candidate and report",
            )
            return ref

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            _copy_evidence(snapshot, decision["file"])
            return {
                "workflow_kind": "decision",
                "candidate_artifact_id": document.artifact_id,
                "report_artifact_id": report.artifact_id,
                "decision": decision["payload"]["decision"],
                "decision_policy_version": decision["payload"]["decision_policy_version"],
                "eval_manifest_sha256": self.config["eval_manifest_sha256"],
                "external_candidate_digest": candidate["candidate_digest"],
                "evidence_origin": "external",
            }

        return self.operation("import_decision:" + candidate["candidate_digest"], (document, report, evidence), apply)

    def record_identities(self, documents: tuple[ArtifactRef, ...]) -> ArtifactRef:
        unique = tuple(dict.fromkeys(documents))
        return self.operation(
            "import_record_identity",
            unique,
            lambda snapshot: publish_pool_identity_validation(snapshot, unique),
        )

    def run(self) -> dict[str, Any]:
        lock_path = self.store.root / "runs" / self.run_id / ".driver.lock"
        with lock_path.open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                msg = "Another process owns this Pool import run"
                raise ContractError(msg) from exc
            for path in (self.store.root / "runs" / self.run_id / "applications").glob("*/application.json"):
                app = self.store.load_application(self.run_id, path.parent.name)
                _require(app.operation not in self.applications, "Duplicate import operation")
                self.applications[app.operation] = app
            try:
                result = self._run()
            except Exception as exc:
                self.store.event(self.run_id, "pool_import_failed", error_type=type(exc).__name__, message=str(exc))
                msg = f"Pool import failed; resume run {self.run_id} after resolving the error: {exc}"
                raise ContractError(msg) from exc
            self.store.event(self.run_id, "pool_import_completed", result=result)
            return result

    def _record_evidence(self, snapshot: Snapshot) -> dict[str, Any]:
        _copy_evidence(snapshot, self.config["manifest"])
        _copy_evidence(snapshot, {"path": self.config["eval_manifest"], "sha256": self.config["eval_manifest_sha256"]})
        for candidate in self.config["candidates"]:
            for name in ("decontamination", "evaluation", "decision"):
                item = candidate.get(name, {})
                if "file" in item:
                    _copy_evidence(snapshot, item["file"])
                for extra in item.get("evidence_files", []):
                    _copy_evidence(snapshot, extra)
        return {
            "workflow_kind": "external_import_evidence",
            "eval_manifest_sha256": self.config["eval_manifest_sha256"],
        }

    def _run(self) -> dict[str, Any]:
        evidence = self.operation("import_manifest", (), self._record_evidence)
        if any("files" in candidate["documents"] for candidate in self.config["candidates"]):
            documents = [self.document(candidate, evidence) for candidate in self.config["candidates"]]
            return {
                "pipeline_run_id": self.run_id,
                "status": "l0_imported_processing_required",
                "execution_mode": "external_pool_import",
                "artifacts": [ref.to_dict() for ref in documents],
                "evidence": evidence.to_dict(),
                "experiments_executed": False,
                "eligible_for_training": False,
                "next_steps": ["source_recipe_and_normalize", "fixed_pool_dedup", "sealed_eval_decontamination"],
                "previous_pool_unchanged": True,
            }
        previous = ArtifactRef(**self.config["previous_pool"]) if self.config["previous_pool"] else None
        inherited: tuple[ArtifactRef, ...] = ()
        if previous:
            prior = verify_pool(self.store, previous)
            inherited = tuple(ArtifactRef(**item) for item in prior["documents"])
            for item in prior["documents"]:
                metadata = self.store.verify(ArtifactRef(**item))["metadata"]
                _require(
                    metadata.get("evaluation_manifest_sha256") == self.config["eval_manifest_sha256"],
                    "Previous Pool uses different decontamination evidence",
                )
                for candidate in self.config["candidates"]:
                    same_revision = (
                        metadata.get("source_id") == candidate["source_id"]
                        and metadata.get("source_revision") == candidate["revision"]
                    )
                    _require(
                        not same_revision or item == candidate["documents"].get("artifact_ref"),
                        "Previous Pool already contains this source revision; reuse its exact document reference",
                    )
        documents, decisions = [], []
        for candidate in self.config["candidates"]:
            document = self.document(candidate, evidence)
            report = self.report(candidate, document, evidence)
            decision = self.decision(candidate, document, report, evidence)
            documents.append(document)
            decisions.append(decision)
        identities = self.record_identities(inherited + tuple(documents))
        inputs = tuple(documents + decisions) + ((previous,) if previous else ()) + (identities,)
        _require(
            _evaluation(Path(self.config["eval_manifest"])) == self.config["eval_manifest_sha256"],
            "Evaluation version changed during Pool import",
        )
        pool = self.operation(
            "import_pool",
            inputs,
            lambda snapshot: publish_pool(
                snapshot, tuple(documents), tuple(decisions), previous, identity_validation=identities
            ),
        )
        verify_pool(self.store, pool)
        return {
            "pipeline_run_id": self.run_id,
            "status": "pool_imported",
            "execution_mode": "external_pool_import",
            "input_pool": pool.to_dict(),
            "artifacts": [pool.to_dict()],
            "documents": [ref.to_dict() for ref in documents],
            "experiments_executed": False,
        }


def import_pool(root: Path, manifest_path: Path, resume_run_id: str | None = None) -> dict[str, Any]:
    """Import externally recorded approval evidence and publish a compatible immutable Pool."""
    root = root.expanduser().resolve()
    _require(not root.is_relative_to(REPOSITORY), "Pool import outputs must stay outside the source repository")
    config = load_import_manifest(manifest_path)
    code, _, _ = capture_code(REPOSITORY, RECIPE_DIR)
    key = digest({"config": config, "code": code_identity(code)})
    receipts = root / "imports"
    receipts.mkdir(parents=True, exist_ok=True)
    receipt = receipts / f"{key}.json"
    with (receipts / f"{key}.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            msg = "An import of these exact inputs and code is active; retry after it finishes"
            raise ContractError(msg) from exc
        if receipt.exists():
            saved = _json(receipt)
            _require(saved.get("key") == key, "Pool import receipt does not match its input and code identity")
            if resume_run_id is None:
                resume_run_id = saved.get("pipeline_run_id")
                _require(isinstance(resume_run_id, str) and bool(resume_run_id), "Invalid Pool import receipt")
        runner = _ImportRun(root, config, resume_run_id)
        _require(
            code_identity(runner.store.run_info(runner.run_id)["code"]) == code_identity(code),
            "Import code changed during run creation; retry with stable source files",
        )
        if not receipt.exists():
            _json_new(receipt, {"key": key, "pipeline_run_id": runner.run_id})
        return runner.run()
