# SPDX-License-Identifier: Apache-2.0
"""The requested eval union is a coverage contract, not materialized eval data."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError, EvalPendingError, digest, file_sha256
from curator_pretrain.shared.paths import RECIPE_DIR

DEFAULT_CATALOG = RECIPE_DIR / "configs" / "decontamination-union-catalog.json"
EVAL_MANIFEST_VERSION = "2.2"
MARIN_LMH_COMMIT = "d5e3391f22cde186c827674d5c3ec7c5f4fe0cab"
ACCEPTANCE_POLICY = "marin_required_and_best_effort_v1"


@lru_cache(maxsize=1)
def _pinned_lmh_references() -> frozenset[str]:
    baseline = json.loads(DEFAULT_CATALOG.read_text(encoding="utf-8"))
    return frozenset(
        item["reference_id"] for item in baseline["marin_reference_inventory"] if item["suite"] == "LM-Eval Harness"
    )


def target_requirements(catalog: dict[str, Any]) -> dict[str, str]:
    references: dict[str, list[dict[str, Any]]] = {}
    for reference in catalog.get("marin_reference_inventory", []):
        references.setdefault(reference["union_target_id"], []).append(reference)
    return {
        target["id"]: "required"
        if target.get("requested_by_project")
        or not references.get(target["id"])
        or any(reference.get("marin_required") is not False for reference in references[target["id"]])
        else "best_effort"
        for target in catalog["union_targets"]
    }


def target_scope(catalog: dict[str, Any], target: dict[str, Any]) -> str | list[dict[str, str]] | list[str]:
    if target.get("requested_by_project"):
        return target.get("requested_scope") or target["scope"]
    related = [
        reference
        for reference in catalog.get("marin_reference_inventory", [])
        if reference["union_target_id"] == target["id"]
    ]
    required = [reference for reference in related if reference.get("marin_required") is not False]
    return [
        {"reference_id": reference["reference_id"], "scope": reference["scope"]} for reference in required or related
    ] or target["scope"]


def reference_policy(catalog: dict[str, Any], entry: dict[str, Any]) -> dict[str, Any]:
    """Loading requirements and record self-match are separate Marin gates."""
    identity, reference_id = entry.get("target_id"), entry.get("reference_id")
    if not isinstance(reference_id, str) or not reference_id:
        msg = "Every evaluation file needs a nonempty reference_id"
        raise ContractError(msg)
    references = {item["reference_id"]: item for item in catalog["marin_reference_inventory"]}
    reference = references.get(reference_id)
    if reference is None:
        target = next((item for item in catalog["union_targets"] if item["id"] == identity), {})
        if not target.get("requested_by_project") or reference_id != f"project:{identity}":
            msg = "Eval files need a pinned reference_id for their target, or project:<target_id> for a requested addition"
            raise ContractError(msg)
        return {"mode": "marin_required_suite", "require_self_match": True}
    if reference["union_target_id"] != identity:
        msg = "Evaluation reference_id belongs to a different union target"
        raise ContractError(msg)
    lmh = reference["suite"] == "LM-Eval Harness"
    if lmh and reference_id not in _pinned_lmh_references():
        msg = "Only pinned Marin LMH references use the LMH gate; new project references use the required-suite gate"
        raise ContractError(msg)
    return {"mode": "marin_lmh" if lmh else "marin_required_suite", "require_self_match": not lmh}


def load_catalog(path: Path = DEFAULT_CATALOG) -> dict[str, Any]:
    path = path.resolve(strict=True)
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(catalog, dict):
        msg = "An evaluation catalog must be an object"
        raise ContractError(msg)
    _validate_catalog(catalog)
    return {**catalog, "catalog_sha256": file_sha256(path)}


def _validate_catalog(catalog: dict[str, Any]) -> None:
    if (
        catalog.get("schema_version") != "1.0"
        or catalog.get("kind") != "decontamination_union_catalog"
        or catalog.get("marin_commit") != MARIN_COMMIT
        or catalog.get("acceptance_policy") != ACCEPTANCE_POLICY
    ):
        msg = "Unsupported evaluation union catalog or Marin revision"
        raise ContractError(msg)
    targets = catalog.get("union_targets", [])
    identities = [item.get("id") for item in targets]
    if not targets or not all(identities) or len(set(identities)) != len(identities):
        msg = "Evaluation targets need distinct, nonempty identities"
        raise ContractError(msg)
    if len(targets) != catalog.get("statistics", {}).get("union_target_entries"):
        msg = "Evaluation catalog target count does not match its declared inventory"
        raise ContractError(msg)
    baseline = json.loads(DEFAULT_CATALOG.read_text(encoding="utf-8"))
    by_id = {item["id"]: item for item in targets}
    for required in baseline["union_targets"]:
        supplied = by_id.get(required["id"], {})
        if required.get("required_in_union") and (
            not supplied.get("required_in_union")
            or any(
                supplied.get(key) != required.get(key) for key in ("requested_scope", "scope", "requested_by_project")
            )
        ):
            msg = "A custom catalog may extend the requested union, but cannot drop a required target or narrow its scope"
            raise ContractError(msg)
    _validate_references(catalog.get("marin_reference_inventory", []), baseline["marin_reference_inventory"])


def _validate_references(references: object, baseline: list[dict[str, Any]]) -> None:
    if not isinstance(references, list) or any(not isinstance(item, dict) for item in references):
        msg = "Marin reference inventory must be a list of objects"
        raise ContractError(msg)
    reference_map = {item.get("reference_id"): item for item in references}
    if len(reference_map) != len(references) or any(
        reference_map.get(item["reference_id"]) != item for item in baseline
    ):
        msg = "A custom catalog cannot remove or rewrite pinned Marin reference requirements to weaken acceptance"
        raise ContractError(msg)


def catalog_status(path: Path = DEFAULT_CATALOG) -> dict[str, Any]:
    catalog = load_catalog(path)
    requirements = target_requirements(catalog)
    return {
        "status": "eval_pending",
        "catalog_sha256": catalog["catalog_sha256"],
        "union_targets": len(catalog["union_targets"]),
        "required_targets": sum(value == "required" for value in requirements.values()),
        "best_effort_targets": sum(value == "best_effort" for value in requirements.values()),
        "acceptance_policy": ACCEPTANCE_POLICY,
        "project_requirements": catalog["statistics"]["project_requirements"],
        "catalog_is_materialized_eval": False,
        "promotion_allowed": False,
        "requirements": catalog["required_before_sealing"],
    }


def manifest_template(path: Path = DEFAULT_CATALOG) -> dict[str, Any]:
    catalog = load_catalog(path)
    requirements = target_requirements(catalog)
    return {
        "schema_version": EVAL_MANIFEST_VERSION,
        "kind": "decontamination_eval_manifest",
        "status": "draft_unmaterialized",
        "eval_suite_id": None,
        "revision": None,
        "catalog_sha256": catalog["catalog_sha256"],
        "targets": [
            {
                "target_id": item["id"],
                "name": item["name"],
                "scope_sha256": digest(item),
                "requirement": requirements[item["id"]],
                "required_scope": target_scope(catalog, item),
                "coverage": "pending",
                "failure_reason": None,
                "expected_records": None,
                "scope_details": {},
                "coverage_report": {"path": None, "sha256": None},
            }
            for item in catalog["union_targets"]
            if item.get("required_in_union", False)
        ],
        "files": [],
    }


def _inside(root: Path, entry: dict[str, Any]) -> Path:
    root = root.resolve(strict=True)
    if not isinstance(entry, dict):
        msg = "An eval file or coverage report reference must be an object"
        raise ContractError(msg)
    name = entry.get("path")
    if not isinstance(name, str) or not name:
        msg = "Materialized evaluation inputs need a relative path"
        raise ContractError(msg)
    relative = Path(name)
    if relative.is_absolute() or ".." in relative.parts:
        msg = "Evaluation paths must stay inside the manifest directory"
        raise ContractError(msg)
    path = (root / relative).resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file() or file_sha256(path) != entry.get("sha256"):
        msg = f"Evaluation bytes do not match their manifest: {name}"
        raise ContractError(msg)
    return path


def _count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _validate_target(
    target: dict[str, Any], definition: dict[str, Any], requirement: str, scope: object, root: Path
) -> None:
    identity = definition["id"]
    unavailable = requirement == "best_effort" and target.get("coverage") == "unavailable_best_effort"
    count = target.get("expected_records")
    valid_count = type(count) is int and count == 0 if unavailable else _count(count)
    if (
        target.get("scope_sha256") != digest(definition)
        or target.get("required_scope") != scope
        or target.get("requirement") != requirement
        or not valid_count
        or (not unavailable and target.get("coverage") != "complete")
        or not isinstance(target.get("scope_details"), dict)
        or not target["scope_details"]
        or (unavailable and not (isinstance(target.get("failure_reason"), str) and target["failure_reason"].strip()))
    ):
        msg = f"Eval scope/count/requirement mismatch; only declared best-effort failures may remain unavailable: {identity}"
        raise ContractError(msg)
    report_path = _inside(root, target.get("coverage_report", {}))
    report = json.loads(report_path.read_text(encoding="utf-8"))
    expected = {
        "target_id": identity,
        "scope_sha256": target["scope_sha256"],
        "expected_records": count,
        "scope_details_sha256": digest(target["scope_details"]),
        "status": "unavailable_best_effort" if unavailable else "scope_reviewed",
    }
    if unavailable:
        expected["failure_reason"] = target["failure_reason"]
    if any(report.get(key) != value for key, value in expected.items()):
        msg = "Coverage report must attest the same target, scope, inventory or actual best-effort failure"
        raise ContractError(msg)


def _validated_targets(manifest: dict[str, Any], catalog: dict[str, Any], root: Path) -> dict[str, Any]:
    required = {item["id"]: item for item in catalog["union_targets"] if item.get("required_in_union", False)}
    requirements = target_requirements(catalog)
    targets = manifest.get("targets", [])
    if not isinstance(targets, list) or any(not isinstance(item, dict) for item in targets):
        msg = "Evaluation target coverage must be an explicit list"
        raise ContractError(msg)
    by_id = {item.get("target_id"): item for item in targets}
    if len(by_id) != len(targets) or set(by_id) != set(required):
        msg = "Sealed evaluation coverage must account for every union target exactly once"
        raise ContractError(msg)
    for identity, target in by_id.items():
        _validate_target(
            target, required[identity], requirements[identity], target_scope(catalog, required[identity]), root
        )
    return by_id


@dataclass
class _FileInventory:
    seen_files: set[tuple[str, str]]
    seen_records: dict[str, set[str]]


def _record_columns(entry: dict[str, Any], parquet: pq.ParquetFile, *, lmh: bool) -> list[str]:
    columns = [entry["text_field"], entry["record_id_field"]]
    if "require_self_match" in entry:
        msg = "Eval self-match policy is derived from reference_id, not a contributor override"
        raise ContractError(msg)
    if lmh:
        leaf_field = entry.get("leaf_task_field")
        if (
            not isinstance(leaf_field, str)
            or not leaf_field
            or leaf_field in columns
            or leaf_field not in parquet.schema_arrow.names
            or entry.get("task_loader_commit") != MARIN_LMH_COMMIT
        ):
            msg = "LMH eval files need the pinned task_loader_commit and an actual leaf_task_field"
            raise ContractError(msg)
        columns.append(leaf_field)
    return columns


def _validate_rows(
    parquet: pq.ParquetFile, entry: dict[str, Any], seen_records: set[str], leaf_counts: Counter[str] | None
) -> None:
    columns = _record_columns(entry, parquet, lmh=leaf_counts is not None)
    for batch in parquet.iter_batches(columns=columns):
        for row in batch.to_pylist():
            text, record_id = row[entry["text_field"]], row[entry["record_id_field"]]
            if not isinstance(text, str) or not text.strip() or not isinstance(record_id, str) or not record_id:
                msg = "Evaluation text and record ID must be nonempty strings"
                raise ContractError(msg)
            if record_id in seen_records:
                msg = "Evaluation record IDs must be unique within each union target"
                raise ContractError(msg)
            seen_records.add(record_id)
            if leaf_counts is not None:
                leaf = row[entry["leaf_task_field"]]
                if not isinstance(leaf, str) or not leaf:
                    msg = "Every LMH record needs its actual nonempty leaf task"
                    raise ContractError(msg)
                leaf_counts[leaf] += 1


def _validated_file(
    entry: dict[str, Any],
    root: Path,
    required: set[str],
    inventory: _FileInventory,
    *,
    lmh_leaf_counts: Counter[str] | None = None,
) -> tuple[str, int]:
    if not isinstance(entry, dict):
        msg = "Evaluation file entries must be objects"
        raise ContractError(msg)
    identity = entry.get("target_id")
    if identity not in required:
        msg = "Evaluation file references an unknown or undeclared union target"
        raise ContractError(msg)
    payload = _inside(root, entry)
    key = identity, str(payload)
    if key in inventory.seen_files:
        msg = "One evaluation file cannot be counted twice for the same target"
        raise ContractError(msg)
    inventory.seen_files.add(key)
    if payload.suffix != ".parquet" or not all(
        isinstance(entry.get(field), str) and entry[field]
        for field in ("dataset_id", "revision", "split", "extraction_policy_version", "text_field", "record_id_field")
    ):
        msg = "Eval files need Parquet, dataset/revision/split, extraction version and text/ID fields"
        raise ContractError(msg)
    parquet = pq.ParquetFile(payload)
    if not _count(entry.get("record_count")) or parquet.metadata.num_rows != entry["record_count"]:
        msg = "Evaluation Parquet row count differs from the declared positive record count"
        raise ContractError(msg)
    _validate_rows(parquet, entry, inventory.seen_records[identity], lmh_leaf_counts)
    return identity, entry["record_count"]


def _validate_inventory(
    manifest: dict[str, Any], catalog: dict[str, Any], root: Path, by_id: dict[str, Any]
) -> dict[str, dict[str, Any]]:
    """Use actual Parquet rows for both initial and frozen reference gates."""
    files = manifest.get("files", [])
    if not isinstance(files, list) or not files:
        msg = "A sealed evaluation union requires actual Parquet files"
        raise ContractError(msg)
    counts = dict.fromkeys(by_id, 0)
    inventory = _FileInventory(set(), {identity: set() for identity in by_id})
    reference_counts: Counter[str] = Counter()
    leaves: dict[str, Counter[str]] = {}
    policies = {}
    for entry in files:
        if not isinstance(entry, dict):
            msg = "Evaluation file entries must be objects"
            raise ContractError(msg)
        policy = reference_policy(catalog, entry)
        reference_id = entry["reference_id"]
        policies[reference_id] = policy
        leaf_counts = leaves.setdefault(reference_id, Counter()) if policy["mode"] == "marin_lmh" else None
        identity, count = _validated_file(entry, root, set(by_id), inventory, lmh_leaf_counts=leaf_counts)
        counts[identity] += count
        reference_counts[reference_id] += count
    if any(counts[identity] != by_id[identity]["expected_records"] for identity in by_id):
        msg = "Evaluation files do not cover the complete expected record inventory of every target"
        raise ContractError(msg)
    for reference in catalog["marin_reference_inventory"]:
        reference_id = reference["reference_id"]
        actual = reference_counts[reference_id]
        required = reference.get("marin_required") is not False
        if required and actual == 0:
            msg = f"Required Marin reference did not load any records: {reference_id}"
            raise ContractError(msg)
        if reference["suite"] == "LM-Eval Harness":
            if required and len(leaves.get(reference_id, {})) != reference["expected_leaf_tasks"]:
                msg = f"Required LMH reference has the wrong number of nonempty leaf tasks: {reference_id}"
                raise ContractError(msg)
        elif required and actual != reference["record_count"]:
            msg = f"Required suite reference does not cover its pinned record count: {reference_id}"
            raise ContractError(msg)
    return policies


def check_eval_manifest(manifest_path: str | None, catalog_path: Path = DEFAULT_CATALOG) -> dict[str, Any]:
    if not manifest_path:
        msg = "eval_pending: catalog supplied; actual sealed evaluation files are still missing"
        raise EvalPendingError(msg)
    path = Path(manifest_path).resolve(strict=True)
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("status") != "sealed":
        msg = "eval_pending: the union has not been materialized and sealed"
        raise EvalPendingError(msg)
    catalog = load_catalog(catalog_path)
    required = {item["id"]: item for item in catalog["union_targets"] if item.get("required_in_union", False)}
    if (
        manifest.get("schema_version") != EVAL_MANIFEST_VERSION
        or manifest.get("kind") != "decontamination_eval_manifest"
        or not manifest.get("eval_suite_id")
        or not manifest.get("revision")
        or manifest.get("catalog_sha256") != catalog["catalog_sha256"]
    ):
        msg = "A sealed eval manifest must pin this union catalog, suite and revision"
        raise ContractError(msg)
    by_id = _validated_targets(manifest, catalog, path.parent)
    policies = _validate_inventory(manifest, catalog, path.parent, by_id)
    return {
        **manifest,
        "manifest_sha256": file_sha256(path),
        "manifest_directory": str(path.parent),
        "catalog_target_count": len(required),
        "reference_validation_policies": policies,
    }


def verify_frozen_eval(evaluation: object, proof_root: Path, frozen_files: dict[str, Any]) -> None:
    """Recheck sealed evidence without depending on mutable external eval paths."""
    if not isinstance(evaluation, dict):
        msg = "L2 requires the actual evaluation configuration consumed by decontamination"
        raise ContractError(msg)
    if evaluation.get("kind") == "domain_eval_union":
        from curator_pretrain.registry.domain_eval import replay

        replay(evaluation, proof_root, frozen_files)
        return
    decoded = {}
    for name in ("eval_catalog", "eval_manifest"):
        frozen = frozen_files.get(name, {})
        payload = frozen.get("utf8_json")
        if not isinstance(payload, str) or hashlib.sha256(payload.encode("utf-8")).hexdigest() != frozen.get("sha256"):
            msg = "Evaluation evidence needs the original frozen manifest and catalog bytes"
            raise ContractError(msg)
        decoded[name] = json.loads(payload)
    catalog, manifest = decoded["eval_catalog"], decoded["eval_manifest"]
    _validate_catalog(catalog)
    if (
        manifest.get("status") != "sealed"
        or manifest.get("schema_version") != EVAL_MANIFEST_VERSION
        or manifest.get("kind") != "decontamination_eval_manifest"
        or not manifest.get("eval_suite_id")
        or not manifest.get("revision")
        or manifest.get("catalog_sha256") != frozen_files["eval_catalog"]["sha256"]
        or evaluation.get("manifest_sha256") != frozen_files["eval_manifest"]["sha256"]
        or {key: evaluation.get(key) for key in manifest} != manifest
    ):
        msg = "Decontamination did not consume this exact sealed evaluation union"
        raise ContractError(msg)
    local = deepcopy(manifest)
    for target in local["targets"]:
        report = target["coverage_report"]
        report["path"] = f"eval-index/sealed-coverage/{report['sha256']}.json"
    for entry in local["files"]:
        entry["path"] = f"eval-index/sealed-inputs/{entry['sha256']}.parquet"
    by_id = _validated_targets(local, catalog, proof_root)
    policies = _validate_inventory(local, catalog, proof_root, by_id)
    if evaluation.get("reference_validation_policies") != policies:
        msg = "Frozen evaluation reference gates differ from the consumed policy"
        raise ContractError(msg)
