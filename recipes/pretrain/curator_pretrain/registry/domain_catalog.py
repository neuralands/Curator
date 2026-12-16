# SPDX-License-Identifier: Apache-2.0
"""Resolve complete Domain recipes without introducing a second execution engine."""

from __future__ import annotations

import importlib
import inspect
import json
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest, file_sha256
from curator_pretrain.shared.paths import RECIPE_DIR

if TYPE_CHECKING:
    from curator_pretrain.orchestration.pipeline import MainPipeline

DOMAIN_KEYS = frozenset({"general", "math", "code", "agentic", "reasoning", "long_context"})
STEPS = frozenset({"ingest", "normalize", "source_exact", "dedup", "decontam"})
ROOT = Path(__file__).resolve().parents[1] / "domain_recipes"


def _read(path: Path, keys: set[str]) -> dict:
    blob = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(blob, dict) or set(blob) != keys or blob.get("schema_version") != "1.0":
        msg = f"Invalid Domain package resource: {path}"
        raise ContractError(msg)
    return blob


def _resource(folder: Path, value: str) -> Path:
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        msg = "Domain resources must be nonempty package-relative paths"
        raise ContractError(msg)
    path = (folder / value).resolve(strict=True)
    if not path.is_relative_to(folder.resolve()):
        msg = "Domain resource escapes its package"
        raise ContractError(msg)
    return path


def _leaves(values: dict, prefix: str = "") -> dict:
    result = {}
    for key, value in values.items():
        path = f"{prefix}.{key}" if prefix else key
        if isinstance(value, dict) and value:
            result.update(_leaves(value, path))
        else:
            result[path] = value
    return result


def overlay(base: dict, changes: dict, *, origin: str, origins: dict) -> dict:
    """Only existing settings may be overridden; extension selections are atomic."""
    result = deepcopy(base)
    for key, value in changes.items():
        if key not in result:
            msg = f"Unknown Domain parameter section: {key}"
            raise ContractError(msg)
        if isinstance(result[key], dict) and isinstance(value, dict):
            from curator_pretrain.registry.profiles import _overlay

            if key == "extensions":
                if set(value) - set(result[key]):
                    msg = "Unknown Domain extension slot"
                    raise ContractError(msg)
                result[key].update(deepcopy(value))
            else:
                result[key] = _overlay(result[key], value)
        else:
            result[key] = deepcopy(value)
    origins.update(dict.fromkeys(_leaves(changes), origin))
    return result


def permitted(changes: dict, allowed: list[str]) -> None:
    if any(not any(key == p or key.startswith(p + ".") for p in allowed) for key in _leaves(changes)):
        msg = "Domain override changes a setting not allowed at this inheritance level"
        raise ContractError(msg)


def _entrypoint(spec: dict) -> tuple[Any, dict]:
    if not isinstance(spec, dict) or set(spec) != {"entrypoint", "version"} or not spec["version"]:
        msg = "Domain steps require entrypoint and version"
        raise ContractError(msg)
    value = spec["entrypoint"]
    if not isinstance(value, str) or not value.startswith("curator_pretrain.domain_recipes.") or ":" not in value:
        msg = "Domain steps must be named functions in the captured Domain recipe package"
        raise ContractError(msg)
    module, name = value.split(":", 1)
    function = getattr(importlib.import_module(module), name, None)
    source = inspect.getsourcefile(function) if inspect.isfunction(function) else None
    if not source or not Path(source).resolve().is_relative_to(ROOT):
        msg = "Unsupported Domain step or function outside its package"
        raise ContractError(msg)
    return function, {**spec, "source_sha256": file_sha256(Path(source))}


def _environment(folder: Path, filename: str) -> tuple[Path, dict, Path, Path | None]:
    environment_file = _resource(folder, filename)
    environment = _read(
        environment_file, {"schema_version", "base", "requirements", "resolved_lock", "resources", "capabilities"}
    )
    requirements = _resource(environment_file.parent, environment["requirements"])
    additions = [
        s.strip() for s in requirements.read_text().splitlines() if s.strip() and not s.lstrip().startswith("#")
    ]
    if environment["base"] != "shared-nemo-l012-v1" or not isinstance(environment["resources"], dict):
        msg = "Unsupported Domain base environment or resource declaration"
        raise ContractError(msg)
    capabilities = environment["capabilities"]
    if not isinstance(capabilities, list) or any(
        c not in {"nemo_cpu", "native_gpu_dedup", "decontamination_backend_selected"} for c in capabilities
    ):
        msg = "Unknown Domain capability; dependency declarations cannot bypass runtime checks"
        raise ContractError(msg)
    lock = None
    if environment["resolved_lock"]:
        lock = _resource(environment_file.parent, environment["resolved_lock"])
    if additions and lock is None:
        msg = "Domain additions require a jointly resolved base+Domain lock before execution"
        raise ContractError(msg)
    resources = environment["resources"]
    if set(resources) - {"execution", "decontamination_gpu"}:
        msg = "Domain resources support execution and decontamination_gpu only"
        raise ContractError(msg)
    environment["additions"] = additions
    environment["base_lock_sha256"] = file_sha256(RECIPE_DIR / "environment/uv.lock")
    return environment_file, environment, requirements, lock


def _parameters(folder: Path, filename: str) -> tuple[Path, dict]:
    parameter_file = _resource(folder, filename)
    parameters = _read(parameter_file, {"schema_version", "overrides", "definitions"})
    if not isinstance(parameters["overrides"], dict) or set(_leaves(parameters["overrides"])) != set(
        parameters["definitions"]
    ):
        msg = "Every Domain override needs one parameter definition"
        raise ContractError(msg)
    if any(not isinstance(v, str) or not v.strip() for v in parameters["definitions"].values()):
        msg = "Domain parameter definitions cannot be blank"
        raise ContractError(msg)
    if set(parameters["overrides"]) - {"normalize", "dedup", "decontamination", "reader", "execution", "extensions", "verification"}:
        msg = "Unknown Domain override section"
        raise ContractError(msg)
    return parameter_file, parameters


def load_recipe(name: str, version: str = "1") -> dict:
    if name not in DOMAIN_KEYS | {"default"}:
        msg = f"Unknown or non-routable Domain recipe: {name}"
        raise ContractError(msg)
    folder = ROOT / name
    path = folder / f"{name}_recipe.json"
    blob = _read(
        path,
        {
            "schema_version",
            "name",
            "version",
            "extends",
            "steps",
            "parameters",
            "fuzzy_scope",
            "environment",
            "acceptance",
            "allowed_source_overrides",
            "allowed_run_overrides",
        },
    )
    if "clean" in blob["steps"]:
        msg = f"{name}: migrate steps.clean into extensions.cleaner, after_clean or rules in the L1 recipe"
        raise ContractError(msg)
    if blob["name"] != name or blob["version"] != version or set(blob["steps"]) - STEPS:
        msg = "Domain recipe identity/version or step names disagree"
        raise ContractError(msg)
    parent = None
    if name == "default":
        if blob["extends"] is not None or set(blob["steps"]) != STEPS:
            msg = "Default must define every L0-L2 step without inheritance"
            raise ContractError(msg)
    else:
        if blob["extends"] != {"name": "default", "version": "1"}:
            msg = "Domain inheritance must pin the supported Default version"
            raise ContractError(msg)
        parent = load_recipe("default", "1")
    parameter_file, parameters = _parameters(folder, blob["parameters"])
    # Verification never participates in text preparation. Freeze it separately in
    # resolve_hooks(), so a threshold change does not renumber cleaned occurrences.
    verify=parameters["overrides"].pop("verification",None)
    if verify is not None:
        parameters["definitions"]={k:v for k,v in parameters["definitions"].items() if not k.startswith("verification.")}
    environment_file, environment, requirements, lock = _environment(folder, blob["environment"])
    acceptance_file = _resource(folder, blob["acceptance"])
    acceptance = _read(
        acceptance_file,
        {"schema_version", "implementation", "required_evidence", "verified_sources", "gpu_decontamination"},
    )
    steps = {**(parent["steps"] if parent else {}), **blob["steps"]}
    steps = {
        key: _entrypoint({k: v for k, v in value.items() if k != "source_sha256"})[1] for key, value in steps.items()
    }
    scope = blob["fuzzy_scope"] or (parent["fuzzy_scope"] if parent else None)
    if scope not in {"pool", "domain"}:
        msg = "fuzzy_scope must explicitly resolve to pool or domain"
        raise ContractError(msg)
    for field in ("allowed_source_overrides", "allowed_run_overrides"):
        if not isinstance(blob[field], list) or any(not isinstance(p, str) or not p for p in blob[field]):
            msg = "Domain allowed override paths must be nonempty strings"
            raise ContractError(msg)
    files = {
        str(p.relative_to(ROOT)): file_sha256(p)
        for p in (path, parameter_file, environment_file, requirements, acceptance_file)
    }
    if verify is not None:
        # Use the canonical projection in the processing identity only. The complete
        # file SHA is bound to the verifier and to the immutable run inventory.
        import hashlib
        import json as json_projection
        files[str(parameter_file.relative_to(ROOT))]=hashlib.sha256((json_projection.dumps(parameters,indent=2,ensure_ascii=False)+"\n").encode()).hexdigest()
    files.update({str(p.relative_to(ROOT)): file_sha256(p) for p in folder.glob("l*/*_parameters.json")})
    if lock:
        files[str(lock.relative_to(ROOT))] = file_sha256(lock)
    result = {
        "name": name,
        "version": version,
        "parent": None
        if not parent
        else {"name": parent["name"], "version": parent["version"], "sha256": parent["sha256"]},
        "steps": steps,
        "overrides": parameters["overrides"],
        "definitions": parameters["definitions"],
        "fuzzy_scope": scope,
        "environment": {
            **environment,
            "requirements_sha256": file_sha256(requirements),
            "lock_sha256": file_sha256(lock) if lock else None,
        },
        "acceptance": acceptance,
        "files": files,
        "allowed_source_overrides": blob["allowed_source_overrides"],
        "allowed_run_overrides": blob["allowed_run_overrides"],
    }
    result["sha256"] = digest(result)
    return result


def bind_domain(source: dict) -> dict:
    route = source.get("processing_domain")
    if source.get("annotation_routes"):
        # This is only the source-level reader binding. Every document uses its certified route.
        route = route or (source.get("domain_recipe") or {}).get("name") or source["annotation_routes"][0]
        if route not in source["annotation_routes"]:
            raise ContractError("Source-level reader recipe is not in the certified route set")
    if route not in DOMAIN_KEYS:
        msg = "processing_domain must select one of the six supported routes, never Default/_template"
        raise ContractError(msg)
    selection = source.get("domain_recipe") or {"name": route, "version": "1"}
    if not isinstance(selection, dict) or set(selection) != {"name", "version"} or selection["name"] != route:
        msg = "Domain route and pinned recipe identity must agree"
        raise ContractError(msg)
    recipe = load_recipe(**selection)
    source["processing_domain"], source["domain_recipe"], source["resolved_domain_recipe"] = route, selection, recipe
    changes = source.get("domain_overrides", {})
    if not isinstance(changes, dict):
        msg = "domain_overrides must be an object"
        raise ContractError(msg)
    permitted(changes, recipe["allowed_source_overrides"])
    return recipe


def execute_step(pipeline: MainPipeline, recipe: dict, step: str, **kwargs: object) -> ArtifactRef:
    spec = recipe["steps"][step]
    function, current = _entrypoint({k: v for k, v in spec.items() if k != "source_sha256"})
    if current != spec:
        msg = "Domain step source changed after planning"
        raise ContractError(msg)
    result = function(pipeline, **kwargs)
    if not isinstance(result, ArtifactRef):
        msg = "Domain step must return a published ArtifactRef through the shared transaction"
        raise ContractError(msg)
    manifest = pipeline.store.verify(result)
    metadata = manifest["metadata"]
    if step == "source_exact" and kwargs.get("mark_only"):
        if (
            metadata.get("processing_role") != "exact_detection"
            or metadata.get("selection_status") != "pending"
            or manifest["inputs"] != [kwargs["parent"].to_dict()]
            or metadata.get("level") != "L1"
        ):
            raise ContractError("Fused selection expects an unselected Exact result bound to the source")
        return result
    if step == "normalize" and kwargs.get("phase") == "prepare":
        if (
            metadata.get("level") != "L1"
            or metadata.get("normalization_order_status") != "pending"
            or metadata.get("raw_parent_artifact_id") != kwargs["parent"].artifact_id
            or metadata.get("eligible_for_training") is not False
        ):
            raise ContractError("Prepared source must bind its raw parent and await Source Exact and ordering")
        return result
    if (step == "dedup" and kwargs.get("fuzzy_only")) or (step == "decontam" and kwargs.get("attributes_only")):
        role = "dedup_detection" if step == "dedup" else "decontamination_detection"
        if (
            metadata.get("level") != "L1"
            or metadata.get("processing_role") != role
            or metadata.get("selection_status") != "pending"
            or metadata.get("eligible_for_training") is not False
            or manifest["counts"]["data"] != pipeline.store.verify(kwargs["parent"])["counts"]["data"]
        ):
            message = "Independent detector must cover its entire unselected input"
            raise ContractError(message)
        return result
    if step == "normalize":
        from curator_pretrain.registry.l1_plan import require_ordered_source

        require_ordered_source(
            manifest, pipeline.config["resolved_domain_plan"]["source_l1"][kwargs["source"]["source_id"]]
        )
    expected = "L0" if step == "ingest" else "L2" if step == "decontam" else "L1"
    if step == "decontam" and getattr(pipeline, "scoped_evaluation", {}).get("status") == "partial":
        expected = "L1"
        if not metadata.get("diagnostic_only"):
            msg = "Partial Eval can only return a diagnostic artifact"
            raise ContractError(msg)
    if metadata.get("level") != expected or (
        step == "dedup"
        and (
            metadata.get("deduplication_status") != "completed"
            or metadata.get("selection_status") != "completed"
            or not metadata.get("dedup_evidence_artifact_id")
        )
    ):
        msg = "Domain step returned an artifact before its required layer/selection boundary"
        raise ContractError(msg)
    return result
