# SPDX-License-Identifier: Apache-2.0
"""Freeze the domain's text hooks separately from its directional comparison policy."""

from __future__ import annotations

from functools import lru_cache
from importlib import import_module
from pathlib import Path

from curator_pretrain.core.contracts import ContractError, digest, file_sha256

ROOT = Path(__file__).parents[1] / "domain_recipes"


@lru_cache(maxsize=32)
def hooks(domain, sha):
    if not sha:
        return None
    path = ROOT / domain / "rules.py"
    if file_sha256(path) != sha:
        raise ContractError("Domain hook source changed after planning")
    mod = import_module(f"curator_pretrain.domain_recipes.{domain}.rules")
    if (
        Path(mod.__file__).resolve() != path.resolve()
        or not isinstance(getattr(mod, "VERSION", None), str)
        or not mod.VERSION
    ):
        raise ContractError(f"Missing version or unexpected domain module: {domain}")
    for name in ("normalize", "clean", "verify"):
        if hasattr(mod, name) and not callable(getattr(mod, name)):
            raise ContractError(f"Invalid {name} hook in {domain}")
    return mod


def resolve_hooks(config):
    import json

    plan = config["resolved_domain_plan"]
    resolved = {}
    for name, recipe in plan["recipes"].items():
        path = ROOT / name / "rules.py"
        sha = file_sha256(path) if path.is_file() else None
        mod = hooks(name, sha)
        if "minhash" in recipe["overrides"].get("dedup", {}):
            raise ContractError("MinHash is shared, not a domain verification parameter")
        parameter_file = ROOT / name / (name + "_parameters.json")
        base_file = ROOT / "default/default_parameters.json"
        params = json.loads(base_file.read_text())["overrides"].get("verification", {}).copy()
        local = json.loads(parameter_file.read_text())["overrides"].get("verification", {})
        if not isinstance(local, dict):
            raise ContractError("Verification overrides must be an object")
        params.update(local)
        if not isinstance(params, dict) or params.keys() - {
            "minimum_containment",
            "protect_fields",
            "compare_if_present",
            "context_fields",
        }:
            raise ContractError("Only member containment and pair protection are domain-local verification parameters")
        threshold = params.get("minimum_containment", 0.75)
        fields = params.get("protect_fields", [])
        optional = params.get("compare_if_present", [])
        context = params.get("context_fields", [])
        if (
            not isinstance(context, list)
            or any(
                not isinstance(k, str) or not k.strip() or k.startswith("_") or k in {"text", "domain"}
                for k in context
            )
            or len(set(context)) != len(context)
        ):
            raise ContractError("Invalid verification context fields")
        if (not isinstance(optional, list) or any(
            not isinstance(k, str) or not k.strip() or k.startswith("_") for k in optional
        ) or len(set(optional)) != len(optional)):
            raise ContractError("Invalid optional comparison fields")
        if (
            type(threshold) not in (int, float)
            or not 0 < threshold <= 1
            or not isinstance(fields, list)
            or any(not isinstance(k, str) or not k or k.startswith("_") for k in fields)
            or len(set(fields)) != len(fields) or set(fields).intersection(optional)
        ):
            raise ContractError("Invalid domain verification settings")
        if set(context).intersection([*fields, *optional]):
            raise ContractError("Context fields must be separate from equality guards")
        value = dict(
            domain=name,
            source_sha256=sha,
            version=mod.VERSION if mod else "containment-3-v1",
            minimum_containment=threshold,
            protect_fields=fields,
            compare_if_present=optional,
        )
        if context:
            value["context_fields"] = context
        resolved[name] = {
            **value,
            "default_file_sha256": file_sha256(base_file),
            "parameter_file_sha256": file_sha256(parameter_file),
            "digest": digest(value),
        }
    for s in config["sources"]:
        for change in (
            s.get("domain_overrides", {}),
            config.get("domain_overrides", {}).get(s["processing_domain"], {}),
        ):
            if "minhash" in change.get("dedup", {}):
                raise ContractError("Edit the shared candidate stage, not a source override")
    for change in config.get("domain_overrides", {}).values():
        if "minhash" in change.get("dedup", {}):
            raise ContractError("Cannot override MinHash for a run domain")
    return resolved


def selected_verifiers(config: dict) -> dict:
    """Expose the same resolved, scoped policies in both plan reports."""
    policies = config["domain_hooks"]
    if config["pipeline_mode"] == "test":
        domain = config["test_domain"]
        return {domain: policies[domain]}
    return dict(policies)


def _is_json_primitive_tree(value: object) -> bool:
    if value is None or type(value) in (str, int, float, bool):
        return True
    if type(value) is dict:
        return all(type(k) is str and _is_json_primitive_tree(v) for k, v in value.items())
    if type(value) is list:
        return all(_is_json_primitive_tree(v) for v in value)
    return False


def process(rows, transform, specs):
    """Domain code sees only immutable text and a private copy of the upstream structure."""
    import copy
    import json

    stage_hooks = {
        stage: {name: getattr(hooks(name, spec["source_sha256"]), stage, None) for name, spec in specs.items()}
        for stage in ("normalize", "clean")
    }
    has_normalize = any(stage_hooks["normalize"].values())
    has_clean = any(stage_hooks["clean"].values())
    payload_cache: dict[int, object] = {}

    def private_payload(row, *, reuse_for_clean: bool):
        key = id(row)
        if key in payload_cache:
            return copy.deepcopy(payload_cache[key])
        raw = row.get("_source_payload")
        if raw is not None and _is_json_primitive_tree(raw):
            if reuse_for_clean:
                payload_cache[key] = raw
            return copy.deepcopy(raw)
        parsed = json.loads(row["source_payload_json"])
        if reuse_for_clean:
            payload_cache[key] = parsed
            return copy.deepcopy(parsed)
        return parsed

    def invoke(row, stage):
        name = row["processing_domain"]
        hook = stage_hooks[stage].get(name)
        if not hook:
            return
        spec = specs[name]
        before_text = row["text"]
        reuse = stage == "normalize" and bool(stage_hooks["clean"].get(name))
        result = hook(before_text, private_payload(row, reuse_for_clean=reuse))
        if (
            not isinstance(result, dict)
            or set(result) != {"text", "reason", "keep", "evidence"}
            or not isinstance(result["text"], str)
            or type(result["keep"]) is not bool
            or not isinstance(result["reason"], str)
            or not result["reason"].strip()
        ):
            raise ContractError(f"Invalid {name}.{stage} result")
        if not result["keep"]:
            row["trace_rule_decision"] = {"reason_code": result["reason"], "keep": False}
        after_text = result["text"]
        before_hash = digest(before_text)
        after_hash = before_hash if (after_text is before_text or after_text == before_text) else digest(after_text)
        row[f"trace_{stage}_evidence"] = json.dumps(
            dict(
                policy=spec["digest"],
                before=before_hash,
                after=after_hash,
                reason=result["reason"],
                evidence=result["evidence"],
            ),
            ensure_ascii=False,
            sort_keys=True,
            allow_nan=False,
        )
        row["text"] = after_text

    if has_normalize:
        for row in rows:
            invoke(row, "normalize")
    active = [r for r in rows if (r.get("trace_rule_decision") or {}).get("keep", True)]
    if active:
        transform(active)
    if has_clean:
        for row in active:
            if (row.get("trace_rule_decision") or {}).get("keep", True):
                invoke(row, "clean")
