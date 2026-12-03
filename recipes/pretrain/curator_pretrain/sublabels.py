# SPDX-License-Identifier: Apache-2.0
"""Source metadata and conservative CPU rules, independent of semantic domains."""

from __future__ import annotations

import json
import re
from copy import deepcopy
from pathlib import Path, PurePosixPath
from typing import Any

from .contracts import ContractError, digest, file_sha256

DEFAULT_PROFILES = Path(__file__).resolve().parents[1] / "configs" / "sublabel-profiles.json"
SCHEMA = "source-sublabels-v1"
LABEL_FIELDS = frozenset(
    {
        "sublabels",
        "sublabel_evidence",
        "sublabel_schema_version",
        "trace_sublabel_profile",
        "trace_sublabel_policy_sha256",
    }
)
EVIDENCE_FIELDS = ("axis", "value", "raw_value_json", "method", "field", "scope")
AXIS_KEYS = {"name", "vocabulary", "fields", "path_fields", "code_fences", "scope"}
FENCES = re.compile(r"(?m)^ {0,3}(`{3,}|~{3,})([^\r\n]*)\r?$")


def _key(value: str) -> str:
    return " ".join(value.strip().casefold().split())


def _strings(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) and item for item in value)


def _validate_vocabulary(vocabulary: object) -> None:
    if (
        not isinstance(vocabulary, dict)
        or set(vocabulary) != {"values", "aliases"}
        or not _strings(vocabulary["values"])
        or len(set(vocabulary["values"])) != len(vocabulary["values"])
        or "unknown" not in vocabulary["values"]
        or not isinstance(vocabulary["aliases"], dict)
        or any(
            not isinstance(key, str) or not key or not isinstance(value, str) or value not in vocabulary["values"]
            for key, value in vocabulary["aliases"].items()
        )
    ):
        msg = "Sublabel vocabularies require canonical values, unknown and aliases into that vocabulary"
        raise ContractError(msg)
    aliases = {_key(key): value for key, value in vocabulary["aliases"].items()}
    for value in vocabulary["values"]:
        if value != _key(value) or aliases.get(value, value) != value:
            msg = "Canonical sublabels cannot be shadowed by aliases"
            raise ContractError(msg)
    if len(aliases) != len(vocabulary["aliases"]):
        msg = "Sublabel aliases collide after case/whitespace normalization"
        raise ContractError(msg)


def _validate_profile(name: str, profile: object, vocabularies: dict) -> None:
    if (
        not isinstance(name, str)
        or not name
        or not isinstance(profile, dict)
        or set(profile) != {"version", "axes"}
        or not isinstance(profile["version"], str)
        or not profile["version"]
        or not isinstance(profile["axes"], list)
    ):
        msg = "A sublabel profile needs its version and ordered axes"
        raise ContractError(msg)
    names = set()
    for axis in profile["axes"]:
        if (
            not isinstance(axis, dict)
            or set(axis) != AXIS_KEYS
            or not isinstance(axis["name"], str)
            or not re.fullmatch(r"[a-z][a-z0-9_]*", axis["name"])
            or axis["name"] in names
            or (
                axis["vocabulary"] is not None
                and (not isinstance(axis["vocabulary"], str) or axis["vocabulary"] not in vocabularies)
            )
            or not _strings(axis["fields"])
            or not _strings(axis["path_fields"])
            or type(axis["code_fences"]) is not bool
            or not isinstance(axis["scope"], str)
            or axis["scope"] not in {"record", "file", "seed"}
            or ((axis["path_fields"] or axis["code_fences"]) and axis["vocabulary"] != "code_language")
        ):
            msg = f"Invalid sublabel axis in profile {name}"
            raise ContractError(msg)
        names.add(axis["name"])


def load_sublabel_profiles(path: Path = DEFAULT_PROFILES) -> dict[str, Any]:
    blob = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(blob, dict)
        or set(blob)
        != {
            "schema_version",
            "version",
            "default_profile",
            "code_profile",
            "vocabularies",
            "extensions",
            "profiles",
            "recipe_bindings",
        }
        or blob["schema_version"] != "1.0"
        or not isinstance(blob["version"], str)
        or not blob["version"]
        or any(
            not isinstance(blob[key], dict) for key in ("vocabularies", "extensions", "profiles", "recipe_bindings")
        )
    ):
        msg = "Invalid versioned sublabel registry"
        raise ContractError(msg)
    for vocabulary in blob["vocabularies"].values():
        _validate_vocabulary(vocabulary)
    code_values = blob["vocabularies"].get("code_language", {}).get("values", [])
    if any(
        not isinstance(key, str) or not key.startswith(".") or value not in code_values
        for key, value in blob["extensions"].items()
    ):
        msg = "File extensions must map into the code_language vocabulary"
        raise ContractError(msg)
    for name, profile in blob["profiles"].items():
        _validate_profile(name, profile, blob["vocabularies"])
    if any(
        not isinstance(blob[key], str) or blob[key] not in blob["profiles"]
        for key in ("default_profile", "code_profile")
    ) or any(
        not isinstance(key, str) or not key or not isinstance(value, str) or value not in blob["profiles"]
        for key, value in blob["recipe_bindings"].items()
    ):
        msg = "Sublabel bindings must reference declared profiles"
        raise ContractError(msg)
    return {**blob, "file_sha256": file_sha256(path)}


def resolve_sublabel_profile(source: dict[str, Any], registry: dict[str, Any]) -> dict[str, Any]:
    name = source.get("sublabel_profile") or registry["recipe_bindings"].get(source.get("source_recipe"))
    name = name or registry["code_profile" if "code" in source.get("data_types", []) else "default_profile"]
    if not isinstance(name, str) or name not in registry["profiles"]:
        msg = f"Undefined sublabel profile: {name!r}"
        raise ContractError(msg)
    policy = deepcopy(
        {
            "name": name,
            "schema_version": SCHEMA,
            "registry_version": registry["version"],
            **registry["profiles"][name],
            "vocabularies": registry["vocabularies"],
            "extensions": registry["extensions"],
        }
    )
    return {**policy, "policy_sha256": digest(policy)}


def _field_values(record: object, path: str) -> list[str]:
    """Read declared metadata paths; '*' traverses an explicitly named list."""
    values = [record]
    for part in path.split("."):
        values = [
            child
            for value in values
            for child in (
                value
                if part == "*" and isinstance(value, list)
                else [value[part]]
                if isinstance(value, dict) and part in value
                else []
            )
        ]
    return [value for value in values if isinstance(value, str) and value.strip()]


def _evidence(axis: dict, raw: str | None, value: str | None, method: str, field: str) -> dict[str, str]:
    scope = "file" if method == "path" else "record" if method == "code_fence" else axis["scope"]
    return {
        "axis": axis["name"],
        "value": value or "unknown",
        "raw_value_json": json.dumps(raw, ensure_ascii=True),
        "method": method,
        "field": field,
        "scope": scope,
    }


class Sublabeler:
    def __init__(self, policy: dict[str, Any]):
        self.policy = policy
        self.vocabularies = {
            name: {
                **{value: value for value in item["values"]},
                **{_key(key): value for key, value in item["aliases"].items()},
            }
            for name, item in policy["vocabularies"].items()
        }

    def _canonical(self, raw: str, vocabulary: str | None) -> str | None:
        key = _key(raw)
        try:
            key.encode("utf-8")
        except UnicodeEncodeError:
            return None
        return self.vocabularies[vocabulary].get(key) if vocabulary else key.replace(" ", "_")

    def _paths(self, original: object, axis: dict) -> list[dict[str, str]]:
        evidence = []
        for field in axis["path_fields"]:
            for raw in _field_values(original, field):
                suffix = PurePosixPath(raw.replace("\\", "/")).suffix
                value = self.policy["extensions"].get(suffix)
                value = value or self.policy["extensions"].get(suffix.lower())
                if value:
                    evidence.append(_evidence(axis, raw, value, "path", field))
        return evidence

    def _fences(self, text: str, axis: dict) -> list[dict[str, str]]:
        evidence, opening = [], None
        for match in FENCES.finditer(text):
            marker, info = match.groups()
            info = info.strip()
            if opening:
                if marker[0] == opening[0] and len(marker) >= len(opening) and not info:
                    opening = None
                continue
            if marker[0] == "`" and "`" in info:
                continue
            opening = marker
            if info:
                raw = info.split()[0].removeprefix("{.").removesuffix("}")
                value = self._canonical(raw, axis["vocabulary"])
                if value:
                    evidence.append(_evidence(axis, raw, value, "code_fence", "text"))
        return evidence

    def _axis(self, original: object, text: str | None, axis: dict) -> list[dict[str, str]]:
        evidence = []
        for field in axis["fields"]:
            for raw in _field_values(original, field):
                value = self._canonical(raw, axis["vocabulary"])
                evidence.append(_evidence(axis, raw, value, "upstream" if value else "upstream_unmapped", field))
        if not any(row["value"] != "unknown" for row in evidence):
            evidence.extend(self._paths(original, axis))
        if not any(row["value"] != "unknown" for row in evidence) and axis["code_fences"] and text:
            evidence.extend(self._fences(text, axis))
        if not any(row["value"] != "unknown" for row in evidence):
            evidence.append(_evidence(axis, None, "unknown", "unknown", ""))
        return evidence

    def __call__(self, original: object, text: str | None) -> dict[str, Any]:
        tags, evidence = set(), []
        for axis in self.policy["axes"]:
            entries = self._axis(original, text, axis)
            selected = {row["value"] for row in entries if row["value"] != "unknown"}
            tags.update(f"{axis['name']}:{value}" for value in selected or {"unknown"})
            evidence.extend(entries)
        unique = {json.dumps(row, sort_keys=True): row for row in evidence}
        return {
            "sublabels": sorted(tags),
            "sublabel_evidence": [unique[key] for key in sorted(unique)],
            "sublabel_schema_version": SCHEMA,
            "trace_sublabel_profile": self.policy["name"],
            "trace_sublabel_policy_sha256": self.policy["policy_sha256"],
        }


def validate_sublabel_record(row: dict[str, Any], policy: dict[str, Any]) -> None:
    """Publication binds label values and evidence to the consumed policy."""
    if (
        row.get("sublabel_schema_version") != SCHEMA
        or row.get("trace_sublabel_profile") != policy["name"]
        or row.get("trace_sublabel_policy_sha256") != policy["policy_sha256"]
        or not isinstance(row.get("sublabels"), list)
        or not isinstance(row.get("sublabel_evidence"), list)
    ):
        msg = "Sublabels must retain their schema and consumed source policy"
        raise ContractError(msg)
    axes = {axis["name"]: axis for axis in policy["axes"]}
    selected = {name: set() for name in axes}
    seen = set()
    for entry in row["sublabel_evidence"]:
        if (
            not isinstance(entry, dict)
            or set(entry) != set(EVIDENCE_FIELDS)
            or any(not isinstance(entry[key], str) for key in EVIDENCE_FIELDS)
            or entry["axis"] not in axes
        ):
            msg = "Malformed sublabel evidence"
            raise ContractError(msg)
        axis = axes[entry["axis"]]
        seen.add(entry["axis"])
        method = entry["method"]
        field = entry["field"]
        valid = (
            (method in {"upstream", "upstream_unmapped"} and field in axis["fields"])
            or (method == "path" and field in axis["path_fields"])
            or (method == "code_fence" and axis["code_fences"] and field == "text")
            or (method == "unknown" and field == "" and entry["value"] == "unknown")
        )
        expected_scope = "file" if method == "path" else "record" if method == "code_fence" else axis["scope"]
        vocabulary = axis["vocabulary"]
        if (
            not valid
            or entry["scope"] != expected_scope
            or (vocabulary and entry["value"] not in policy["vocabularies"][vocabulary]["values"])
        ):
            msg = "Sublabel evidence does not follow its source policy"
            raise ContractError(msg)
        try:
            raw = json.loads(entry["raw_value_json"])
        except (ValueError, TypeError) as exc:
            msg = "Sublabel raw evidence must be JSON text"
            raise ContractError(msg) from exc
        if raw is not None and not isinstance(raw, str):
            msg = "Sublabel evidence contains a non-string original value"
            raise ContractError(msg)
        if entry["value"] != "unknown":
            selected[entry["axis"]].add(entry["value"])
    expected = sorted(f"{name}:{value}" for name, values in selected.items() for value in values or {"unknown"})
    if seen != set(axes) or row["sublabels"] != expected:
        msg = "Sublabels differ from their canonical evidence"
        raise ContractError(msg)
