# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import re
from copy import deepcopy
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.core.sublabel_contract import SCHEMA
from curator_pretrain.shared.paths import RECIPE_DIR

if TYPE_CHECKING:
    from pathlib import Path

DEFAULT_PROFILES = RECIPE_DIR / "configs" / "labels" / "sublabel-profiles.json"


AXIS_KEYS = {"name", "vocabulary", "fields", "path_fields", "code_fences", "scope"}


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
