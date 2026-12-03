# SPDX-License-Identifier: Apache-2.0
"""Configuration binds source identities to complete preprocessing recipes."""

from __future__ import annotations

import fnmatch
import json
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError, digest, file_sha256
from curator_pretrain.shared.paths import RECIPE_DIR

DEFAULT_SOURCE_RECIPES = RECIPE_DIR / "configs" / "sources" / "source-recipes.json"

if TYPE_CHECKING:
    from curator_pretrain.registry.extensions import BoundComponent


def load_source_recipes(path: Path = DEFAULT_SOURCE_RECIPES) -> dict[str, Any]:
    blob = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(blob, dict)
        or set(blob) != {"schema_version", "reference_commit", "default_recipe", "recipes", "source_bindings"}
        or blob["schema_version"] != "1.0"
        or blob["reference_commit"] != MARIN_COMMIT
        or not isinstance(blob["recipes"], dict)
        or not isinstance(blob["source_bindings"], dict)
        or not isinstance(blob["default_recipe"], str)
    ):
        msg = "Invalid pinned source-recipe registry"
        raise ContractError(msg)
    for name, recipe in blob["recipes"].items():
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(recipe, dict)
            or set(recipe)
            != {
                "version",
                "status",
                "description",
                "fields",
                "normalize",
                "transform",
                "input_scope",
                "marin_branch",
                "file_selection",
            }
            or recipe["status"] not in {"wired", "unsupported"}
            or not isinstance(recipe["version"], str)
            or not recipe["version"]
        ):
            msg = f"Invalid source recipe: {name}"
            raise ContractError(msg)
        selection = recipe["file_selection"]
        if (
            not isinstance(selection, dict)
            or set(selection) != {"include", "exclude", "root_required"}
            or type(selection["root_required"]) is not bool
            or any(
                not isinstance(selection[key], list)
                or any(not isinstance(pattern, str) or not pattern for pattern in selection[key])
                for key in ("include", "exclude")
            )
        ):
            msg = "Source file selection requires glob lists and a root_required boolean"
            raise ContractError(msg)
        if recipe["status"] == "wired" and (
            not isinstance(recipe["fields"], dict)
            or set(recipe["fields"]) != {"text_field", "id_field"}
            or not isinstance(recipe["fields"]["text_field"], str)
            or not recipe["fields"]["text_field"]
            or (
                recipe["fields"]["id_field"] is not None
                and (not isinstance(recipe["fields"]["id_field"], str) or not recipe["fields"]["id_field"])
            )
            or not isinstance(recipe["normalize"], dict)
            or set(recipe["normalize"]) - {"bare", "drop_fields", "dedup_mode"}
            or not isinstance(recipe["transform"], dict)
            or set(recipe["transform"]) != {"name", "version", "parameters"}
        ):
            msg = f"Invalid source fields/normalization overrides: {name}"
            raise ContractError(msg)
    if blob["default_recipe"] not in blob["recipes"] or any(
        not isinstance(key, str) or not key or not isinstance(value, str) or value not in blob["recipes"]
        for key, value in blob["source_bindings"].items()
    ):
        msg = "Source bindings must reference declared recipes"
        raise ContractError(msg)
    return {**blob, "file_sha256": file_sha256(path)}


def bind_source_recipe(source: dict[str, Any], registry: dict[str, Any]) -> None:
    name = source.get("source_recipe") or registry["source_bindings"].get(
        source["source_id"], registry["default_recipe"]
    )
    if name not in registry["recipes"]:
        msg = f"Undefined source recipe: {name}"
        raise ContractError(msg)
    recipe = deepcopy(registry["recipes"][name])
    custom_mapping = name == registry["default_recipe"] and source["source_id"] not in registry["source_bindings"]
    for key, declared in recipe["fields"].items():
        value = declared
        if custom_mapping:
            value = source.get(key, value)
        elif key in source and source[key] != value:
            msg = f"Source {key} conflicts with its complete recipe; clone/version the recipe instead of partially overriding it"
            raise ContractError(msg)
        source[key] = value
    if custom_mapping:
        recipe["fields"] = {key: source.get(key, value) for key, value in recipe["fields"].items()}
        recipe["transform"]["parameters"]["options"]["text_field"] = source["text_field"]
    source["source_recipe"] = name
    source["resolved_source_recipe"] = {"name": name, **recipe, "recipe_sha256": digest(recipe)}


def require_source_recipe(source: dict[str, Any]) -> dict[str, Any]:
    recipe = source["resolved_source_recipe"]
    if recipe["status"] != "wired":
        msg = f"Source recipe {recipe['name']} has unsupported preprocessing; preserve L0 and contribute the missing adapter"
        raise ContractError(msg)
    return recipe


def source_binding(source: dict[str, Any]) -> BoundComponent:
    from curator_pretrain.registry.extensions import _tracked_functions, resolve_component

    recipe = require_source_recipe(source)
    binding = resolve_component("source_prepare", recipe["transform"])
    _tracked_functions(binding, RECIPE_DIR)
    return binding


def needs_raw_text(source: dict[str, Any]) -> bool:
    transform = source.get("resolved_source_recipe", {}).get("transform") or {}
    return transform.get("parameters", {}).get("method", "identity") == "identity"


def input_relative_name(source: dict[str, Any], filename: str) -> str | None:
    if not source.get("input_root"):
        return None
    try:
        return Path(filename).resolve().relative_to(Path(source["input_root"]).resolve()).as_posix()
    except ValueError as exc:
        msg = "A source file escapes its declared upstream input_root"
        raise ContractError(msg) from exc


def validate_source_scope(source: dict[str, Any], files: list[dict] | None = None) -> None:
    selection = require_source_recipe(source)["file_selection"]
    entries = (
        files
        if files is not None
        else [
            {"name": Path(filename).name, "relative_name": input_relative_name(source, filename)}
            for filename in source["files"]
        ]
    )
    for item in entries:
        name = item.get("relative_name") or (None if selection["root_required"] else item["name"])
        if (
            name is None
            or not any(fnmatch.fnmatchcase(name, pattern) for pattern in selection["include"])
            or any(fnmatch.fnmatchcase(name, pattern) for pattern in selection["exclude"])
        ):
            msg = "Declared raw files do not match the selected source subset; set input_root and select the pinned upstream files before normalize"
            raise ContractError(msg)
