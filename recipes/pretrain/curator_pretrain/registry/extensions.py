# SPDX-License-Identifier: Apache-2.0
"""Versioned contributor bindings; factories return existing NeMo stages."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, canonical_json, file_sha256, validate_id

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage

SLOTS = frozenset(
    {
        "source_prepare",
        "cleaner",
        "after_clean",
        "rules",
        "dedup",
        "substring",
        "decontamination",
        "quality",
        "domains",
        "tokenizer",
        "data_mix",
    }
)
ACTIVE_SLOTS = frozenset({"source_prepare", "cleaner", "after_clean", "rules", "substring"})
_REGISTRY: dict[tuple[str, str, str], ComponentSpec] = {}


def _parameter_function(function: Callable, role: str) -> None:
    if not inspect.isfunction(function) or function.__name__ == "<lambda>":
        msg = f"A component {role} must be a named Python function"
        raise ContractError(msg)
    try:
        inspect.signature(function).bind({})
    except TypeError as exc:
        msg = f"A component {role} must accept one effective-parameter dictionary"
        raise ContractError(msg) from exc


@dataclass(frozen=True)
class ComponentSpec:
    name: str
    version: str
    slot: str
    factory: Callable[[dict[str, Any]], list[ProcessingStage]]
    parameter_definitions: Mapping[str, str]
    defaults: Mapping[str, Any]
    validate_parameters: Callable[[dict[str, Any]], None] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not isinstance(self.version, str):
            msg = "A component needs string name and version"
            raise ContractError(msg)
        validate_id(self.name)
        validate_id(self.version)
        if self.slot not in SLOTS:
            msg = "A component needs a declared slot and a named Python factory function"
            raise ContractError(msg)
        _parameter_function(self.factory, "factory")
        if self.validate_parameters is not None:
            _parameter_function(self.validate_parameters, "parameter validator")
        if not isinstance(self.parameter_definitions, Mapping) or not isinstance(self.defaults, Mapping):
            msg = "Component definitions and defaults must be mappings"
            raise ContractError(msg)
        if set(self.defaults) - set(self.parameter_definitions) or any(
            not isinstance(key, str) or not key or not isinstance(value, str) or not value.strip()
            for key, value in self.parameter_definitions.items()
        ):
            msg = "Every component parameter, including defaults, needs a nonempty definition"
            raise ContractError(msg)
        try:
            canonical_json(dict(self.defaults))
        except (TypeError, ValueError) as exc:
            msg = "Component defaults must be finite JSON values"
            raise ContractError(msg) from exc
        object.__setattr__(self, "defaults", deepcopy(dict(self.defaults)))
        object.__setattr__(self, "parameter_definitions", dict(self.parameter_definitions))


@dataclass(frozen=True)
class BoundComponent:
    spec: ComponentSpec
    parameters: dict[str, Any]

    def describe(self) -> dict[str, Any]:
        source = inspect.getsourcefile(self.spec.factory)
        if source is None:
            msg = "Component factories need inspectable project source"
            raise ContractError(msg)
        return {
            "name": self.spec.name,
            "version": self.spec.version,
            "slot": self.spec.slot,
            "parameters": deepcopy(self.parameters),
            "parameter_definitions": dict(self.spec.parameter_definitions),
            "factory": f"{self.spec.factory.__module__}.{self.spec.factory.__qualname__}",
            "factory_source_sha256": file_sha256(Path(source)),
        }

    def build(self) -> list[ProcessingStage]:
        from nemo_curator.stages.base import ProcessingStage

        stages = self.spec.factory(deepcopy(self.parameters))
        if (
            not isinstance(stages, list)
            or not stages
            or any(not isinstance(stage, ProcessingStage) for stage in stages)
        ):
            msg = "A contributor factory must return a nonempty list of NeMo ProcessingStage instances"
            raise ContractError(msg)
        return stages


def register_component(spec: ComponentSpec) -> None:
    key = (spec.slot, spec.name, spec.version)
    if key in _REGISTRY:
        msg = f"Component identity is already registered: {key}"
        raise ContractError(msg)
    _REGISTRY[key] = spec


def resolve_component(slot: str, selection: dict[str, Any]) -> BoundComponent:
    key = (slot, selection["name"], selection["version"])
    if key not in _REGISTRY:
        msg = f"Unregistered component: {key}; import its registration module explicitly"
        raise ContractError(msg)
    spec = _REGISTRY[key]
    supplied = selection.get("parameters", {})
    effective = {**deepcopy(dict(spec.defaults)), **deepcopy(supplied)}
    if set(effective) != set(spec.parameter_definitions):
        msg = "Component parameters contain unknown keys or omit required values"
        raise ContractError(msg)
    canonical_json(effective)
    if spec.validate_parameters is not None:
        spec.validate_parameters(deepcopy(effective))
    return BoundComponent(spec, effective)


def _component_root(recipe_dir: Path) -> Path:
    """Installed plans read package data from resources, but execute sibling Python modules."""
    from curator_pretrain.shared.paths import PACKAGE_DIR

    if recipe_dir == PACKAGE_DIR / "resources":
        return PACKAGE_DIR
    return recipe_dir


def _tracked_functions(binding: BoundComponent, recipe_dir: Path) -> None:
    for function in (binding.spec.factory, binding.spec.validate_parameters):
        if function is None:
            continue
        source = inspect.getsourcefile(function)
        if source is None or not Path(source).resolve().is_relative_to(_component_root(recipe_dir)):
            msg = "Component factories and validators must be captured in the recipe source snapshot"
            raise ContractError(msg)


def resolve_extensions(
    config: dict[str, Any], recipe_dir: Path, *, whitespace_cap: int | None = None
) -> dict[str, list[BoundComponent]]:
    from curator_pretrain.registry.profiles import common_policy

    settings = config.get("extensions", {})
    for module in settings.get("modules", []):
        try:
            module_spec = importlib.util.find_spec(module)
        except (ModuleNotFoundError, ValueError) as exc:
            msg = f"Cannot find the contribution registration module: {module}"
            raise ContractError(msg) from exc
        if (
            module_spec is None
            or not module_spec.origin
            or not Path(module_spec.origin).resolve().is_relative_to(_component_root(recipe_dir))
        ):
            msg = "Contribution modules must live under the tracked recipe source directory"
            raise ContractError(msg)
        importlib.import_module(module)
    cleaner = deepcopy(settings.get("cleaner") or {"name": "marin_whitespace", "version": "1", "parameters": {}})
    if (cleaner["name"], cleaner["version"]) == ("marin_whitespace", "1"):
        cleaner.setdefault("parameters", {}).setdefault(
            "max_whitespace_run_chars",
            whitespace_cap
            if whitespace_cap is not None
            else common_policy(config)["normalize"]["max_whitespace_run_chars"],
        )
    selected = {"cleaner": [resolve_component("cleaner", cleaner)]}
    for slot in SLOTS - {"cleaner"}:
        value = settings.get(slot, [] if slot == "after_clean" else None)
        selections = value if slot == "after_clean" else ([value] if value else [])
        selected[slot] = [resolve_component(slot, item) for item in selections]
    for bindings in selected.values():
        for binding in bindings:
            _tracked_functions(binding, recipe_dir)
    return selected


def component_catalog(config: dict[str, Any], recipe_dir: Path) -> dict[str, Any]:
    from curator_pretrain.registry.source_recipes import source_binding
    from curator_pretrain.stages.s01_normalize.rules import rule_catalog

    selected = resolve_extensions(config, recipe_dir)
    return {
        "active_slots": sorted(ACTIVE_SLOTS),
        "reserved_slots": sorted(SLOTS - ACTIVE_SLOTS),
        "factories_instantiated": False,
        "native_rule_filters": rule_catalog(),
        "source_recipes": [
            {
                "source_id": source["source_id"],
                "recipe": source["resolved_source_recipe"],
                "component": source_binding(source).describe()
                if source["resolved_source_recipe"]["status"] == "wired"
                else None,
            }
            for source in config.get("sources", [])
        ],
        "registered": [
            {
                "slot": spec.slot,
                "name": spec.name,
                "version": spec.version,
                "parameter_definitions": dict(spec.parameter_definitions),
                "defaults": dict(spec.defaults),
                "required_parameters": sorted(set(spec.parameter_definitions) - set(spec.defaults)),
            }
            for _, spec in sorted(_REGISTRY.items())
        ],
        "selected": {slot: [binding.describe() for binding in bindings] for slot, bindings in selected.items()},
    }


def _build_marin_whitespace(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from nemo_curator.stages.text.modifiers.modifier import Modify

    from curator_pretrain.stages.s01_normalize.cleaning import MarinWhitespaceModifier

    return [Modify(modifier_fn=MarinWhitespaceModifier(parameters["max_whitespace_run_chars"]))]


def _validate_lines(parameters: dict[str, Any]) -> None:
    lines = parameters["patterns"]
    if (
        not isinstance(lines, list)
        or not lines
        or any(not isinstance(line, str) or not line or "\n" in line for line in lines)
    ):
        msg = "patterns must be a nonempty list of literal nonempty single lines"
        raise ContractError(msg)


def _build_lines(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from nemo_curator.stages.text.modifiers.modifier import Modify
    from nemo_curator.stages.text.modifiers.string.line_remover import LineRemover

    return [Modify(modifier_fn=LineRemover(parameters["patterns"]))]


register_component(
    ComponentSpec(
        name="nemo_remove_lines",
        version="1",
        slot="after_clean",
        factory=_build_lines,
        validate_parameters=_validate_lines,
        parameter_definitions={
            "patterns": "Required literal full lines, case and whitespace sensitive. LF separates lines."
        },
        defaults={},
    )
)


def _build_source_preparation(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from curator_pretrain.stages.s01_normalize.source_preparation import build_source_stages

    return build_source_stages(parameters)


def _validate_source_preparation(parameters: dict[str, Any]) -> None:
    from curator_pretrain.stages.s01_normalize.source_preparation import validate_source_parameters

    validate_source_parameters(parameters)


register_component(
    ComponentSpec(
        name="marin_source_preparation",
        version="1",
        slot="source_prepare",
        factory=_build_source_preparation,
        validate_parameters=_validate_source_preparation,
        parameter_definitions={
            "method": "Versioned pure record-construction semantics; exact allowed names and branch provenance are in SOURCE_RECIPES.md.",
            "options": "Complete source-specific fields, predicates and rendering options; each option is defined in SOURCE_RECIPES.md and the selected versioned recipe.",
        },
        defaults={},
    )
)


register_component(
    ComponentSpec(
        name="marin_whitespace",
        version="1",
        slot="cleaner",
        factory=_build_marin_whitespace,
        parameter_definitions={
            "max_whitespace_run_chars": "Positive integer Unicode characters retained per whitespace run; default 128 from the pinned Marin profile; changing it changes formatting semantics."
        },
        defaults={"max_whitespace_run_chars": 128},
    )
)


def _build_nemo_rules(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from curator_pretrain.stages.s01_normalize.rules import build_rule_stages

    return build_rule_stages(parameters)


def _validate_nemo_rules(parameters: dict[str, Any]) -> None:
    from curator_pretrain.stages.s01_normalize.rules import validate_rule_parameters

    validate_rule_parameters(parameters)


register_component(
    ComponentSpec(
        name="nemo_heuristic_rules",
        version="1",
        slot="rules",
        factory=_build_nemo_rules,
        parameter_definitions={
            "filters": "Nonempty ordered native rule selections; each declares id, name, parameters and optional language/data-type applicability; all applicable rules must pass. Definitions and defaults are listed in components.native_rule_filters and PARAMETERS.md."
        },
        defaults={},
        validate_parameters=_validate_nemo_rules,
    )
)
