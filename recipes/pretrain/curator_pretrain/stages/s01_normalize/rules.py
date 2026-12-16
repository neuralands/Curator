# SPDX-License-Identifier: Apache-2.0
"""Declared rule policies; all scoring and thresholds use NeMo DocumentFilters."""

from __future__ import annotations

import importlib
import inspect
import math
from copy import deepcopy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import DATA_TYPES, ContractError, canonical_label, validate_id

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage

STRING_FILTERS = "nemo_curator.stages.text.filters.heuristic.string"
REPETITION_FILTERS = "nemo_curator.stages.text.filters.heuristic.repetition.repetition"
DECISION_FIELD = "trace_rule_decision"


@dataclass(frozen=True)
class RuleSpec:
    module: str
    implementation: str
    defaults: dict[str, Any]
    definitions: dict[str, str]
    validate_parameters: Any = None


RULES = {
    "word_count": RuleSpec(
        STRING_FILTERS,
        "WordCountFilter",
        {"min_words": 50, "max_words": 100000, "lang": "en"},
        {
            "min_words": "Inclusive minimum native word count, integer >=0, default 50; not Qwen tokens.",
            "max_words": "Inclusive maximum native word count, integer >=min_words, default 100000.",
            "lang": "Native splitting language, default en; zh uses Jieba, ja uses MeCab; others use whitespace.",
        },
    ),
    "non_alphanumeric": RuleSpec(
        STRING_FILTERS,
        "NonAlphaNumericFilter",
        {"max_non_alpha_numeric_to_text_ratio": 0.25},
        {
            "max_non_alpha_numeric_to_text_ratio": "Maximum excluded-character fraction, [0,1], inclusive <=, default 0.25; native ASCII regex includes newline and ?!,. and is English-only.",
        },
    ),
    "number_ratio": RuleSpec(
        STRING_FILTERS,
        "NumbersFilter",
        {"max_number_to_text_ratio": 0.15},
        {
            "max_number_to_text_ratio": "Maximum native digit-character count / all characters, [0,1], inclusive <=, default 0.15; can damage math/code.",
        },
    ),
    "repeated_lines": RuleSpec(
        REPETITION_FILTERS,
        "RepeatedLinesFilter",
        {"max_repeated_line_fraction": 0.7},
        {
            "max_repeated_line_fraction": "Despite its native name, minimum unique nonblank lines / all nonblank lines, [0,1], inclusive >=, default 0.7; not the allowed duplicate fraction.",
        },
    ),
    "repeated_paragraphs": RuleSpec(
        REPETITION_FILTERS,
        "RepeatedParagraphsFilter",
        {"max_repeated_paragraphs_ratio": 0.7},
        {
            "max_repeated_paragraphs_ratio": "Despite its native name, minimum unique paragraphs / all paragraphs, [0,1], inclusive >=, default 0.7; native paragraphs split on double newlines, including empty pieces.",
        },
    ),
}


def register_rule(name: str, spec: RuleSpec) -> None:
    """Add a version-named DocumentFilter through a tracked contribution module."""
    validate_id(name)
    if name in RULES:
        msg = f"Rule already registered: {name}"
        raise ContractError(msg)
    if (
        not isinstance(spec, RuleSpec)
        or set(spec.defaults) != set(spec.definitions)
        or any(not isinstance(value, str) or not value.strip() for value in spec.definitions.values())
    ):
        msg = "Every domain-rule parameter needs a default and a definition"
        raise ContractError(msg)
    if (
        not spec.module.startswith(
            (
                "curator_pretrain.stages.s01_normalize.domain_rules.",
                "curator_pretrain.stages.s02_curation.domain_rules.",
                "curator_pretrain.domain_recipes.",
            )
        )
        or not spec.implementation.isidentifier()
    ):
        msg = "Domain rules must live in the tracked domain_rules package"
        raise ContractError(msg)
    if not inspect.isfunction(spec.validate_parameters) or spec.validate_parameters.__name__ == "<lambda>":
        msg = "Domain rules need a named parameter-validation function"
        raise ContractError(msg)
    spec.validate_parameters(deepcopy(spec.defaults))
    RULES[name] = deepcopy(spec)


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _scope(value: object) -> dict[str, list[str]]:
    _require(
        isinstance(value, dict) and not set(value) - {"languages", "data_types"},
        "Rule apply_to supports languages and data_types",
    )
    normalized = deepcopy(value)
    for key, items in value.items():
        _require(
            isinstance(items, list)
            and bool(items)
            and all(isinstance(item, str) and item for item in items)
            and len(set(items)) == len(items),
            "Rule applicability needs nonempty, distinct string lists",
        )
        if key == "data_types":
            labels = [canonical_label(item) for item in items]
            _require(len(set(labels)) == len(labels), "Duplicate rule applicability data type")
            _require(set(labels) <= DATA_TYPES, "Unknown rule applicability data type")
            normalized[key] = labels
    return normalized


def resolve_rules(parameters: dict[str, Any]) -> list[dict[str, Any]]:
    entries = parameters.get("filters")
    _require(
        set(parameters) == {"filters"} and isinstance(entries, list) and bool(entries),
        "Selected nemo_heuristic_rules needs a nonempty filters list",
    )
    resolved, identities = [], set()
    for entry in entries:
        _require(
            isinstance(entry, dict)
            and not set(entry) - {"id", "name", "parameters", "apply_to"}
            and entry.get("name") in RULES,
            "Unknown or malformed NeMo rule selection",
        )
        name, identity = entry["name"], entry.get("id", entry["name"])
        _require(isinstance(identity, str), "Rule id must be a string")
        validate_id(identity)
        _require(identity not in identities, "Rule IDs must be distinct; declare IDs when reusing a filter")
        identities.add(identity)
        spec, supplied = RULES[name], entry.get("parameters", {})
        _require(
            isinstance(supplied, dict) and not set(supplied) - set(spec.defaults), "Unknown native rule parameter"
        )
        effective = {**spec.defaults, **supplied}
        scope = _scope(entry.get("apply_to", {}))
        if spec.validate_parameters is not None:
            spec.validate_parameters(effective)
        elif name == "word_count":
            _require(
                all(
                    isinstance(effective[key], int) and not isinstance(effective[key], bool)
                    for key in ("min_words", "max_words")
                )
                and 0 <= effective["min_words"] <= effective["max_words"],
                "Word count needs integer 0 <= min_words <= max_words",
            )
            _require(
                isinstance(effective["lang"], str) and bool(effective["lang"]),
                "Word count lang must be explicit and nonempty",
            )
            effective["lang"] = effective["lang"].lower()
            _require(
                not scope.get("languages") or scope["languages"] == [effective["lang"]],
                "A word-count rule's language scope must agree with its splitting language",
            )
        else:
            _require(
                all(
                    isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and 0 <= v <= 1
                    for v in effective.values()
                ),
                "Rule ratio thresholds must be finite numbers in [0,1]",
            )
        if name == "non_alphanumeric":
            _require(
                scope.get("languages") == ["en"],
                "Native NonAlphaNumericFilter is ASCII-based; explicitly scope it to languages=[en]",
            )
        resolved.append(
            {
                "id": identity,
                "name": name,
                "parameters": effective,
                "apply_to": scope,
                "implementation": f"{spec.module}.{spec.implementation}",
                "parameter_definitions": spec.definitions,
            }
        )
    return resolved


def validate_rule_parameters(parameters: dict[str, Any]) -> None:
    resolve_rules(parameters)


def applies(rule: dict[str, Any], language: str | None, data_types: list[str]) -> bool:
    scope = rule["apply_to"]
    return ("languages" not in scope or language in scope["languages"]) and (
        "data_types" not in scope or bool(set(data_types) & set(scope["data_types"]))
    )


@dataclass(frozen=True)
class RuleDecision:
    rules: list[dict[str, Any]]

    def decide(self, text: str, language: str | None, data_types: list[str], **signals: object) -> dict[str, Any]:
        failed, skipped, evaluated = [], [], []
        for index, rule in enumerate(self.rules):
            if not applies(rule, language, data_types):
                skipped.append(rule["id"])
                continue
            value = signals[f"trace_rule_pass_{index}"]
            _require(isinstance(value, bool), "Every applicable rule must emit a definite boolean pass/fail")
            evaluated.append(rule["id"])
            if not bool(value):
                failed.append(rule["id"])
        keep = bool(text.strip()) and not failed
        reason = (
            "empty_text"
            if not text.strip()
            else "rule_failed:" + ",".join(failed)
            if failed
            else "rules_passed"
            if evaluated
            else "no_applicable_rules"
        )
        return {
            "keep": keep,
            "reason_code": reason,
            "failed_rules": failed,
            "skipped_rules": skipped,
            "evaluated_rules": evaluated,
        }


def decision_keep(decision: dict[str, Any]) -> bool:
    return decision["keep"]


def decision_reason(decision: dict[str, Any]) -> str:
    return decision["reason_code"]


@dataclass(frozen=True)
class ScopedRuleScore:
    rule: dict[str, Any]
    native: Any

    def score(self, text: str, language: str | None, data_types: list[str]) -> object:
        if not text.strip() or not applies(self.rule, language, data_types):
            return None
        value = self.native.score_document(text)
        if value is None:
            msg = "Applicable domain filter returned no score"
            raise ContractError(msg)
        return value

    def keep(self, value: object) -> bool:
        return True if value is None else bool(self.native.keep_document(value))


def build_rule_stages(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from nemo_curator.stages.text.modifiers.modifier import Modify

    rules, stages = resolve_rules(parameters), []
    for index, rule in enumerate(rules):
        spec = RULES[rule["name"]]
        native = getattr(importlib.import_module(spec.module), spec.implementation)(**rule["parameters"])
        scoped = ScopedRuleScore(rule, native)
        score = Modify(
            modifier_fn=scoped.score,
            input_fields=[["text", "language", "data_types"]],
            output_fields=f"trace_rule_score_{index}",
        )
        keep = Modify(
            modifier_fn=scoped.keep,
            input_fields=f"trace_rule_score_{index}",
            output_fields=f"trace_rule_pass_{index}",
        )
        score.name, keep.name = f"rule_{index}_score", f"rule_{index}_keep"
        stages.extend([score, keep])
    stages.append(
        Modify(
            modifier_fn=RuleDecision(rules).decide,
            input_fields=[["text", "language", "data_types", *(f"trace_rule_pass_{i}" for i in range(len(rules)))]],
            output_fields=DECISION_FIELD,
        )
    )
    return stages


def rule_catalog() -> list[dict[str, Any]]:
    return [
        {
            "name": name,
            "implementation": f"{spec.module}.{spec.implementation}",
            "defaults": spec.defaults,
            "parameter_definitions": spec.definitions,
        }
        for name, spec in RULES.items()
    ]
