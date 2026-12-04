# SPDX-License-Identifier: Apache-2.0
"""One-to-one source semantics composed with native NeMo Modify before normalize."""

from __future__ import annotations

import json
from copy import deepcopy
from dataclasses import dataclass
from hashlib import sha256
from itertools import pairwise
from math import isfinite
from typing import TYPE_CHECKING, Any

from curator_pretrain._vendor import marin_sources
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s01_normalize.source_readers import RecordIssue

if TYPE_CHECKING:
    from collections.abc import Iterable

    from nemo_curator.stages.base import ProcessingStage

METHODS = {
    "tagged_fields": marin_sources.tagged_fields,
    "penfever": marin_sources.penfever,
    "superior_reasoning": marin_sources.superior_reasoning,
    "gpt_oss_rollouts": marin_sources.gpt_oss_rollouts,
    "synthetic_solution": marin_sources.synthetic_solution,
    "institutional_book": marin_sources.institutional_book,
    "molmo_caption": marin_sources.molmo_caption,
    "svg_document": marin_sources.svg_document,
    "text_document": marin_sources.source_text_document,
    "numina_qa": marin_sources.numina_qa,
    "numina_tir": marin_sources.numina_tir,
    "role_transcript": marin_sources.role_transcript,
    "agenttrove": marin_sources.agenttrove,
    "stack_repository": marin_sources.stack_repository,
    "common_corpus": marin_sources.common_corpus,
    "parallel_text": marin_sources.parallel_text,
}
METHOD_KEYS = {
    "tagged_fields": {"fields", "roles"},
    "penfever": {"source", "teacher", "task_source", "empty_reason"},
    "superior_reasoning": {"source"},
    "gpt_oss_rollouts": {"source"},
    "synthetic_solution": {"source", "score_tags"},
    "institutional_book": {"source", "separator"},
    "molmo_caption": {"source"},
    "svg_document": {"source"},
    "text_document": {"text_field", "source"},
    "identity": {"text_field"},
    "numina_qa": {"question_field", "solution_field", "validity_fields", "source"},
    "numina_tir": {"messages_field", "roles", "source"},
    "role_transcript": {
        "messages_field",
        "parse_json",
        "tool_calls",
        "outcome",
        "outcome_field",
        "source",
        "drop_empty_after_json",
        "empty_reason",
    },
    "agenttrove": {"provenance_fields", "allowed_teacher_markers", "excluded_teacher_markers", "source"},
    "stack_repository": {"source"},
    "common_corpus": {"language", "open_types"},
    "parallel_text": {"separator"},
}


@dataclass(frozen=True)
class PreparedSourceRecord:
    original: object
    payload: object
    issue: RecordIssue | str | None


def source_cohort(records: Iterable[tuple[dict[str, Any], object, object]]) -> dict[str, Any]:
    """Bind row order, raw location and original payload across contributor stages."""
    fingerprint, count = sha256(), 0
    for locator, payload, issue in records:
        for value in (locator, payload, issue):
            fingerprint.update(json.dumps(value, ensure_ascii=True, sort_keys=True, default=str).encode("utf-8"))
            fingerprint.update(b"\x00")
        count += 1
    return {"count": count, "sha256": fingerprint.hexdigest()}


def validate_source_parameters(parameters: dict[str, Any]) -> None:
    method, options = parameters.get("method"), parameters.get("options")
    if (
        set(parameters) != {"method", "options"}
        or not isinstance(method, str)
        or method not in METHOD_KEYS
        or not isinstance(options, dict)
        or set(options) != METHOD_KEYS[method]
    ):
        msg = "Source preparation needs a registered method and its complete defined options"
        raise ContractError(msg)
    if method == "tagged_fields" and (
        not isinstance(options["fields"], list)
        or not isinstance(options["roles"], list)
        or not options["fields"]
        or len(options["fields"]) != len(options["roles"])
        or any(not isinstance(value, str) or not value for value in [*options["fields"], *options["roles"]])
    ):
        msg = "Tagged fields need equal nonempty field/role lists"
        raise ContractError(msg)
    if any(
        (not isinstance(value, str) or not value)
        and not (key == "outcome_field" and value is None and options.get("outcome") == "none")
        for key, value in options.items()
        if key.endswith("_field")
    ):
        msg = "Source field mappings must be nonempty strings"
        raise ContractError(msg)
    if method == "role_transcript" and (
        options["outcome"] not in {"none", "reward", "resolved"}
        or any(type(options[key]) is not bool for key in ("parse_json", "tool_calls", "drop_empty_after_json"))
    ):
        msg = "Invalid transcript rendering/outcome options"
        raise ContractError(msg)
    strings = ("source", "separator", "language", "empty_reason", "teacher", "task_source")
    if any(not isinstance(options[key], str) or not options[key] for key in strings if key in options):
        msg = "Source labels, separators and language names must be nonempty strings"
        raise ContractError(msg)
    for key in ("roles", "provenance_fields", "allowed_teacher_markers", "excluded_teacher_markers", "open_types"):
        if key in options and (
            not isinstance(options[key], list)
            or not options[key]
            or any(not isinstance(value, str) or not value for value in options[key])
            or len(set(options[key])) != len(options[key])
        ):
            msg = f"{key} must contain distinct nonempty strings"
            raise ContractError(msg)
    if method == "numina_qa" and (
        not isinstance(options["validity_fields"], dict)
        or any(
            not isinstance(key, str) or not key or not isinstance(value, str)
            for key, value in options["validity_fields"].items()
        )
    ):
        msg = "validity_fields maps upstream field names to their accepted string values"
        raise ContractError(msg)
    if method == "synthetic_solution":
        _validate_score_tags(options["score_tags"])


def _validate_score_tags(tags: object) -> None:
    pair_size = 2
    if (
        not isinstance(tags, list)
        or not tags
        or any(
            not isinstance(pair, list)
            or len(pair) != pair_size
            or type(pair[0]) not in {int, float}
            or not isfinite(pair[0])
            or not isinstance(pair[1], str)
            or not pair[1]
            for pair in tags
        )
        or any(a[0] <= b[0] for a, b in pairwise(tags))
    ):
        msg = "score_tags needs finite descending thresholds paired with nonempty transcript labels"
        raise ContractError(msg)


class SourcePrepareFunction:
    __name__ = "versioned_source_preparation"

    def __init__(self, parameters: dict[str, Any]):
        validate_source_parameters(parameters)
        self.parameters = deepcopy(parameters)

    def __call__(self, trace_raw_payload: object, trace_raw_issue: object) -> PreparedSourceRecord:
        if trace_raw_issue or not isinstance(trace_raw_payload, dict):
            return PreparedSourceRecord(trace_raw_payload, trace_raw_payload, trace_raw_issue or "invalid_record")
        original = deepcopy(trace_raw_payload)
        method, options = self.parameters["method"], self.parameters["options"]
        if method == "identity" and isinstance(original.get(options["text_field"]), (list, dict)):
            msg = "Structured messages/repositories need a declared source recipe before normalize"
            raise ContractError(msg)
        try:
            if method == "identity":
                result, reason = original, None
            else:
                result, reason = METHODS[method](deepcopy(original), options)
        except ContractError:
            raise
        except (AttributeError, IndexError, KeyError, OverflowError, TypeError, ValueError, UnicodeError) as exc:
            return PreparedSourceRecord(
                original, original, RecordIssue(f"source_transform_error:{type(exc).__name__}:{exc}", "error")
            )
        if result is None:
            if not reason:
                msg = "A source exclusion must provide a reason"
                raise ContractError(msg)
            return PreparedSourceRecord(original, original, RecordIssue(reason))
        if not isinstance(result, dict) or reason:
            msg = "One-to-one source transforms return one record or an explicit exclusion; fan-out needs a lineage adapter"
            raise ContractError(msg)
        return PreparedSourceRecord(original, result, None)


def build_source_stages(parameters: dict[str, Any]) -> list[ProcessingStage]:
    from nemo_curator.stages.text.modifiers.modifier import Modify

    return [
        Modify(
            modifier_fn=SourcePrepareFunction(parameters),
            input_fields=[["trace_raw_payload", "trace_raw_issue"]],
            output_fields="trace_source_prepared",
        )
    ]
