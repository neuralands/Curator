# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
from typing import Any

from curator_pretrain.core.contracts import ContractError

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
