# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
import re
from pathlib import PurePosixPath
from typing import Any

from curator_pretrain.core.sublabel_contract import EVIDENCE_FIELDS, LABEL_FIELDS, SCHEMA, validate_sublabel_record
from curator_pretrain.registry.label_profiles import (
    DEFAULT_PROFILES,
    _key,
    load_sublabel_profiles,
    resolve_sublabel_profile,
)

FENCES = re.compile(r"(?m)^ {0,3}(`{3,}|~{3,})([^\r\n]*)\r?$")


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


__all__ = [
    "DEFAULT_PROFILES",
    "EVIDENCE_FIELDS",
    "LABEL_FIELDS",
    "SCHEMA",
    "load_sublabel_profiles",
    "resolve_sublabel_profile",
    "validate_sublabel_record",
]
