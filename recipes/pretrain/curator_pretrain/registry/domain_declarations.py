# SPDX-License-Identifier: Apache-2.0
"""Check repository-reviewed Domain owner decisions without mutating upstream labels."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError, canonical_data_types, file_sha256
from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS
from curator_pretrain.shared.paths import RECIPE_DIR

if TYPE_CHECKING:
    from collections.abc import Iterator

    from curator_pretrain.registry.l0_annotations import AnnotationStore

APPROVALS = RECIPE_DIR / "configs/labels/domain-owner-approvals.json"
METHOD = "domain_owner_declaration"
_EVIDENCE_TARGETS = ("data_type", "primary_domain")
SHA = re.compile("[0-9a-f]{64}")


def _require(valid: object, reason: str) -> None:
    if not valid:
        raise ContractError("needs_review: domain owner declaration: " + reason)


def _unique(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        _require(key not in result, "duplicate field " + key)
        result[key] = value
    return result


def _read_object(data: bytes) -> dict:
    value = json.loads(data, object_pairs_hook=_unique)
    _require(isinstance(value, dict), "expected a JSON object")
    return value


def _reference(store: AnnotationStore, ref: dict) -> Path:
    _require(isinstance(ref, dict) and set(ref) == {"path", "sha256"}, "invalid evidence reference")
    name = ref["path"]
    _require(
        isinstance(name, str) and name and not Path(name).is_absolute() and ".." not in Path(name).parts,
        "expected a relative annotation path",
    )
    _require(isinstance(ref["sha256"], str) and SHA.fullmatch(ref["sha256"]), "invalid SHA-256")
    return store.local(name)


def _keys(decision: dict, certificate: dict) -> Iterator[str | None]:
    scope = decision["scope"]
    inherited = certificate.get("schema_version") == "file-inheritance-v1"
    if scope == "file":
        _require(not inherited or certificate["scope"] == "file", "file scope mismatch")
        yield None
    elif scope == "mapped":
        value = decision["value"]
        _require(
            inherited
            and certificate["scope"] == "mapped"
            and decision["selector"] == certificate.get("selector")
            and isinstance(value, str)
            and value in certificate.get("value_map", {}),
            "selector or upstream value mismatch",
        )
        yield value
    else:
        ids = decision["record_ids"]
        _require(not inherited and isinstance(ids, list) and ids, "expected an explicit record subset")
        for rid in ids:
            _require(isinstance(rid, str) and SHA.fullmatch(rid), "invalid trace_record_id")
            yield rid


def load_declarations(store: AnnotationStore, certificate: dict, now: float) -> dict:
    """Only an independent review of the exact decision bytes can delegate a route."""
    if "domain_owner_declarations" not in certificate:
        return {}
    refs = certificate["domain_owner_declarations"]
    _require(isinstance(refs, list) and refs, "empty declaration list")
    grants = _read_object(APPROVALS.read_bytes())
    _require(
        grants.get("schema_version") == "domain-owner-approvals-v1"
        and isinstance(grants.get("domains"), dict)
        and set(grants["domains"]) == DOMAIN_KEYS,
        "invalid repository approvals",
    )
    result = {}
    for ref in refs:
        data = _reference(store, ref).read_bytes()
        checksum = hashlib.sha256(data).hexdigest()
        _require(checksum == ref["sha256"], "decision checksum mismatch")
        decision = _read_object(data)
        scope = decision.get("scope")
        extra = {"file": set(), "mapped": {"selector", "value"}, "records": {"record_ids"}}
        _require(isinstance(scope, str) and scope in extra, "unsupported scope")
        _require(
            set(decision)
            == {
                "schema_version",
                "owner_id",
                "domain",
                "scope",
                "statement",
                "approved_at",
                "raw_identity",
                "evidence",
                "diagnostic_only",
            }
            | extra[scope]
            and decision["schema_version"] == "domain-owner-declaration-v1",
            "invalid decision fields",
        )
        domain, owner = decision["domain"], decision["owner_id"]
        _require(
            isinstance(domain, str)
            and domain in DOMAIN_KEYS
            and isinstance(owner, str)
            and owner
            and owner == owner.strip(),
            "invalid domain or owner",
        )
        directory = grants["domains"][domain]
        pins = directory.get(owner) if isinstance(directory, dict) else None
        _require(isinstance(pins, list) and checksum in pins, "unapproved owner, domain or decision digest")
        _require(decision["raw_identity"] == certificate["raw_identity"], "different original file")
        _require(isinstance(decision["statement"], str) and decision["statement"].strip(), "empty statement")
        try:
            approved = datetime.fromisoformat(decision["approved_at"])
        except (TypeError, ValueError) as exc:
            msg = "needs_review: invalid domain owner approval time"
            raise ContractError(msg) from exc
        _require(
            approved.tzinfo is not None and approved.timestamp() <= now < certificate["expires_at"],
            "expected approval with timezone before certificate expiry",
        )
        _require(
            isinstance(decision["diagnostic_only"], bool)
            and (not decision["diagnostic_only"] or certificate.get("diagnostic_only") is True),
            "diagnostic approval cannot authorize release",
        )
        basis = decision["evidence"]
        _require(file_sha256(_reference(store, basis)) == basis["sha256"], "supporting evidence changed")
        evidence = {
            "domain": domain,
            "method": METHOD,
            "scope": scope,
            "locator": ref["path"],
            "sha256": checksum,
        }
        for key in _keys(decision, certificate):
            _require(
                key not in result and None not in result and (key is not None or not result),
                "overlapping declarations",
            )
            result[key] = evidence
    return result


def check_label(declarations: dict, label: dict, key: str | None = None) -> bool:
    """Bind an effective label to its exact file, selector value or immutable record ID."""
    expected = declarations.get(None, declarations.get(key))
    evidence = label.get("main_evidence") or []
    if not expected and not evidence:
        return False
    if isinstance(evidence, str):
        evidence = json.loads(evidence)
    _require(isinstance(evidence, list), "expected a list of main_evidence entries")
    entries = [item for item in evidence if isinstance(item, dict)]
    claims = [item for item in entries if item.get("method") == METHOD]
    if expected is None:
        _require(not claims, "owner evidence outside approved scope")
        return False
    domain = expected["domain"]
    targets = {f"{field}:{domain}" for field in _EVIDENCE_TARGETS}
    common = {key: value for key, value in expected.items() if key != "domain"}
    _require(
        len(claims) == len(targets) and all({**common, "target": target} in claims for target in targets),
        "missing, repeated or mismatched owner evidence",
    )
    types = set(canonical_data_types(label.get("data_types")))
    _require(
        label.get("primary_domain") == [domain]
        and label.get("domain_status") == "declared"
        and domain in types
        and not ((types & {"reasoning", "long_context"}) - {domain}),
        "owner evidence conflicts with route, status or data types",
    )
    for item in entries:
        if item.get("method") == "upstream_declaration" and str(item.get("target")).startswith(
            ("data_type:", "primary_domain:")
        ):
            _require(item["target"] in targets, "conflicting upstream declaration")
    return True
