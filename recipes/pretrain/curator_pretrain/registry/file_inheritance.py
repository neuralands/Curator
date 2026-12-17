# SPDX-License-Identifier: Apache-2.0
"""Read-only contract for approved whole-file labels and closed upstream value maps."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError, canonical_label
from curator_pretrain.registry.domain_declarations import check_label

if TYPE_CHECKING:
    from pathlib import Path

    from curator_pretrain.registry.l0_annotations import AnnotationStore

WAITING = ("quality_score", "quality_bucket", "domain_id", "cluster_id", "embedding", "reasoning_quality_score")


def bind_file(store: AnnotationStore, certificate: dict, pin: str, declarations: dict) -> dict:
    import pyarrow.parquet as pq

    from curator_pretrain.registry.l0_annotations import verify_sha

    identity = certificate["raw_identity"]
    if (
        store.settings.get("allow_file_inheritance") is not True
        or certificate.get("status") != "ready_for_l1"
        or "manifest_path" in certificate
        or certificate.get("scope") not in {"file", "mapped", "no_body"}
        or store.settings.get("extraction_code_sha256", certificate.get("extraction_code_sha256"))
        != certificate.get("extraction_code_sha256")
    ):
        msg = f"needs_review: file inheritance is not authorized for {identity}"
        raise ContractError(msg)
    path = store.local(certificate["labels_path"])
    verify_sha(path, certificate["labels_sha256"])
    with pq.ParquetFile(path) as file:
        if file.metadata.num_rows != 1:
            msg = f"Expected one file label in {path}"
            raise ContractError(msg)
        label = file.read().to_pylist()[0]
        for key in json.loads((file.schema_arrow.metadata or {}).get(b"curator.label_json_columns", b"[]")):
            if label.get(key) is not None:
                label[key] = json.loads(label[key])
    if (
        label.get("classification_scope") != "file"
        or label.get("level") != "L0"
        or any(label.get(k) != v for k, v in identity.items())
        or any(label.get(k) != certificate[k] for k in ("label_revision", "policy_sha256"))
        or any(label.get(k, "waited") != "waited" for k in WAITING)
    ):
        msg = f"needs_review: unbound file label {path}"
        raise ContractError(msg)
    field = certificate.get("selector")
    mapping = certificate.get("value_map")
    mixed = certificate["scope"] == "mapped"
    if mixed:
        if not isinstance(field, str) or not field or not isinstance(mapping, dict) or not mapping:
            msg = f"Missing approved source selector at {path}"
            raise ContractError(msg)
    elif field is not None or mapping is not None:
        msg = f"Unexpected per-record mapping at {path}"
        raise ContractError(msg)
    if mixed:
        # Owner decisions for a mapped file live on individual values, never on the shared row.
        check_label({}, label)
    found = _validate_domains(certificate, label, declarations, path)
    return {"certificate": certificate, "certificate_sha256": pin, "inheritance": label, "domains": sorted(found)}


def _validate_domains(certificate: dict, label: dict, declarations: dict, path: Path) -> set[str]:
    from curator_pretrain.registry.l0_annotations import routes

    mixed = certificate["scope"] == "mapped"
    mapping = certificate.get("value_map")
    found = set()
    for selector, delta in (mapping or {"": {}}).items():
        if not isinstance(delta, dict) or delta.keys() - {
            "main_evidence",
            "primary_domain",
            "domain_status",
            "language",
            "data_types",
            "sublabels",
            "sublabel_evidence",
        }:
            msg = f"Invalid label override at {path}"
            raise ContractError(msg)
        if mixed and "primary_domain" not in delta:
            msg = f"Missing explicit mapped domain at {path}"
            raise ContractError(msg)
        effective = _effective(label, delta)
        domain = effective.get("primary_domain")
        authorized = check_label(declarations, effective, selector if mixed else None)
        if certificate["scope"] == "no_body":
            if domain != [] or effective.get("domain_status") != "not_applicable":
                msg = f"Inconsistent metadata-only declaration at {path}"
                raise ContractError(msg)
            continue
        primary = routes(domain)[0]
        reviewed = certificate.get("reviewed", {}).get(selector)
        if authorized and reviewed is not None and reviewed != primary:
            msg = f"needs_review: conflicting approval for {selector!r} at {path}"
            raise ContractError(msg)
        if primary in ("reasoning", "long_context") and not authorized and reviewed != primary:
            msg = f"Missing reviewed declaration for {selector!r} at {path}"
            raise ContractError(msg)
        if (
            effective.get("domain_status") in (None, "needs_review", "unknown", "not_applicable")
            or any(
                not isinstance(effective.get(k), list) or not effective[k]
                for k in ("sublabels", "sublabel_evidence", "data_types")
            )
            or any(
                not set(required).issubset(effective["sublabels"])
                for domain_name, required in certificate.get("required_sublabels", {}).items()
                if canonical_label(domain_name) == primary
            )
        ):
            msg = f"needs_review: incomplete inherited labels {path}/{selector!r}"
            raise ContractError(msg)
        found.add(primary)
    return found


def _effective(label: dict, delta: dict) -> dict:
    # A value-specific review must not erase pre-existing file evidence.
    effective = label | delta
    if "main_evidence" in delta:
        base = label.get("main_evidence") or []
        additional = delta["main_evidence"]
        if not isinstance(base, list) or not isinstance(additional, list):
            msg = "needs_review: mapped evidence must be an array"
            raise ContractError(msg)
        effective["main_evidence"] = [*base, *additional]
    return effective


def inherit(accepted: dict, original: object, locator: dict) -> dict:
    cert = accepted["certificate"]
    label = dict(accepted["inheritance"])
    if cert["scope"] == "mapped":
        value = original.get(cert["selector"]) if isinstance(original, dict) else None
        if not isinstance(value, str) or value not in cert["value_map"]:
            msg = f"needs_review: unmapped original at {cert['raw_identity']}/{locator}"
            raise ContractError(msg)
        label = _effective(label, cert["value_map"][value])
        label["selector_value"] = value
    label.update(dict.fromkeys(WAITING, "waited"))
    label["file_labels_sha256"] = cert["labels_sha256"]
    return label
