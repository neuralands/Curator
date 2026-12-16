# SPDX-License-Identifier: Apache-2.0
"""Read-only contract for approved whole-file labels and closed upstream value maps."""
from __future__ import annotations

import json

from curator_pretrain.core.contracts import ContractError, canonical_label

WAITING = ("quality_score", "quality_bucket", "domain_id", "cluster_id", "embedding", "reasoning_quality_score")


def bind_file(store, certificate, pin):
    import pyarrow.parquet as pq

    from curator_pretrain.registry.l0_annotations import routes, verify_sha

    identity = certificate["raw_identity"]
    if (
        store.settings.get("allow_file_inheritance") is not True
        or certificate.get("status") != "ready_for_l1"
        or "manifest_path" in certificate
        or certificate.get("scope") not in {"file", "mapped", "no_body"}
        or store.settings.get("extraction_code_sha256", certificate.get("extraction_code_sha256"))
        != certificate.get("extraction_code_sha256")
    ):
        raise ContractError(f"needs_review: file inheritance is not authorized for {identity}")
    path = store.local(certificate["labels_path"])
    verify_sha(path, certificate["labels_sha256"])
    with pq.ParquetFile(path) as file:
        if file.metadata.num_rows != 1:
            raise ContractError(f"Expected one file label in {path}")
        label = file.read().to_pylist()[0]
        for key in json.loads((file.schema_arrow.metadata or {}).get(b"curator.label_json_columns", b"[]")):
            if label.get(key) is not None:
                label[key] = json.loads(label[key])
    if (
        label.get("classification_scope") != "file" or label.get("level") != "L0"
        or any(label.get(k) != v for k, v in identity.items())
        or any(label.get(k) != certificate[k] for k in ("label_revision", "policy_sha256"))
        or any(label.get(k, "waited") != "waited" for k in WAITING)
    ):
        raise ContractError(f"needs_review: unbound file label {path}")
    field = certificate.get("selector")
    mapping = certificate.get("value_map")
    mixed = certificate["scope"] == "mapped"
    if mixed:
        if not isinstance(field, str) or not field or not isinstance(mapping, dict) or not mapping:
            raise ContractError(f"Missing approved source selector at {path}")
    elif field is not None or mapping is not None:
        raise ContractError(f"Unexpected per-record mapping at {path}")
    found = set()
    for selector, delta in (mapping or {"": {}}).items():
        if not isinstance(delta, dict) or delta.keys() - {
            "primary_domain", "domain_status", "language", "data_types", "sublabels", "sublabel_evidence",
        }:
            raise ContractError(f"Invalid label override at {path}")
        if mixed and "primary_domain" not in delta:
            raise ContractError(f"Missing explicit mapped domain at {path}")
        effective = label | delta
        domain = effective.get("primary_domain")
        if certificate["scope"] == "no_body":
            if domain != [] or effective.get("domain_status") != "not_applicable":
                raise ContractError(f"Inconsistent metadata-only declaration at {path}")
            continue
        primary = routes(domain)[0]
        if primary in ("reasoning", "long_context") and certificate.get("reviewed", {}).get(selector) != primary:
            raise ContractError(f"Missing reviewed declaration for {selector!r} at {path}")
        if (
            effective.get("domain_status") in (None, "needs_review", "unknown", "not_applicable")
            or any(not isinstance(effective.get(k), list) or not effective[k]
                   for k in ("sublabels", "sublabel_evidence", "data_types"))
            or any(not set(required).issubset(effective["sublabels"])
                   for domain_name, required in certificate.get("required_sublabels", {}).items()
                   if canonical_label(domain_name) == primary)
        ):
            raise ContractError(f"needs_review: incomplete inherited labels {path}/{selector!r}")
        found.add(primary)
    return {"certificate": certificate, "certificate_sha256": pin, "inheritance": label, "domains": sorted(found)}


def inherit(accepted, original, locator):
    cert = accepted["certificate"]
    label = dict(accepted["inheritance"])
    if cert["scope"] == "mapped":
        value = original.get(cert["selector"]) if isinstance(original, dict) else None
        if not isinstance(value, str) or value not in cert["value_map"]:
            raise ContractError(f"needs_review: unmapped original at {cert['raw_identity']}/{locator}")
        label.update(cert["value_map"][value])
        label["selector_value"] = value
    label.update(dict.fromkeys(WAITING, "waited"))
    label["file_labels_sha256"] = cert["labels_sha256"]
    return label
