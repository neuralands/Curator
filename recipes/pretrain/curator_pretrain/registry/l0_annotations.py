# SPDX-License-Identifier: Apache-2.0
"""Consume sealed L0 annotation certificates at real L1 read/publish boundaries."""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
import zlib
from bisect import bisect_right
from collections import OrderedDict
from pathlib import Path
from threading import RLock, local

from curator_pretrain.core.contracts import ContractError, digest

NeedsSourceReviewError = ContractError
IDENTITY = (
    "trace_source_id",
    "trace_source_revision",
    "relative_name",
    "trace_source_snapshot_id",
    "raw_sha256",
    "raw_bytes",
)

_THREAD = local()


def cached_store(settings: dict) -> AnnotationStore:
    key = (
        settings.get("annotation_root"),
        settings["policy_sha256"],
        settings["label_revision"],
        settings.get("extraction_code_sha256"),
        settings["declaration_profile_sha256"],
        tuple(item["certificate_sha256"] for item in settings["l0_annotation_certificates"]),
    )
    if not hasattr(_THREAD, "stores"):
        _THREAD.stores = OrderedDict()
    stores = _THREAD.stores
    if key not in stores:
        stores[key] = AnnotationStore(settings)
        if len(stores) > 8:
            _, old = stores.popitem(last=False)
            old.close()
    else:
        stores.move_to_end(key)
    return stores[key]


def canonical_locator(locator: dict) -> dict:
    names = {"row_group", "row_index", "stream_offset", "member", "member_index", "warc_id"}
    result = {key: locator[key] for key in names if key in locator}
    if not result or "row_index" not in result:
        msg = "A real logical-record locator is required"
        raise ValueError(msg)
    if "stream_offset" in result:
        result["offset_space"] = locator.get("offset_space", "decoded_leaf")
    return result


def record_identity(identity: dict, locator: dict) -> str:
    return digest({"raw_identity": {key: identity[key] for key in IDENTITY}, "locator": canonical_locator(locator)})


def file_identity(source: dict, provenance: dict, item: dict) -> dict:
    return dict(
        zip(
            IDENTITY,
            [
                source["source_id"],
                provenance.get("revision", source.get("revision")),
                item.get("relative_name") or item["name"],
                provenance["source_snapshot_id"],
                item["sha256"],
                item["bytes"],
            ],
            strict=False,
        )
    )


def sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_sha(path: Path, expected: str) -> None:
    if sha(path) != expected:
        raise ValueError("Sealed L0 annotation metadata changed: " + str(path))


class AnnotationStore:
    def __init__(self, settings: dict):
        value = settings.get("annotation_root")
        if not isinstance(value, str) or not value:
            msg = "New L1 inputs require a sealed L0 annotation store and ready_for_l1 certificate"
            raise NeedsSourceReviewError(msg)
        self.root = Path(value).resolve(strict=True)
        self.settings = settings
        self.certificates = {
            digest(item["raw_identity"]): (item["path"], item["certificate_sha256"])
            for item in settings["l0_annotation_certificates"]
        }
        self.cache = {}
        self.raw_cache = {}
        self.parquet_cache = {}
        self.parquet_lock = RLock()
        self.offset_cache = {}
        self.last_offset = None

    def close(self):
        for value in self.cache.values():
            if "connection" in value:
                value.pop("connection").close()
        with self.parquet_lock:
            if self.parquet_cache:
                self.parquet_cache["reader"].close()
                self.parquet_cache.clear()

    def _parquet_label(self, accepted, position):
        import pyarrow.parquet as pq

        if type(position) is not int or position < 1:
            msg = "Annotation index contains an invalid Parquet row offset"
            raise ValueError(msg)
        path = self.local(accepted["manifest"]["exports"]["labels"]["path"])
        with self.parquet_lock:
            if self.parquet_cache.get("path") != path:
                if self.parquet_cache:
                    self.parquet_cache["reader"].close()
                reader = pq.ParquetFile(path)
                starts, total = [], 0
                for group in range(reader.num_row_groups):
                    starts.append(total)
                    total += reader.metadata.row_group(group).num_rows
                self.parquet_cache = {
                    "path": path,
                    "reader": reader,
                    "starts": starts,
                    "total": total,
                    "encoded": json.loads(
                        (reader.schema_arrow.metadata or {}).get(b"curator.label_json_columns", b"[]")
                    ),
                }
            cached = self.parquet_cache
            if position >= cached["total"]:
                msg = "Annotation index points outside its sealed Parquet labels"
                raise ValueError(msg)
            group = bisect_right(cached["starts"], position) - 1
            if cached.get("group") != group:
                cached.update(group=group, table=cached["reader"].read_row_group(group, use_threads=False))
            row = cached["table"].slice(position - cached["starts"][group], 1).to_pylist()[0]
            for name in cached["encoded"]:
                if row.get(name) is not None:
                    row[name] = json.loads(row[name])
            return row

    def local(self, name: str) -> Path:
        value = (self.root / name).resolve(strict=True)
        if not value.is_relative_to(self.root):
            msg = "Annotation reference escaped its configured store"
            raise ValueError(msg)
        return value

    def require_file(self, identity: dict, *, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        key = digest({name: identity[name] for name in IDENTITY})
        ref = self.certificates.get(key)
        if ref is None:
            msg = "L0 required sublabels are not accepted for this original file"
            raise NeedsSourceReviewError(msg)
        frozen = self.settings.get("l0_annotation_certificates")
        if frozen is not None and ref[1] not in {item["certificate_sha256"] for item in frozen}:
            msg = "L0 annotation changed after the L1 input certificates were frozen"
            raise NeedsSourceReviewError(msg)
        if ref[1] in self.cache:
            value = self.cache[ref[1]]
            if value["certificate"]["expires_at"] <= now:
                msg = "L0 annotation certificate expired"
                raise NeedsSourceReviewError(msg)
            return value
        certificate_path = self.local(ref[0])
        verify_sha(certificate_path, ref[1])
        certificate = json.loads(certificate_path.read_text())
        if certificate.get("raw_identity") != {name: identity[name] for name in IDENTITY}:
            msg = "L0 annotation certificate is bound to a different original file"
            raise ValueError(msg)
        if certificate.get("policy_sha256") != self.settings["policy_sha256"]:
            msg = "L0 annotation certificate belongs to a different policy"
            raise NeedsSourceReviewError(msg)
        if certificate.get("label_revision") != self.settings["label_revision"]:
            msg = "L0 annotation certificate belongs to a different label revision"
            raise NeedsSourceReviewError(msg)
        if certificate.get("declaration_profile_sha256") != self.settings["declaration_profile_sha256"]:
            msg = "L0 annotation source/subset mapping changed"
            raise NeedsSourceReviewError(msg)
        if (
            not isinstance(certificate.get("expires_at"), (int, float))
            or not math.isfinite(certificate["expires_at"])
            or certificate["expires_at"] <= now
        ):
            msg = "L0 annotation certificate expired"
            raise NeedsSourceReviewError(msg)
        manifest_path = self.local(certificate["manifest_path"])
        verify_sha(manifest_path, certificate["manifest_sha256"])
        manifest = json.loads(manifest_path.read_text())
        code_sha = certificate.get("extraction_code_sha256")
        if (
            manifest.get("extraction_code_sha256") != code_sha
            or (
                code_sha is not None
                and (
                    not isinstance(code_sha, str)
                    or len(code_sha) != 64
                    or any(v not in "0123456789abcdef" for v in code_sha)
                )
            )
            or (
                self.settings.get("extraction_code_sha256") is not None
                and code_sha != self.settings["extraction_code_sha256"]
            )
        ):
            msg = "L0 annotation extraction program identity differs"
            raise NeedsSourceReviewError(msg)
        if (
            manifest.get("raw_identity") != certificate["raw_identity"]
            or manifest.get("policy_sha256") != certificate["policy_sha256"]
        ):
            msg = "L0 annotation manifest identity differs from its certificate"
            raise ValueError(msg)
        required = (
            "raw_download_complete",
            "l0_file_labels_complete",
            "l0_annotation_attempt_complete",
            "source_provided_fields_complete",
            "l0_required_sublabels_complete",
            "ready_for_l1",
        )
        if not all(certificate.get(name) is True and manifest.get(name) is True for name in required):
            msg = "L0 annotation has unresolved fields, parsing gaps or an incomplete acceptance"
            raise NeedsSourceReviewError(msg)
        report_path = self.local(manifest["validation_report"])
        verify_sha(report_path, manifest["validation_report_sha256"])
        report = json.loads(report_path.read_text())
        coverage = report.get("coverage", {})
        if (
            not report.get("accepted")
            or report.get("gate") != "annotation"
            or report.get("policy_sha256") != certificate["policy_sha256"]
            or report.get("error_count") != 0
            or any(
                coverage.get(name) != 0
                for name in [
                    "missing_file_labels",
                    "extra_file_labels",
                    "missing_record_labels",
                    "extra_record_labels",
                ]
            )
        ):
            msg = "L0 annotation lacks an executed complete annotation gate"
            raise NeedsSourceReviewError(msg)
        for name, ref_value in manifest["exports"].items():
            path = self.local(ref_value["path"])
            verify_sha(path, ref_value["sha256"])
            if (
                name in ["labels", "receipts", "records"]
                and report["input_sha256"].get(str(path)) != ref_value["sha256"]
            ):
                msg = "Annotation gate did not execute on these sealed exports"
                raise ValueError(msg)
        expected = manifest["record_count"]
        if manifest.get("traversal_seal") is not None:
            proof = manifest["traversal_seal"]
            proof_path = self.local(proof["path"])
            verify_sha(proof_path, proof["sha256"])
            traversal = json.loads(proof_path.read_text())
            if (
                traversal.get("raw_identity") != certificate["raw_identity"]
                or traversal.get("normal_exhaustion") is not True
                or traversal.get("original_unchanged_stat") is not True
                or traversal.get("physical_records") != expected
                or manifest.get("physical_expected_records") != expected
                or traversal.get("parse_issues") != 0
                or traversal.get("encoded_bytes_read") != identity["raw_bytes"]
                or traversal.get("max_encoded_offset") != identity["raw_bytes"]
            ):
                msg = "L0 annotation lacks a complete source-traversal seal"
                raise NeedsSourceReviewError(msg)
        if coverage.get("record_labels") != expected or coverage.get("expected_records") != expected:
            msg = "L0 record denominator differs from its sealed annotation"
            raise NeedsSourceReviewError(msg)
        if report.get("refinement", {}).get("required_unknown_sublabels") or report.get("refinement", {}).get(
            "required_unmapped_sublabels"
        ):
            msg = "L0 required sublabel axes remain unresolved"
            raise NeedsSourceReviewError(msg)
        field_ref = manifest["source_field_audit"]
        field_path = self.local(field_ref["path"])
        verify_sha(field_path, field_ref["sha256"])
        field_report = json.loads(field_path.read_text())
        for name in ["labels", "observations"]:
            reference = manifest["exports"][name]
            if field_report.get("input_sha256", {}).get(str(self.local(reference["path"]))) != reference["sha256"]:
                msg = "Source-field preservation audit belongs to different exports"
                raise NeedsSourceReviewError(msg)
        if (
            field_report.get("rows_checked") != expected
            or type(field_report.get("expected_values")) is not int
            or field_report["expected_values"] < 0
            or type(field_report.get("preserved_values")) is not int
            or field_report.get("expected_values") != field_report.get("preserved_values")
            or field_report.get("missing_values") != 0
            or field_report.get("mismatched_values") != 0
            or field_report.get("profile_sha256") != certificate["extraction_profile_sha256"]
        ):
            msg = "Source-provided fields have not passed complete independent preservation checks"
            raise NeedsSourceReviewError(msg)
        review = manifest.get("optional_language_review")
        if review is not None:
            reference = manifest["exports"].get("language_review")
            if (
                not reference
                or review.get("path") != reference["path"]
                or review.get("sha256") != reference["sha256"]
                or field_report["input_sha256"].get(str(self.local(reference["path"]))) != reference["sha256"]
                or review.get("unmapped_values") != field_report.get("unmapped_language_values")
                or review.get("records") != field_report.get("unmapped_language_records")
                or review.get("allowed_optional_values") != field_report.get("unmapped_optional_language_values")
                or review.get("unmapped_values") != review.get("allowed_optional_values")
                or review.get("language_mapping_complete") != (review.get("unmapped_values") == 0)
                or review.get("status") != ("needs_review" if review.get("unmapped_values") else "none")
            ):
                msg = "Optional language review lacks its exact preserved-value ledger"
                raise NeedsSourceReviewError(msg)
        value = {
            "certificate": certificate,
            "certificate_sha256": ref[1],
            "manifest": manifest,
            "manifest_sha256": certificate["manifest_sha256"],
            "index": self.local(manifest["record_index"]["path"]),
        }
        verify_sha(value["index"], manifest["record_index"]["sha256"])
        self.cache[ref[1]] = value
        return value

    def _offset_label(self, accepted, record_id):
        # For sequential reads, verify up to 256 Parquet IDs against the actual sealed
        # index in one query. An unrelated physical order still follows the index.
        key = accepted["certificate_sha256"]
        db = accepted["connection"]
        with self.parquet_lock:
            position = self.offset_cache.get((key, record_id))
            if position is None:
                found = db.execute("SELECT row_number FROM records WHERE record_id=?", (record_id,)).fetchone()
                if found is None:
                    raise NeedsSourceReviewError("L0 annotation does not cover the original record locator")
                position = found[0]
            label = self._parquet_label(accepted, position)
            if self.last_offset == (key, position - 1) and (key, record_id) not in self.offset_cache:
                cached = self.parquet_cache
                relative = position - cached["starts"][cached["group"]] + 1
                following = cached["table"]["trace_record_id"].slice(relative, 256).to_pylist()
                self.offset_cache = {}
                if following:
                    placeholders = ",".join("?" for _ in following)
                    offsets = db.execute(
                        f"SELECT record_id,row_number FROM records WHERE record_id IN ({placeholders})", following
                    )
                    self.offset_cache = {(key, rid): offset for rid, offset in offsets}
            self.last_offset = key, position
            return label

    def record(self, identity: dict, locator: dict) -> tuple[dict, dict]:
        accepted = self.require_file(identity)
        record_id = record_identity(identity, locator)
        if "connection" not in accepted:
            accepted["connection"] = sqlite3.connect(
                "file:" + str(accepted["index"]) + "?mode=ro&immutable=1",
                uri=True,
                timeout=30,
                check_same_thread=False,
            )
        index_format = accepted["manifest"]["record_index"].get("format", "compressed-json-v1")
        if index_format not in {"compressed-json-v1", "parquet-row-offset-v1"}:
            msg = "Unsupported sealed annotation index format"
            raise ValueError(msg)
        if index_format == "parquet-row-offset-v1":
            label = self._offset_label(accepted, record_id)
        else:
            found = (
                accepted["connection"].execute("SELECT body FROM records WHERE record_id=?", (record_id,)).fetchone()
            )
            if found is None:
                raise NeedsSourceReviewError("L0 annotation does not cover the original record locator")
            label = json.loads(zlib.decompress(found[0]) if isinstance(found[0], bytes) else found[0])
        index_metadata = accepted["manifest"]["record_index"]
        override = index_metadata.get("label_revision_override")
        if override is not None:
            if override != accepted["certificate"]["label_revision"] or label.get(
                "label_revision"
            ) not in index_metadata.get("stored_label_revisions", []):
                msg = "Reused annotation index lost its sealed revision binding"
                raise ValueError(msg)
            label["label_revision"] = override
        elif label.get("label_revision") != accepted["certificate"]["label_revision"]:
            msg = "Annotation index label revision differs from its certificate"
            raise ValueError(msg)
        if (
            label["trace_record_id"] != record_id
            or label["level"] != "L0"
            or label["classification_scope"] != "record"
            or any(label[name] != identity[name] for name in IDENTITY)
            or label["policy_sha256"] != self.settings["policy_sha256"]
        ):
            msg = "L0 record annotation lost its original identity or policy binding"
            raise ValueError(msg)
        return label, accepted


def bind(source: dict, folder: Path) -> None:
    """Pin each input certificate and its immutable source identity at configuration load."""
    settings = dict(source["l0_labels"])
    if not isinstance(settings.get("certificates"), list) or not settings["certificates"]:
        msg = "v2 record routing needs ready_for_l1 certificates"
        raise ContractError(msg)
    for name in ("policy_sha256", "declaration_profile_sha256"):
        if not isinstance(settings.get(name), str) or len(settings[name]) != 64:
            raise ContractError("A label contract pin is missing: " + name)
    root = (folder / settings["annotation_root"]).resolve(strict=True)
    settings["annotation_root"] = str(root)
    refs = []
    for entry in settings.pop("certificates"):
        path = (root / entry["path"]).resolve(strict=True)
        if not path.is_relative_to(root):
            msg = "A certificate escapes the annotation root"
            raise ContractError(msg)
        verify_sha(path, entry["sha256"])
        cert = json.loads(path.read_bytes())
        identity = cert["raw_identity"]
        if (
            identity["trace_source_id"] != source["source_id"]
            or identity["trace_source_revision"] != source["revision"]
        ):
            msg = "L0 certificate source/revision mismatch"
            raise ContractError(msg)
        refs.append({"path": entry["path"], "raw_identity": identity, "certificate_sha256": entry["sha256"]})
    if len({digest(v["raw_identity"]) for v in refs}) != len(refs):
        msg = "Duplicate L0 file annotation identities"
        raise ContractError(msg)
    settings["l0_annotation_certificates"] = refs
    import pyarrow.parquet as pq

    seen = set()
    files_without_body = []
    store = AnnotationStore(settings)
    try:
        for item in refs:
            record = store.require_file(item["raw_identity"])
            labels = store.local(record["manifest"]["exports"]["labels"]["path"])
            with pq.ParquetFile(labels) as table:
                encoded = json.loads((table.schema_arrow.metadata or {}).get(b"curator.label_json_columns", b"[]"))
                scopes = []
                record_rows = 0
                for batch in table.iter_batches(
                    columns=["classification_scope", "primary_domain", "domain_status"], batch_size=8192
                ):
                    for row in batch.to_pylist():
                        value = row["primary_domain"]
                        if "primary_domain" in encoded and isinstance(value, str):
                            value = json.loads(value)
                        if row["classification_scope"] == "file":
                            scopes.append((value, row["domain_status"]))
                        elif row["classification_scope"] == "record":
                            record_rows += 1
                            if value:
                                seen.update(routes(value))
                if record_rows != record["manifest"]["record_count"]:
                    msg = "L0 record label count differs from the verified file inventory"
                    raise ContractError(msg)
                if record_rows == 0 and scopes == [([], "not_applicable")]:
                    files_without_body.append(item)
    finally:
        store.close()
    if not seen:
        msg = "needs_review: no accepted body routes in the selected L0 annotations"
        raise ContractError(msg)
    if source.get("processing_domain") and seen != {source["processing_domain"]}:
        raise ContractError("processing_domain conflicts with accepted L0 routes for " + source["source_id"])
    settings["files_without_body"] = files_without_body
    source["annotation_routes"] = sorted(seen)
    source["resolved_l0_labels"] = settings


def is_non_document(source: dict, name: str, sha256: str) -> bool:
    files = source.get("resolved_l0_labels", {}).get("files_without_body", ())
    return any(v["raw_identity"]["relative_name"] == name and v["raw_identity"]["raw_sha256"] == sha256 for v in files)


def routes(value):
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(d, str) for d in value)
        or set(value) - DOMAIN_KEYS
        or len(set(value)) != len(value)
        or (len(value) > 1 and set(value) != {"reasoning", "long_context"})
    ):
        msg = "needs_review: invalid primary_domain in the accepted body record"
        raise ContractError(msg)
    return value


def annotation(source, provenance, locator):
    settings = source["resolved_l0_labels"]
    item = provenance["files"][locator["file_order"]]
    label, accepted = cached_store(settings).record(file_identity(source, provenance, item), locator)
    return {
        "data_types": label["data_types"],
        "language": label.get("language"),
        "primary_domain": label.get("primary_domain"),
        "trace_l0_record_id": label["trace_record_id"],
        "trace_l0_certificate_sha256": accepted["certificate_sha256"],
        "trace_l0_label_revision": label["label_revision"],
        "trace_l0_domain_status": label.get("domain_status"),
        "trace_l0_labels_json": json.dumps(label, ensure_ascii=False, sort_keys=True),
    }
