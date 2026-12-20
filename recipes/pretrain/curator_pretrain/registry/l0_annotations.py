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
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError, canonical_data_types, canonical_label, digest
from curator_pretrain.registry.domain_declarations import check_label, load_declarations

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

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
_STORE_LIMIT = 8
_SHA_LENGTH = 64


def cached_store(settings: dict) -> AnnotationStore:
    key = (
        settings.get("annotation_root"),
        settings.get("allow_file_inheritance", False),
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
        if len(stores) > _STORE_LIMIT:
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
        self.prefetched = {}

    def close(self) -> None:
        for value in self.cache.values():
            if "connection" in value:
                value.pop("connection").close()
        with self.parquet_lock:
            if self.parquet_cache:
                self.parquet_cache["reader"].close()
                self.parquet_cache.clear()

    def _parquet_label(self, accepted: dict, position: int) -> dict:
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
        declarations = load_declarations(self, certificate, now)
        if certificate.get("schema_version") == "file-inheritance-v1":
            from curator_pretrain.registry.file_inheritance import bind_file

            value = bind_file(self, certificate, ref[1], declarations)
            self.cache[ref[1]] = value
            return value
        manifest = self._accepted_manifest(certificate)
        self._verify_coverage(certificate, manifest)
        self._verify_fields(certificate, manifest)
        value = {
            "certificate": certificate,
            "certificate_sha256": ref[1],
            "manifest": manifest,
            "declarations": declarations,
            "manifest_sha256": certificate["manifest_sha256"],
            "index": self.local(manifest["record_index"]["path"]),
        }
        verify_sha(value["index"], manifest["record_index"]["sha256"])
        self.cache[ref[1]] = value
        return value

    def _accepted_manifest(self, certificate: dict) -> dict:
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
                    or len(code_sha) != _SHA_LENGTH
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
        return manifest

    def _verify_coverage(self, certificate: dict, manifest: dict) -> None:
        identity = certificate["raw_identity"]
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

    def _verify_fields(self, certificate: dict, manifest: dict) -> None:
        expected = manifest["record_count"]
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

    @staticmethod
    def _connection(accepted: dict) -> sqlite3.Connection:
        if "connection" not in accepted:
            accepted["connection"] = sqlite3.connect(
                "file:" + str(accepted["index"]) + "?mode=ro&immutable=1",
                uri=True,
                timeout=30,
                check_same_thread=False,
            )
        return accepted["connection"]

    def join_records(self, source: dict, provenance: dict, records: Iterable[tuple]) -> Iterator[tuple]:
        """Bound queries by original locator batches, independent of output order."""
        from itertools import islice

        stream = iter(records)
        while batch := list(islice(stream, 256)):
            lookups = {}
            for locator, _, _ in batch:
                item = provenance["files"][locator["file_order"]]
                identity = file_identity(source, provenance, item)
                rid = record_identity(identity, locator)
                accepted = self.require_file(identity)
                key = accepted["certificate_sha256"]
                if "inheritance" not in accepted:
                    lookups.setdefault(key, (accepted, []))[1].append(rid)
            try:
                for accepted, ids in lookups.values():
                    self.prefetch(accepted, ids)
                yield from batch
            finally:
                self.prefetched.clear()

    def prefetch(self, accepted: dict, ids: list[str]) -> None:
        key = accepted["certificate_sha256"]
        mode = accepted["manifest"]["record_index"].get("format", "compressed-json-v1")
        if mode not in {"compressed-json-v1", "parquet-row-offset-v1"}:
            msg = "Unsupported sealed annotation index format"
            raise ContractError(msg)
        offsets = mode == "parquet-row-offset-v1"
        field = "row_number" if offsets else "body"
        placeholders = ",".join("?" for _ in ids)
        found = self._connection(accepted).execute(
            # field is selected from two fixed names. Only placeholders scale with the number of bound IDs.
            f"SELECT record_id,{field} FROM records WHERE record_id IN ({placeholders})",  # noqa: S608
            ids,
        )
        for rid, value in found:
            if (key, rid) in self.prefetched:
                message = f"needs_review: duplicate indexed record {key}/{rid}"
                raise NeedsSourceReviewError(message)
            self.prefetched[key, rid] = (offsets, value)
        if len(set(ids)) != len(ids) or any((key, rid) not in self.prefetched for rid in ids):
            missing = [rid for rid in ids if (key, rid) not in self.prefetched or ids.count(rid) > 1]
            message = f"needs_review: missing or repeated locators {key}/{missing!r}"
            raise NeedsSourceReviewError(message)

    def record(self, identity: dict, locator: dict) -> tuple[dict, dict]:
        accepted = self.require_file(identity)
        record_id = record_identity(identity, locator)
        key = (accepted["certificate_sha256"], record_id)
        if key not in self.prefetched:
            self.prefetch(accepted, [record_id])
        offset, value = self.prefetched.pop(key)
        if offset:
            if type(value) is not int or value < 0:
                message = f"needs_review: invalid label offset {key}"
                raise NeedsSourceReviewError(message)
            with self.parquet_lock:
                label = self._parquet_label(accepted, value)
        else:
            label = json.loads(zlib.decompress(value) if isinstance(value, bytes) else value)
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
        check_label(accepted["declarations"], label, record_id)
        return label, accepted


def _certificate_refs(source: dict, settings: dict, root: Path) -> list[dict]:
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
    if len({v["raw_identity"]["trace_source_snapshot_id"] for v in refs}) != 1 or len(
        {v["raw_identity"]["relative_name"] for v in refs}
    ) != len(refs):
        msg = "needs_review: conflicting upstream snapshots or duplicate paths"
        raise ContractError(msg)
    return refs


def _routing_rows(labels: Path, *, need_types: bool) -> Iterator[dict]:
    import pyarrow.parquet as pq

    with pq.ParquetFile(labels) as table:
        encoded = json.loads((table.schema_arrow.metadata or {}).get(b"curator.label_json_columns", b"[]"))
        columns = ["classification_scope", "primary_domain", "domain_status", "trace_record_id"]
        if "main_evidence" in table.schema_arrow.names:
            columns.append("main_evidence")
        if need_types:
            columns.append("data_types")
        for batch in table.iter_batches(columns=columns, batch_size=8192):
            for row in batch.to_pylist():
                for name in ("primary_domain", "data_types", "main_evidence"):
                    if name in encoded and isinstance(row.get(name), str):
                        row[name] = json.loads(row[name])
                yield row


def _record_domains(store: AnnotationStore, record: dict) -> set[str]:
    labels = store.local(record["manifest"]["exports"]["labels"]["path"])
    declarations = record["declarations"]
    pending = set(declarations)
    domains = set()
    scopes = []
    count = 0
    for row in _routing_rows(labels, need_types=bool(declarations)):
        if row["classification_scope"] == "file":
            # The summary is not a record grant. A whole-file claim may also appear here.
            if None not in declarations:
                check_label({}, row)
            elif row.get("main_evidence"):
                check_label(declarations, row)
            scopes.append((row["primary_domain"], row["domain_status"]))
            continue
        count += 1
        _collect_route(row, labels, declarations, pending, domains)
    if pending:
        msg = f"needs_review: declared record coverage missing at {labels}"
        raise ContractError(msg)
    if len(scopes) != 1 or (not count and scopes != [([], "not_applicable")]):
        msg = f"needs_review: missing or inconsistent file scope in {labels}"
        raise ContractError(msg)
    if count != record["manifest"]["record_count"]:
        msg = "L0 record label count differs from the verified file inventory"
        raise ContractError(msg)
    return domains


def _collect_route(row: dict, labels: Path, declarations: dict, pending: set, domains: set) -> None:
    rid = row["trace_record_id"]
    if row["classification_scope"] != "record" or row["domain_status"] in (
        "needs_review",
        "unknown",
        "not_applicable",
    ):
        msg = f"needs_review: invalid scope or domain status at {labels}/{rid}"
        raise ContractError(msg)
    try:
        approved = check_label(declarations, row, rid)
        domains.update(routes(row["primary_domain"]))
    except ContractError as error:
        msg = f"{error} at {labels}/{rid}"
        raise ContractError(msg) from error
    if approved:
        if None not in declarations and rid not in pending:
            msg = f"needs_review: duplicate owner-approved record at {labels}/{rid}"
            raise ContractError(msg)
        pending.discard(None if None in declarations else rid)


def bind(source: dict, folder: Path) -> None:
    """Pin each input certificate and its immutable source identity at configuration load."""
    settings = dict(source["l0_labels"])
    if {"domain_owner_declarations", "domain_owner_approvals"} & settings.keys():
        msg = "Domain owner decisions belong on the sealed certificate, not in run settings"
        raise ContractError(msg)
    if not isinstance(settings.get("certificates"), list) or not settings["certificates"]:
        msg = "v2 record routing needs ready_for_l1 certificates"
        raise ContractError(msg)
    for name in ("policy_sha256", "declaration_profile_sha256"):
        if not isinstance(settings.get(name), str) or len(settings[name]) != _SHA_LENGTH:
            raise ContractError("A label contract pin is missing: " + name)
    root = (folder / settings["annotation_root"]).resolve(strict=True)
    settings["annotation_root"] = str(root)
    refs = _certificate_refs(source, settings, root)
    settings["l0_annotation_certificates"] = refs
    seen = set()
    files_without_body = []
    diagnostic = False
    store = AnnotationStore(settings)
    try:
        for item in refs:
            record = store.require_file(item["raw_identity"])
            diagnostic |= bool(
                record["certificate"].get("diagnostic_only") or record.get("inheritance", {}).get("diagnostic_only")
            )
            domains = record["domains"] if "inheritance" in record else _record_domains(store, record)
            if not domains:
                files_without_body.append(item)
            seen.update(domains)
    finally:
        store.close()
    if not seen:
        msg = "needs_review: no accepted body routes in the selected L0 annotations"
        raise ContractError(msg)
    if source.get("processing_domain") and source["processing_domain"] not in seen:
        raise ContractError("processing_domain conflicts with accepted L0 routes for " + source["source_id"])
    if diagnostic:
        settings["diagnostic_only"] = True
    settings["files_without_body"] = files_without_body
    source["annotation_routes"] = sorted(seen)
    source["resolved_l0_labels"] = settings


def is_non_document(source: dict, name: str, sha256: str) -> bool:
    files = source.get("resolved_l0_labels", {}).get("files_without_body", ())
    return any(v["raw_identity"]["relative_name"] == name and v["raw_identity"]["raw_sha256"] == sha256 for v in files)


def routes(value: object) -> list[str]:
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    if (
        not isinstance(value, list)
        or len(value) != 1
        or not isinstance(value[0], str)
        or canonical_label(value[0]) not in DOMAIN_KEYS
    ):
        msg = f"needs_review: expected a single primary_domain, got {value!r}"
        raise ContractError(msg)
    return [canonical_label(value[0])]


def annotation(
    source: dict, provenance: dict, locator: dict, *, store: AnnotationStore | None = None, original: object = None
) -> dict:
    from curator_pretrain.core.sublabel_contract import LABEL_FIELDS

    settings = source["resolved_l0_labels"]
    item = provenance["files"][locator["file_order"]]
    provider = store or cached_store(settings)
    identity = file_identity(source, provenance, item)
    accepted = provider.require_file(identity)
    inherited = "inheritance" in accepted
    if inherited:
        from curator_pretrain.registry.file_inheritance import inherit

        label = inherit(accepted, original, locator)
    else:
        label, accepted = provider.record(identity, locator)
    primary = label.get("primary_domain")
    # Keep the original list cardinality for single-domain validation and no-body handling.
    return {
        **{key: label[key] for key in LABEL_FIELDS if key in label},
        "data_types": canonical_data_types(label["data_types"]),
        "language": label.get("language"),
        "primary_domain": [canonical_label(x) for x in primary] if isinstance(primary, list) else primary,
        "trace_l0_record_id": None if inherited else label["trace_record_id"],
        "trace_l0_certificate_sha256": None if inherited else accepted["certificate_sha256"],
        "trace_l0_file_receipt": accepted["certificate_sha256"] if inherited else None,
        "trace_l0_scope": "file" if inherited else "record",
        "trace_l0_label_revision": label["label_revision"],
        "trace_l0_domain_status": label.get("domain_status"),
        "trace_l0_labels_json": json.dumps(label, ensure_ascii=False, sort_keys=True),
    }


def verify_binding(metadata: dict, parameters: dict, *, fresh: bool = False) -> None:
    """A reference is valid only for the exact files authorized by the download certificates."""
    binding = parameters.get("upstream_binding")
    if (
        not binding
        or metadata.get("level") != "L0"
        or not metadata.get("raw_storage")
        or metadata.get("upstream_binding") != binding
        or metadata.get("source_snapshot_id") != parameters.get("source_snapshot_id")
        or metadata.get("files") != parameters.get("files")
    ):
        message = "needs_review: upstream binding or input inventory changed"
        raise ContractError(message)
    pins = {digest(item["raw_identity"]) for item in binding["l0_annotation_certificates"]}
    entries = metadata["files"]
    identities = [file_identity(metadata, metadata, entry) for entry in entries]
    if not pins or len(entries) != len(pins) or pins != {digest(item) for item in identities}:
        message = f"needs_review: upstream certificate coverage mismatch for {metadata['source_id']}"
        raise ContractError(message)
    store = AnnotationStore(binding) if fresh else cached_store(binding)
    try:
        for identity, obj in zip(identities, metadata["raw_objects"], strict=True):
            if obj["object"]["relative_path"] != identity["relative_name"]:
                message = f"needs_review: raw path differs from certificate for {identity['relative_name']}"
                raise ContractError(message)
            store.require_file(identity)
    finally:
        if fresh:
            store.close()


def select_upstream(sources: list[dict], requested: list[str]) -> list[dict]:
    """--from-l0 may name download snapshots directly, without a Curator artifact."""
    missing = [s["source_id"] for s in sources if not s.get("resolved_l0_labels") or not s.get("input_root")]
    if missing:
        message = f"needs_review: missing input_root or verified l0_labels for {missing!r}"
        raise ContractError(message)
    if not requested:
        return []
    snapshots = {
        s["resolved_l0_labels"]["l0_annotation_certificates"][0]["raw_identity"]["trace_source_snapshot_id"]
        for s in sources
    }
    if not snapshots.intersection(requested):
        return requested
    if set(requested) != snapshots or len(requested) != len(snapshots):
        message = "Select exactly the configured upstream snapshots, without mixing local artifact IDs"
        raise ContractError(message)
    return []
