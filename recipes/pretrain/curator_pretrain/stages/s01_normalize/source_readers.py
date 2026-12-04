# SPDX-License-Identifier: Apache-2.0
"""Bounded container/record adaptation around NeMo's WARC, HTML and Parquet readers."""

from __future__ import annotations

import base64
import fnmatch
import hashlib
import io
import json
import stat
import tarfile
import tempfile
import zipfile
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import fsspec
import pyarrow.parquet as pq
from fsspec.compression import compr

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry.stage_parameters import load_stage_parameters
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path
    from typing import BinaryIO

    from nemo_curator.stages.text.download.base.extract import DocumentExtractor

READER_KEYS = {
    "json_mode",
    "version",
    "html_extractor",
    "html_extractor_kwargs",
    "max_record_bytes",
    "max_decoded_bytes",
    "max_archive_members",
    "archive_members",
}
EVAL_ROLE_KEY = b"curator_pretrain.data_role"


def _invalid_json_constant(value: str) -> None:
    msg = f"Nonstandard JSON numeric constant: {value}"
    raise ValueError(msg)


def parse_json_line(payload: bytes) -> object:
    return json.loads(payload.decode("utf-8").strip(), parse_constant=_invalid_json_constant)


@dataclass(frozen=True)
class RecordIssue:
    reason: str
    outcome: str = "reject"


@dataclass(frozen=True)
class ReaderOptions:
    temp_root: Path | None = None
    batch_rows: int = 1024
    use_threads: bool = False
    batch_decoded_bytes: int = 67108864
    enforce_file_budget: bool = True

    def safe_rows(self, policy: dict) -> int:
        if any(type(value) is not int or value < 1 for value in (self.batch_rows, self.batch_decoded_bytes)):
            msg = "Reader batch rows/decoded bytes must be positive integers"
            raise ContractError(msg)
        return min(self.batch_rows, max(1, self.batch_decoded_bytes // policy["max_record_bytes"]))


def reader_policy(value: dict[str, Any] | None = None, *, defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    base = deepcopy(
        value
        if isinstance(value, dict) and set(value) == READER_KEYS
        else defaults or load_stage_parameters()["parameters"]["reader"]
    )
    if value is not None and (not isinstance(value, dict) or set(value) - READER_KEYS):
        msg = "Unknown source reader parameter"
        raise ContractError(msg)
    if value and value.get("html_extractor", base["html_extractor"]) != base["html_extractor"]:
        base["html_extractor_kwargs"] = {}
    base.update(deepcopy(value or {}))
    if (
        set(base) != READER_KEYS
        or base["version"] not in {"1", "2"}
        or base["html_extractor"] not in {"justext", "resiliparse", "trafilatura"}
        or base["json_mode"] not in {"lines", "document"}
    ):
        msg = "Invalid reader version or NeMo HTML extractor"
        raise ContractError(msg)
    for key in ("max_record_bytes", "max_decoded_bytes", "max_archive_members"):
        if type(base[key]) is not int or base[key] < 1:
            msg = f"{key} must be a positive byte/member limit"
            raise ContractError(msg)
    if (
        not isinstance(base["html_extractor_kwargs"], dict)
        or not isinstance(base["archive_members"], list)
        or not base["archive_members"]
        or any(not isinstance(x, str) or not x for x in base["archive_members"])
    ):
        msg = "HTML options must be an object; archive_members must contain glob patterns"
        raise ContractError(msg)
    return base


class _Budget(io.RawIOBase):
    def __init__(self, stream: BinaryIO, counter: list[int], maximum: int):
        self.stream, self.counter, self.maximum, self.position = stream, counter, maximum, 0

    def readable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def readinto(self, buffer: bytearray) -> int:
        payload = self.stream.read(min(len(buffer), self.maximum - self.counter[0] + 1))
        self.counter[0] += len(payload)
        self.position += len(payload)
        if self.counter[0] > self.maximum:
            msg = "Decoded input exceeds reader.max_decoded_bytes; no partial L1 is published"
            raise ContractError(msg)
        buffer[: len(payload)] = payload
        return len(payload)


def reject_eval_reference(parquet: pq.ParquetFile) -> None:
    if (parquet.schema_arrow.metadata or {}).get(EVAL_ROLE_KEY) == b"evaluation_reference":
        msg = "Protected evaluation reference tables cannot enter the training data pipeline"
        raise ContractError(msg)


def check_parquet_budget(parquet: pq.ParquetFile, policy: dict[str, Any]) -> None:
    decoded = sum(parquet.metadata.row_group(group).total_byte_size for group in range(parquet.num_row_groups))
    if decoded > policy["max_decoded_bytes"]:
        msg = "Parquet uncompressed column bytes exceed reader.max_decoded_bytes; plan smaller bounded tasks before decoding, rather than silently truncating the source"
        raise ContractError(msg)


def check_record_budget(row: dict[str, Any], policy: dict[str, Any]) -> int:
    size = len(json.dumps(row, ensure_ascii=True, default=str).encode("utf-8"))
    if size > policy["max_record_bytes"]:
        msg = "Decoded Parquet record exceeds reader.max_record_bytes; no partial L1 is published"
        raise ContractError(msg)
    return size


@dataclass
class ParquetRecordBudget:
    policy: dict[str, Any]
    decoded_bytes: int = 0
    enforce_file_budget: bool = True

    def batch_rows(self, requested: int) -> int:
        return min(requested, max(1, self.policy["max_decoded_bytes"] // self.policy["max_record_bytes"]))

    def check(self, row: dict[str, Any]) -> None:
        self.decoded_bytes += check_record_budget(row, self.policy)
        if self.enforce_file_budget and self.decoded_bytes > self.policy["max_decoded_bytes"]:
            msg = "Expanded Parquet record payloads exceed reader.max_decoded_bytes; no partial L1 is published"
            raise ContractError(msg)


def _decoded(stream: BinaryIO, codec: str | None, stack: ExitStack) -> BinaryIO:
    if not codec:
        return stream
    if codec not in compr:
        msg = f"Install the optional codec dependency for {codec}"
        raise ContractError(msg)
    return stack.enter_context(compr[codec](stream, mode="rb"))


def _leaves(
    path: Path, policy: dict[str, Any], counter: list[int]
) -> Iterator[tuple[str, dict[str, Any], BinaryIO | None, RecordIssue | None]]:
    with ExitStack() as stack:
        kind, codec = raw_layout(path)
        if kind != "archive":
            stream = stack.enter_context(fsspec.open(str(path), "rb", compression=codec))
            yield path.name, {}, stream, None
            return
        if path.name.lower().endswith(".zip"):
            archive = stack.enter_context(zipfile.ZipFile(path))
            members = archive.infolist()
        else:
            codec = next(
                (
                    c
                    for suffix, c in (
                        (".tgz", "gzip"),
                        (".tbz2", "bz2"),
                        (".txz", "xz"),
                        (".gz", "gzip"),
                        (".bz2", "bz2"),
                        (".xz", "xz"),
                        (".zst", "zstd"),
                        (".zstd", "zstd"),
                    )
                    if path.name.lower().endswith(suffix)
                ),
                None,
            )
            original = stack.enter_context(fsspec.open(str(path), "rb", compression=codec))
            # Count headers and unselected members as well as selected payloads.
            stream = stack.enter_context(io.BufferedReader(_Budget(original, counter, policy["max_decoded_bytes"])))
            archive = stack.enter_context(tarfile.open(fileobj=stream, mode="r|"))
            members = archive
        for index, member in enumerate(members):
            if index >= policy["max_archive_members"]:
                msg = "Archive exceeds reader.max_archive_members"
                raise ContractError(msg)
            zipped = isinstance(member, zipfile.ZipInfo)
            name = member.filename if zipped else member.name
            prefix = {"member_index": index, "member": name}
            if member.is_dir() if zipped else member.isdir():
                continue
            pieces = name.replace("\\", "/").split("/")
            if name.startswith(("/", "\\")) or ".." in pieces:
                yield name, prefix, None, RecordIssue("unsafe_archive_member_path", "error")
                continue
            regular = not stat.S_ISLNK(member.external_attr >> 16) if zipped else member.isfile()
            if not regular or not any(fnmatch.fnmatchcase(name, pattern) for pattern in policy["archive_members"]):
                yield (
                    name,
                    prefix,
                    None,
                    RecordIssue("archive_member_not_selected")
                    if regular
                    else RecordIssue("unsupported_archive_member_type", "error"),
                )
                continue
            if raw_layout(name)[0] in {"archive", "other"}:
                yield name, prefix, None, RecordIssue("unsupported_archive_member_format", "error")
                continue
            with ExitStack() as member_stack:
                stream = member_stack.enter_context(archive.open(member) if zipped else archive.extractfile(member))
                yield name, prefix, _decoded(stream, raw_layout(name)[1], member_stack), None


def _read_all(stream: BinaryIO, maximum: int) -> bytes:
    chunks, count = [], 0
    while payload := stream.read(min(1024 * 1024, maximum - count + 1)):
        count += len(payload)
        if count > maximum:
            msg = "Record exceeds reader.max_record_bytes; no document is truncated"
            raise ContractError(msg)
        chunks.append(payload)
    return b"".join(chunks)


def _warc_records(stream: BinaryIO, policy: dict[str, Any]) -> Iterator[tuple[dict, object, RecordIssue | None]]:
    from nemo_curator.stages.text.download.common_crawl.warc_iterator import CommonCrawlWarcIterator

    decoded_payload_bytes = 0
    for record in CommonCrawlWarcIterator.iterate_records(stream, max_record_bytes=policy["max_record_bytes"]):
        decoded_payload_bytes += len(record["content"])
        if decoded_payload_bytes > policy["max_decoded_bytes"]:
            msg = "Decoded HTTP payloads exceed reader.max_decoded_bytes"
            raise ContractError(msg)
        locator = {key: record[key] for key in ("row_index", "stream_offset", "warc_id")}
        locator["raw_record_sha256"] = hashlib.sha256(record["content"]).hexdigest()
        yield locator, record, None if record["record_type"] == "response" else RecordIssue("warc_non_response")


def _parquet_records(
    stream: BinaryIO, options: ReaderOptions, policy: dict[str, Any]
) -> Iterator[tuple[dict, object, None]]:
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    if options.temp_root:
        options.temp_root.mkdir(parents=True, exist_ok=True)
    # Parquet requires seeking to its footer. Spill even when the caller did
    # not choose a cache directory; an admission quota is not a RAM budget.
    with tempfile.TemporaryFile(dir=options.temp_root) as spool:
        while payload := stream.read(1024 * 1024):
            spool.write(payload)
        spool.seek(0)
        with pq.ParquetFile(spool) as parquet:
            reject_eval_reference(parquet)
            check_parquet_budget(parquet, policy)
            budget = ParquetRecordBudget(policy)
            for group in range(parquet.num_row_groups):
                index = 0
                for batch in ParquetReaderStage.iter_file_batches(
                    parquet,
                    batch_size=budget.batch_rows(options.safe_rows(policy)),
                    row_groups=[group],
                    use_threads=options.use_threads,
                ):
                    for row in batch.to_pylist():
                        budget.check(row)
                        yield {"row_group": group, "row_index": index}, row, None
                        index += 1


def _document_records(
    stream: BinaryIO, kind: str, policy: dict[str, Any]
) -> Iterator[tuple[dict, object, str | None]]:
    cap = policy["max_record_bytes"]
    if kind == "jsonl" or (kind == "json" and policy["json_mode"] == "lines"):
        index = offset = 0
        while payload := stream.readline(cap + 1):
            if len(payload) > cap:
                msg = "JSONL record exceeds reader.max_record_bytes"
                raise ContractError(msg)
            locator = {
                "row_index": index,
                "stream_offset": offset,
                "raw_record_sha256": hashlib.sha256(payload).hexdigest(),
            }
            index, offset = index + 1, offset + len(payload)
            if not payload.decode("utf-8", errors="replace").strip():
                continue
            try:
                yield locator, parse_json_line(payload), None
            except (ValueError, UnicodeDecodeError):
                yield locator, {"raw_base64": base64.b64encode(payload).decode("ascii")}, "invalid_json"
    else:
        payload = _read_all(stream, policy["max_decoded_bytes"] if kind == "json" else cap)
        locator = {"row_index": 0, "stream_offset": 0, "raw_record_sha256": hashlib.sha256(payload).hexdigest()}
        if kind == "json":
            value = parse_json_line(payload)
            for index, record in enumerate(value if isinstance(value, list) else [value]):
                yield {**locator, "row_index": index}, record, None
        else:
            yield locator, {"content": payload}, None


def _extract(
    payload: object, kind: str, source: dict[str, Any], extractor: DocumentExtractor | None
) -> tuple[object, RecordIssue | None]:
    if kind not in {"warc", "html", "text"}:
        return payload, None
    if not isinstance(payload, dict):
        msg = "Text extraction needs a structured raw record"
        raise ContractError(msg)
    raw = payload["content"]
    metadata = {key: value for key, value in payload.items() if key != "content"}
    metadata["raw_content_sha256"] = hashlib.sha256(raw).hexdigest()
    media = (payload.get("content_type") or "text/html").split(";", 1)[0].strip().lower()
    if kind == "text" or (kind == "warc" and media == "text/plain"):
        text = raw.decode("utf-8", errors="replace")
    elif kind == "warc" and media not in {"text/html", "application/xhtml+xml"}:
        return metadata, RecordIssue("warc_non_text_response")
    else:
        if extractor is None:
            msg = "HTML extraction requires the selected NeMo extractor"
            raise ContractError(msg)
        result = extractor.extract(
            {
                "content": raw,
                "url": payload.get("url"),
                "warc_id": payload.get("warc_id"),
                "source_id": source["source_id"],
            }
        )
        if result is None:
            return metadata, RecordIssue("html_no_text")
        text = result["text"]
        metadata["extracted_language"] = result["language"]
    metadata[source.get("text_field", "text")] = text
    if source.get("id_field", "id") is not None:
        metadata[source.get("id_field", "id")] = payload.get("warc_id")
    return metadata, None


def _read_records(
    path: Path, item: dict[str, Any], source: dict[str, Any], *, extract: bool, options: ReaderOptions
) -> Iterator[tuple[dict, object, RecordIssue | str | None]]:
    policy = reader_policy(source.get("reader"))
    counter, extractor = [0], None
    for name, prefix, original, member_issue in _leaves(path, policy, counter):
        kind, _ = raw_layout(name)
        base = {
            "file_order": item["file_order"],
            "file": item["name"],
            "format": kind,
            "offset_space": "decoded_leaf",
            "reader_policy_sha256": digest(policy),
            **prefix,
        }
        if member_issue:
            yield {**base, "row_index": 0}, {"member": name}, member_issue
            continue
        if original is None:
            msg = "Selected archive member has no readable stream"
            raise ContractError(msg)
        with io.BufferedReader(_Budget(original, counter, policy["max_decoded_bytes"])) as stream:
            records = (
                _warc_records(stream, policy)
                if kind == "warc"
                else _parquet_records(stream, options, policy)
                if kind == "parquet"
                else _document_records(stream, kind, policy)
            )
            for locator, raw_payload, record_issue in records:
                media = (
                    (raw_payload.get("content_type") or "text/html").split(";", 1)[0].strip().lower()
                    if isinstance(raw_payload, dict)
                    else None
                )
                needs_html = kind == "html" or (kind == "warc" and media in {"text/html", "application/xhtml+xml"})
                if extract and record_issue is None and needs_html and extractor is None:
                    from nemo_curator.stages.text.download.common_crawl.extract import CommonCrawlHTMLExtractor

                    extractor = CommonCrawlHTMLExtractor(
                        algorithm=policy["html_extractor"], algorithm_kwargs=policy["html_extractor_kwargs"]
                    )
                payload, final_issue = (
                    _extract(raw_payload, kind, source, extractor)
                    if extract and record_issue is None
                    else (raw_payload, record_issue)
                )
                yield {**base, **locator}, payload, final_issue


def read_records(
    path: Path,
    item: dict[str, Any],
    source: dict[str, Any],
    *,
    extract: bool = True,
    options: ReaderOptions | None = None,
) -> Iterator[tuple[dict, object, RecordIssue | str | None]]:
    try:
        yield from _read_records(path, item, source, extract=extract, options=options or ReaderOptions())
    except ImportError as exc:
        msg = "Install the selected NeMo text_cpu/codec optional dependencies in the existing environment"
        raise ContractError(msg) from exc
    except (OSError, EOFError, ValueError, zipfile.BadZipFile, tarfile.TarError) as exc:
        if isinstance(exc, ContractError):
            raise
        msg = f"Cannot certify complete extraction of {path}: {exc}"
        raise ContractError(msg) from exc
