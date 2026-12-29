# SPDX-License-Identifier: Apache-2.0
"""Immutable snapshots and per-application attempts on a shared filesystem."""

from __future__ import annotations

import hashlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import shutil
import subprocess
import threading
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from typing import BinaryIO

from curator_pretrain.core.contracts import (
    L3_ATTRIBUTE_COLUMNS,
    LEVEL_SCHEMA_VERSION,
    LEVELS,
    PROTECTED_COLUMNS,
    ArtifactRef,
    ContractError,
    assert_level,
    canonical_json,
    digest,
    file_sha256,
    new_id,
    validate_id,
    validate_level_metadata,
)
from curator_pretrain.core.sublabel_contract import EVIDENCE_FIELDS

CHANNELS = frozenset({"data", "attributes", "reports", "lineage", "decisions", "rejected", "errors"})
RECORD_COLUMN_TYPES = {
    name: pa.string()
    for name in sorted(
        PROTECTED_COLUMNS
        | {
            "trace_source_record_id",
            "trace_source_revision",
            "trace_source_locator",
            "trace_reader_policy_sha256",
            "language",
            "id",
            "trace_processing_profile",
            "trace_processing_profile_sha256",
        }
    )
}
RECORD_COLUMN_TYPES["data_types"] = pa.list_(pa.string())
RECORD_COLUMN_TYPES.update(
    dict.fromkeys(
        ("primary_domain", "trace_processing_routes", "trace_exact_protection_domains"), pa.list_(pa.string())
    )
)
RECORD_COLUMN_TYPES["trace_keep_fuzzy_duplicates"] = pa.bool_()
RECORD_COLUMN_TYPES.update(
    {
        "text": pa.large_string(),
        "source_payload_json": pa.large_string(),
        "sublabels": pa.list_(pa.string()),
        "sublabel_evidence": pa.list_(pa.struct([(name, pa.string()) for name in EVIDENCE_FIELDS])),
        "sublabel_schema_version": pa.string(),
        "trace_sublabel_profile": pa.string(),
        "trace_sublabel_policy_sha256": pa.string(),
    }
)


def _sealed_member(root: Path, relative: str) -> Path:
    """Resolve a sealed artifact member while preserving its original path binding."""
    name = Path(relative)
    if name.is_absolute() or not name.parts or ".." in name.parts:
        raise ContractError(f"Invalid sealed artifact path: {relative}")
    path = root / name
    if path.resolve(strict=True) != path:
        raise ContractError(f"Sealed artifact path was replaced by a symlink: {relative}")
    return path


def _validate_payload_format(relative: Path, metadata: dict[str, Any]) -> None:
    channel = relative.parts[0]
    if channel in CHANNELS | {"labels"} and relative.suffix != ".parquet":
        msg = f"Published {channel} tables must use Parquet; original source bytes belong in L0 raw/"
        raise ContractError(msg)
    if channel == "raw" and metadata.get("level") != "L0":
        msg = "L1 and above reference original bytes through their L0 ancestry; raw files must stay in L0"
        raise ContractError(msg)


def validate_tracing_columns(table: pa.Table) -> None:
    if not set(table.column_names).issuperset(PROTECTED_COLUMNS):
        msg = "A text result cannot discard protected tracing columns"
        raise ContractError(msg)
    for name in PROTECTED_COLUMNS:
        column = table[name]
        value_type = column.type.value_type if pa.types.is_dictionary(column.type) else column.type
        if (
            not (pa.types.is_string(value_type) or pa.types.is_large_string(value_type))
            or column.null_count
            or pc.any(pc.equal(column, "")).as_py()
        ):
            msg = f"Protected tracing column {name!r} needs nonempty string values"
            raise ContractError(msg)
    if not set(table["level"].to_pylist()) <= LEVELS:
        msg = "Record levels must be L0-L4"
        raise ContractError(msg)
    if not set(table["level_schema_version"].to_pylist()) <= {LEVEL_SCHEMA_VERSION}:
        msg = "Record data levels use a legacy or unsupported schema"
        raise ContractError(msg)


def table_from_rows(rows: list[dict[str, Any]]) -> pa.Table:
    columns = dict.fromkeys(name for row in rows for name in row) if rows else dict(RECORD_COLUMN_TYPES)
    return pa.table(
        {name: pa.array([row.get(name) for row in rows], type=RECORD_COLUMN_TYPES.get(name)) for name in columns}
    )


def _json_new(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(new_id(".write"))
    try:
        with temporary.open("xb") as stream:
            stream.write(canonical_json(value) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _now() -> str:
    return datetime.now(UTC).isoformat()


def capture_code(repository: Path, recipe_dir: Path) -> tuple[dict[str, Any], bytes, dict[str, bytes]]:
    """Capture tracked changes AND new recipe sources; never dump environment secrets."""
    commit = subprocess.check_output(["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip()
    patch = subprocess.check_output(["git", "-C", str(repository), "diff", "--binary", "HEAD"])
    implementation_patch = subprocess.check_output(
        ["git", "-C", str(repository), "diff", "--binary", "HEAD", "--", "*.py", "*.toml", "*.cu", "*.cuh", "uv.lock"],
    )
    sources = {}
    for path in sorted(recipe_dir.rglob("*")):
        if (
            path.is_file()
            and path.suffix in {".py", ".toml", ".json", ".cu", ".cuh", ".in"}
            and "__pycache__" not in path.parts
        ):
            sources[path.relative_to(repository).as_posix()] = path.read_bytes()
    versions = {}
    for name in (
        "numpy",
        "numba",
        "setuptools",
        "pyarrow",
        "duckdb",
        "pydantic",
        "xxhash",
        "msgspec",
        "marin-dupekit",
        "marin-dupekit-native",
        "nemo-curator",
        "ray",
        "cosmos-xenna",
        "warcio",
        "resiliparse",
        "trafilatura",
        "jusText",
        "pycld2",
        "zstandard",
        "lxml",
        "lxml_html_clean",
        "beautifulsoup4",
        "charset_normalizer",
        "pandas",
        "transformers",
        "packaging",
        "regex",
        "tqdm",
        "fsspec",
        "loguru",
        "cudf-cu12",
        "cudf-streaming-cu12",
        "pylibcugraph-cu12",
        "pylibraft-cu12",
        "rapidsmpf-cu12",
        "cupy-cuda12x",
        "rmm-cu12",
        "cudf-cu13",
        "cudf-streaming-cu13",
        "pylibcugraph-cu13",
        "pylibraft-cu13",
        "rapidsmpf-cu13",
        "cupy-cuda13x",
        "rmm-cu13",
    ):
        try:
            versions[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            versions[name] = None
    source_hashes = {name: digest_bytes(data) for name, data in sources.items()}
    native_hashes = {}
    for name in ("dupekit", "dupekit_native"):
        spec = importlib.util.find_spec(name)
        if spec and spec.origin and Path(spec.origin).is_file():
            native_hashes[name] = file_sha256(Path(spec.origin))
    status = subprocess.check_output(
        ["git", "-C", str(repository), "status", "--porcelain", "--", str(recipe_dir)],
        text=True,
    )
    code = {
        "commit": commit,
        "dirty": bool(patch or status.strip()),
        "patch_sha256": digest_bytes(patch),
        "implementation_patch_sha256": digest_bytes(implementation_patch),
        "source_files": source_hashes,
        "native_source_files": {
            path.relative_to(repository).as_posix(): file_sha256(path)
            for path in sorted((repository / "nemo_curator").rglob("*.py"))
        },
        "dependencies": versions,
        "native_modules_sha256": native_hashes,
        "python": platform.python_version(),
        "platform": platform.platform(),
    }
    from curator_pretrain.infra.environment import environment_identity

    code["runtime_environment"] = environment_identity(recipe_dir)
    return code, patch, sources


def code_identity(code: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in code.items() if key not in {"dirty", "patch_sha256"}}


def digest_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


@dataclass(frozen=True)
class Application:
    pipeline_run_id: str
    application_id: str
    artifact_id: str
    operation: str
    parameters: dict[str, Any]
    inputs: tuple[ArtifactRef, ...]
    recipe_fingerprint: str
    relative_path: str
    reuse_fingerprint: str | None = None
    reuse_identity: dict[str, Any] | None = None


class Snapshot:
    def __init__(self, store: ArtifactStore, application: Application, attempt_id: str, work: Path):
        self.store = store
        self.application = application
        self.attempt_id = attempt_id
        self.work = work
        self.counts: dict[str, int] = {}
        self._next_parts: dict[str, int] = {}
        self._written_digests = {}
        self._closed = False
        self.publication_guard = lambda: None
        self.input_guard: Callable[[], None] | None = None

    @contextmanager
    def _partition_output(self, channel: str) -> Iterator[tuple[Path, BinaryIO]]:
        """Allocate shards for this coordinator; concurrent writers are not supported."""
        created_path = None
        try:
            folder = self.work / channel
            folder.mkdir(exist_ok=True)
            part = self._next_parts.get(channel)
            if part is None:
                part = len(list(folder.glob("*.parquet")))
            path = folder / f"part-{part:06d}.parquet"
            with path.open("xb") as writer:
                created_path = path
                yield path, writer
        except BaseException:
            self._next_parts.pop(channel, None)
            if created_path is not None:
                created_path.unlink(missing_ok=True)
            raise
        else:
            self._next_parts[channel] = part + 1

    def adopt_stream_shard(self, scratch: Path, source: Path, sha: str, count: int) -> Path:
        """Move a private completed shard into this attempt. Visibility still requires commit."""
        if (self._closed or source.is_symlink() or not source.is_file() or count <= 0
                or not source.resolve().is_relative_to(scratch.resolve())
                or not scratch.resolve().is_relative_to((self.store.root / "runs" / self.application.pipeline_run_id).resolve())):
            raise ContractError("Invalid staged data owner or path")
        folder = self.work / "data"
        folder.mkdir(exist_ok=True)
        index = self._next_parts.get("data", 0)
        target = folder / f"part-{index:06d}.parquet"
        if target.exists() or target.is_symlink():
            raise ContractError("Duplicate staged destination")
        source.rename(target)
        if file_sha256(target) != sha:
            raise ContractError("Staged body digest mismatch")
        with pq.ParquetFile(target) as file:
            if file.metadata.num_rows != count:
                raise ContractError("Staged body row count mismatch")
        self._next_parts["data"] = index + 1
        self.counts["data"] = self.counts.get("data", 0) + count
        self._written_digests[target] = (target.stat(), sha)
        return target

    def write_rows(self, channel: str, rows: list[dict[str, Any]]) -> None:
        if self._closed or channel not in CHANNELS:
            msg = "Cannot write a closed snapshot or an unknown channel"
            raise ContractError(msg)
        table = table_from_rows(rows)
        if channel == "data" and "text" in table.column_names:
            validate_tracing_columns(table)
        with self._partition_output(channel) as (path, writer):
            if self.application.operation.startswith("stream:"):
                from curator_pretrain.infra.sealed_files import DigestWriter

                sink = DigestWriter(writer)
                pq.write_table(table, sink, compression="zstd")
                sink.flush()
                self._written_digests[path] = (path.stat(), sink.hasher.hexdigest())
            else:
                pq.write_table(table, writer, compression="zstd")
        self.counts[channel] = self.counts.get(channel, 0) + table.num_rows

    def copy_raw(self, source: Path, relative_name: str, expected_sha256: str) -> None:
        if self._closed:
            msg = "Snapshot is closed"
            raise ContractError(msg)
        relative = Path(relative_name)
        if relative.is_absolute() or ".." in relative.parts:
            msg = "Raw file path escapes snapshot"
            raise ContractError(msg)
        target = self.work / "raw" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        with source.open("rb") as reader, target.open("xb") as writer:
            shutil.copyfileobj(reader, writer)
            writer.flush()
            os.fsync(writer.fileno())
        if file_sha256(target) != expected_sha256 or file_sha256(source) != expected_sha256:
            msg = f"Source changed during snapshot: {source}"
            raise ContractError(msg)

    def import_parquet(self, channel: str, source: Path, expected_sha256: str) -> Path:
        if self._closed or channel not in CHANNELS or file_sha256(source) != expected_sha256:
            msg = "Cannot adopt an invalid fragment or write a closed snapshot"
            raise ContractError(msg)
        parquet = pq.ParquetFile(source)
        names = set(parquet.schema_arrow.names)
        if channel == "data":
            if not {"text", "input_ids"} & names:
                msg = "A document fragment needs text or tokenized input_ids"
                raise ContractError(msg)
            columns = sorted(PROTECTED_COLUMNS & names)
            validate_tracing_columns(pa.Table.from_batches([], schema=parquet.schema_arrow).select(columns))
            for batch in parquet.iter_batches(columns=columns, batch_size=1024):
                validate_tracing_columns(pa.Table.from_batches([batch]))
        with self._partition_output(channel) as (target, writer):
            with source.open("rb") as reader:
                from curator_pretrain.infra.route_index import copy_file

                copy_file(reader, writer)
                writer.flush()
                os.fsync(writer.fileno())
            if file_sha256(target) != expected_sha256:
                msg = "Fragment changed while copying"
                raise ContractError(msg)
        self.counts[channel] = self.counts.get(channel, 0) + parquet.metadata.num_rows
        return target

    def _validate_storage(self, metadata: dict[str, Any]) -> None:
        if metadata.get("raw_storage") is not None and metadata.get("level") != "L0":
            msg = "Raw object references belong only to original L0 artifacts"
            raise ContractError(msg)
        for channel in CHANNELS:
            folder = self.work / channel
            for path in folder.rglob("*"):
                if path.is_file():
                    _validate_payload_format(path.relative_to(self.work), metadata)
        if (self.work / "raw").exists() and metadata.get("level") != "L0":
            msg = "L1 and above reference original bytes through their L0 ancestry; raw files must stay in L0"
            raise ContractError(msg)

    def _validate_levels(self, metadata: dict[str, Any]) -> None:
        self._validate_storage(metadata)
        kind = metadata.get("artifact_kind", "corpus")
        if kind == "stream_evidence":
            from curator_pretrain.streaming.material import require_material

            require_material(self, metadata)
            return
        if kind == "handoff":
            from curator_pretrain.core.handoffs import validate_handoff

            validate_handoff(self, metadata)
            return
        if kind == "report":
            from curator_pretrain.core.reports import validate_report

            validate_report(self, metadata)
            return
        if kind == "attributes":
            self._validate_attribute_artifact(metadata)
            return
        if kind != "corpus":
            msg = "An artifact must declare corpus, attributes, report or handoff kind"
            raise ContractError(msg)
        validate_level_metadata(metadata)
        if metadata["level"] == "L0":
            self._validate_raw_level(metadata)
            return
        paths = sorted((self.work / "data").glob("*.parquet"))
        if not paths:
            msg = "L1 and above need a materialized data table, including for empty results"
            raise ContractError(msg)
        for path in paths:
            self._validate_corpus_partition(path, metadata["level"], metadata.get("representation", "text"))
        if metadata.get("representation") == "tokenized":
            self._validate_tokenized_parent(metadata, paths)

    def _validate_raw_level(self, metadata: dict[str, Any]) -> None:
        if metadata.get("raw_storage") is not None:
            from curator_pretrain.stages.s01_normalize.raw_objects import validate_raw_objects

            if metadata.get("raw_objects") != self.application.parameters.get("raw_objects"):
                msg = "Raw object references differ from the declared producer inputs"
                raise ContractError(msg)
            roots = self.application.parameters.get("raw_object_roots", [])
            validate_raw_objects(self.work, metadata, authorized_roots=roots)
        elif not (self.work / "raw").exists() or (self.work / "data").exists():
            msg = "L0 preserves original files; normalized data belongs to L1"
            raise ContractError(msg)

    def _validate_corpus_partition(self, path: Path, level: str, representation: str = "text") -> None:
        parquet = pq.ParquetFile(path)
        names = set(parquet.schema_arrow.names)
        if representation == "tokenized":
            if level < "L3":
                msg = "Training tokenization starts after the jointly scored and clustered L3 boundary"
                raise ContractError(msg)
            self._validate_token_columns(parquet)
        elif "text" not in names or "input_ids" in names:
            msg = "The untokenized corpus must preserve text separately from the tokenized representation"
            raise ContractError(msg)
        if level in {"L1", "L2"} and L3_ATTRIBUTE_COLUMNS & set(parquet.schema_arrow.names):
            msg = "L1/L2 are unscored and unclustered; preserve upstream labels in payload and publish new model attributes separately for L3"
            raise ContractError(msg)
        validate_tracing_columns(
            pa.Table.from_batches([], schema=parquet.schema_arrow).select(sorted(PROTECTED_COLUMNS & names))
        )
        from curator_pretrain.infra.artifact_io import io_parameters

        for batch in parquet.iter_batches(
            columns=sorted(PROTECTED_COLUMNS & names),
            batch_size=io_parameters(self)["parquet_batch_rows"],
            use_threads=False,
        ):
            table = pa.Table.from_batches([batch])
            validate_tracing_columns(table)
            if not set(table["level"].to_pylist()) <= {level}:
                msg = "Artifact level and main data record levels must agree"
                raise ContractError(msg)
        if level >= "L3":
            self._validate_scored_domains(parquet)
        if level == "L4":
            if "data_types" not in parquet.schema_arrow.names:
                msg = "Every L4 record needs its specialized data_types"
                raise ContractError(msg)
            for data_types in parquet.read(columns=["data_types"])["data_types"].to_pylist():
                assert_level("L4", data_types)

    @staticmethod
    def _validate_token_columns(parquet: pq.ParquetFile) -> None:
        if not {"input_ids", "token_count"} <= set(parquet.schema_arrow.names):
            msg = "Tokenized L3 needs per-document input_ids and token_count in Parquet"
            raise ContractError(msg)
        table = parquet.read(columns=["input_ids", "token_count"])
        ids, counts = table["input_ids"], table["token_count"]
        if (
            not (pa.types.is_list(ids.type) or pa.types.is_large_list(ids.type))
            or not pa.types.is_integer(ids.type.value_type)
            or not pa.types.is_integer(counts.type)
            or ids.null_count
            or counts.null_count
        ):
            msg = "Token IDs must be integer lists and token counts must be non-null integers"
            raise ContractError(msg)
        for values, count in zip(ids.to_pylist(), counts.to_pylist(), strict=True):
            if not values or count != len(values) or any(value is None or not 0 <= value < 2**32 for value in values):
                msg = "Token count must equal the complete document's nonnegative uint32-compatible token inventory"
                raise ContractError(msg)

    def _validate_tokenized_parent(self, metadata: dict[str, Any], paths: list[Path]) -> None:
        parents = [ref for ref in self.application.inputs if ref.artifact_id == metadata["text_parent_artifact_id"]]
        if len(parents) != 1:
            msg = "Tokenized L3 must declare its one frozen untokenized L3 parent as an input"
            raise ContractError(msg)
        parent = parents[0]
        parent_metadata = self.store.verify(parent)["metadata"]
        from curator_pretrain.core.boundaries import ORIGIN_FIELDS, PUBLICATION_SCHEMA_VERSION

        if parent_metadata.get("publication_schema_version") != PUBLICATION_SCHEMA_VERSION:
            msg = "Tokenization requires a text parent validated under the current publication gates"
            raise ContractError(msg)
        if (
            parent_metadata.get("level") != metadata["level"]
            or parent_metadata.get("representation", "text") != "text"
        ):
            msg = "Tokenization preserves the data level and consumes the untokenized representation"
            raise ContractError(msg)
        for field in (
            "quality_policy_artifact_id",
            "domain_mapping_artifact_id",
            "evaluation_manifest_sha256",
            "dedup_reference_pool_artifact_id",
            "dedup_comparison_pool_artifact_id",
            "l2_parent_artifact_id",
            "quality_attributes_artifact_id",
            "domain_attributes_artifact_id",
            "specialized_validation_artifact_id",
            "l3_parent_artifact_id",
            "dedup_evidence_artifact_id",
            "dedup_result_artifact_id",
            "decontamination_evidence_artifact_id",
        ):
            if parent_metadata.get(field) != metadata.get(field):
                msg = "Tokenization cannot change quality, domains or prior dedup/decontam evidence"
                raise ContractError(msg)
        key_fields = [
            "trace_record_id",
            *sorted(PROTECTED_COLUMNS - {"trace_record_id"}),
            *sorted(ORIGIN_FIELDS),
            "data_types",
            "language",
            "domain_id",
            "cluster_id",
        ]
        original = self.store.read_rows(parent)
        from curator_pretrain.core.reports import quality_policies, resolve_report

        quality_policy, _ = resolve_report(self.store, metadata["quality_policy_artifact_id"], "quality_policy")
        quality_fields = {"quality_score", "quality_bucket"} & {
            original_field for row in original for original_field in row
        }
        quality_fields.update(field for field, _ in quality_policies(quality_policy["metadata"]))
        if any(not quality_fields <= set(pq.ParquetFile(path).schema_arrow.names) for path in paths):
            msg = "Tokenized L3 must retain the text parent's quality fields"
            raise ContractError(msg)
        key_fields.extend(sorted(quality_fields))
        output = [row for path in paths for row in pq.ParquetFile(path).read(columns=key_fields).to_pylist()]
        expected = {row["trace_record_id"]: tuple(row.get(key) for key in key_fields[1:]) for row in original}
        actual = {row["trace_record_id"]: tuple(row.get(key) for key in key_fields[1:]) for row in output}
        if len(actual) != len(output) or len(expected) != len(original) or actual != expected:
            msg = "Tokenized L3 must preserve every text-parent document exactly once, with unchanged hash/domain"
            raise ContractError(msg)
        if metadata["append_eod"]:
            self._validate_eod(paths, metadata["eod_token_id"])

    @staticmethod
    def _validate_eod(paths: list[Path], eod_token_id: int) -> None:
        for path in paths:
            if any(
                values[-1] != eod_token_id
                for values in pq.ParquetFile(path).read(columns=["input_ids"])["input_ids"].to_pylist()
            ):
                msg = "Tokenized documents must end with the declared Qwen EOD token when append_eod=True"
                raise ContractError(msg)

    @staticmethod
    def _validate_scored_domains(parquet: pq.ParquetFile) -> None:
        names = set(parquet.schema_arrow.names)
        quality_fields = {"quality_score", "quality_bucket"} & names
        if not {"quality_bucket", "cluster_id", "domain_id"} <= names:
            msg = "L3/L4 corpus records require quality_bucket, integer cluster_id and domain_id; raw scores are checked against the policy"
            raise ContractError(msg)
        table = parquet.read(columns=sorted(quality_fields | {"domain_id"}))
        for field in quality_fields:
            Snapshot._validate_quality_column(table[field], field)
        cluster = parquet.read(columns=["cluster_id"])["cluster_id"]
        if cluster.null_count or not pa.types.is_integer(cluster.type) or pc.any(pc.less(cluster, 0)).as_py():
            msg = "Corpus cluster_id must be a non-null nonnegative integer from the frozen mapping"
            raise ContractError(msg)
        domain = table["domain_id"]
        domain_type = domain.type.value_type if pa.types.is_dictionary(domain.type) else domain.type
        if (
            domain.null_count
            or not (pa.types.is_string(domain_type) or pa.types.is_large_string(domain_type))
            or pc.any(pc.equal(domain, "")).as_py()
        ):
            msg = "Corpus domain_id must be a nonempty string from the fixed twenty-domain mapping"
            raise ContractError(msg)

    @staticmethod
    def _validate_quality_column(score: pa.ChunkedArray, field: str) -> None:
        if score.null_count or not (pa.types.is_integer(score.type) or pa.types.is_floating(score.type)):
            msg = f"Corpus {field} must be a non-null finite number"
            raise ContractError(msg)
        if pc.any(pc.invert(pc.is_finite(score))).as_py():
            msg = f"Corpus {field} must be finite"
            raise ContractError(msg)
        if field == "quality_bucket" and (not pa.types.is_integer(score.type) or pc.any(pc.less(score, 0)).as_py()):
            msg = "Corpus quality_bucket must be a nonnegative integer from the frozen percentile policy"
            raise ContractError(msg)

    def _validate_attribute_artifact(self, metadata: dict[str, Any]) -> None:
        paths = sorted((self.work / "attributes").glob("*.parquet"))
        if (
            metadata.get("level_schema_version") != LEVEL_SCHEMA_VERSION
            or metadata.get("level") is not None
            or metadata.get("input_level") != "L2"
            or metadata.get("target_level") != "L3"
            or not isinstance(metadata.get("processing_state"), str)
            or not metadata["processing_state"]
            or not paths
            or (self.work / "data").exists()
            or (self.work / "raw").exists()
        ):
            msg = "Scoring/clustering attributes are ungraded L2-to-L3 sidecars, not an L2 corpus"
            raise ContractError(msg)
        allowed_ids = self._attribute_parent_ids(metadata.get("l2_parent_artifact_id"))
        seen: set[str] = set()
        for path in paths:
            parquet = pq.ParquetFile(path)
            if "trace_record_id" not in parquet.schema_arrow.names:
                msg = "An attribute table must be keyed by trace_record_id"
                raise ContractError(msg)
            identities = parquet.read(columns=["trace_record_id"])["trace_record_id"]
            if identities.null_count or not (
                pa.types.is_string(identities.type) or pa.types.is_large_string(identities.type)
            ):
                msg = "Attribute record identities must be non-null strings"
                raise ContractError(msg)
            values = identities.to_pylist()
            distinct = set(values)
            if "" in distinct or len(distinct) != len(values) or seen & distinct or not distinct <= allowed_ids:
                msg = "Attribute identities must be unique keys from the declared L2 corpus inputs"
                raise ContractError(msg)
            seen.update(distinct)
        if metadata["processing_state"] == "completed" and seen != allowed_ids:
            msg = "Completed preparation attributes must cover the entire frozen L2 cohort"
            raise ContractError(msg)

    def _attribute_parent_ids(self, cohort_id: str | None = None) -> set[str]:
        identities: set[str] = set()
        if not self.application.inputs:
            msg = "L3 preparation attributes must reference the fixed L2 corpus inputs"
            raise ContractError(msg)
        for ref in self.application.inputs:
            metadata = self.store.verify(ref)["metadata"]
            if metadata.get("artifact_kind") == "report":
                continue
            validate_level_metadata(metadata)
            if metadata["level"] != "L2":
                msg = "L3 preparation attributes must reference L2 corpus inputs"
                raise ContractError(msg)
            if cohort_id is not None and ref.artifact_id != cohort_id:
                continue
            for path in (self.store.root / ref.relative_path / "data").glob("*.parquet"):
                identities.update(pq.read_table(path, columns=["trace_record_id"])["trace_record_id"].to_pylist())
        if cohort_id is not None and cohort_id not in {ref.artifact_id for ref in self.application.inputs}:
            msg = "The attribute cohort must be a consumed L2 artifact"
            raise ContractError(msg)
        return identities

    def _write_file_labels(self, metadata: dict[str, Any]) -> None:
        from curator_pretrain.core.file_labels import SCHEMA as FILE_LABEL_SCHEMA
        from curator_pretrain.core.file_labels import write_file_labels
        from curator_pretrain.infra.artifact_io import io_parameters

        metadata["file_label_schema_version"] = FILE_LABEL_SCHEMA
        write_file_labels(
            self.work, metadata, self.application.artifact_id, batch_rows=io_parameters(self)["parquet_batch_rows"]
        )

    def _inventory(self, metadata: dict) -> list[dict]:
        inventory = []
        for path in sorted(self.work.rglob("*")):
            if not path.is_file():
                continue
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
            from curator_pretrain.infra.sealed_files import _identity

            version = path.stat()
            previous = self._written_digests.get(path)
            reuse = (previous and version.st_ino and version.st_ctime_ns % 1_000_000_000
                     and _identity(previous[0]) == _identity(version))
            item: dict[str, Any] = {
                "path": path.relative_to(self.work).as_posix(),
                "bytes": version.st_size,
                "sha256": previous[1] if reuse else file_sha256(path),
            }
            if path.relative_to(self.work).parts[0] != "raw" and path.suffix == ".parquet":
                with pq.ParquetFile(path) as parquet:
                    item["rows"] = parquet.metadata.num_rows
                    item["schema"] = str(parquet.schema_arrow)
                    if item["path"].startswith("data/") and metadata.get("level") in {"L1", "L2"}:
                        from curator_pretrain.infra.route_index import route_inventory

                        if routes := route_inventory(parquet):
                            item["route_index"] = routes
            inventory.append(item)
        with (self.work / "files.jsonl").open("xb") as stream:
            for item in inventory:
                stream.write(canonical_json(item) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        return inventory

    def commit(self, metadata: dict[str, Any]) -> ArtifactRef:
        if self._closed:
            msg = "Snapshot already committed"
            raise ContractError(msg)
        app = self.application
        self.publication_guard()
        external = metadata.get("level") == "L0" and metadata.get("upstream_binding") is not None
        if not external and not any(
            (self.work / channel).exists() for channel in ("data", "raw", "attributes", "reports")
        ):
            msg = "A snapshot needs a materialized main result, including for empty output"
            raise ContractError(msg)
        from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION, validate_publication

        metadata = {
            "level_schema_version": LEVEL_SCHEMA_VERSION,
            "publication_schema_version": PUBLICATION_SCHEMA_VERSION,
            "eligible_for_training": False,
            **metadata,
        }
        if metadata.get("level") in {"L1", "L2"} and metadata.get("execution_mode", "").startswith("nemo_"):
            metadata["primary_domain_contract"] = "single-v2"
        if metadata.get("level") == "L0" and not external:
            from curator_pretrain.core.labels import L0_LABEL_SCHEMA, write_source_file_labels

            metadata["source_label_schema_version"] = L0_LABEL_SCHEMA
            write_source_file_labels(self.work, metadata)
        meter = getattr(self.store, "stream_meter", None)
        if meter is not None and app.pipeline_run_id == meter.run_id and metadata.get("level") == "L1":
            meter.forbid("physical_publish", app.artifact_id)
        self._validate_levels(metadata)
        validate_publication(self, metadata)
        if not external:
            self._write_file_labels(metadata)
        inventory = self._inventory(metadata)
        if meter is not None and app.pipeline_run_id == meter.run_id:
            for member in inventory:
                meter.payload(app.pipeline_run_id, app.artifact_id, metadata, member, "write", member["bytes"])
        primary_prefixes = {
            "attributes": ("attributes/",),
            "report": ("reports/",),
            "handoff": ("reports/", "attributes/"),
            "stream_evidence": ("df-assets/", "reports/"),
        }.get(metadata.get("artifact_kind"), ("data/", "raw/"))
        if metadata.get("raw_storage") is not None:
            primary_prefixes = ("raw_objects.parquet", "source_labels.parquet")
        elif metadata.get("level") == "L0":
            primary_prefixes = (*primary_prefixes, "source_labels.parquet")
        logical_files = [item for item in inventory if item["path"].startswith(primary_prefixes)]
        manifest = {
            "schema_version": "2.0" if metadata.get("raw_storage") is not None else "1.0",
            "artifact_id": app.artifact_id,
            "pipeline_run_id": app.pipeline_run_id,
            "application_id": app.application_id,
            "attempt_id": self.attempt_id,
            "status": "completed",
            "operation": {"name": app.operation, "effective_parameters": app.parameters},
            "inputs": [ref.to_dict() for ref in app.inputs],
            "recipe_fingerprint": app.recipe_fingerprint,
            "reuse_fingerprint": app.reuse_fingerprint,
            "reuse_identity": app.reuse_identity,
            "logical_digest": digest(logical_files),
            "code": self.store.run_info(app.pipeline_run_id)["code"],
            "counts": self.counts,
            "inventory": {"path": "files.jsonl", "sha256": file_sha256(self.work / "files.jsonl")},
            "metadata": metadata,
            "created_at": _now(),
        }
        _json_new(self.work / "manifest.json", manifest)
        _json_new(
            self.work / "_SUCCESS",
            {
                "manifest_sha256": file_sha256(self.work / "manifest.json"),
                "inventory_sha256": file_sha256(self.work / "files.jsonl"),
            },
        )
        if meter is not None and app.pipeline_run_id == meter.run_id and metadata.get("artifact_kind") == "stream_evidence":
            self.store.event(
                app.pipeline_run_id, "stream_material", state="fragment_sealed", material=metadata["material"],
                key=metadata["material_key"], attempt=self.attempt_id, inventory_sha256=manifest["inventory"]["sha256"],
            )
        destination = self._publish()
        ref = ArtifactRef(app.artifact_id, app.relative_path, file_sha256(destination / "manifest.json"))
        from curator_pretrain.infra.sealed_files import seal_version

        self._registration = None
        stamp = seal_version(destination) if app.reuse_identity is not None and not external else None
        verified = self.store.audit(ref)
        if stamp and stamp == seal_version(destination):
            self._registration = (ref, stamp, verified)
        self.store.register(ref)
        self.store.event(
            app.pipeline_run_id, "application_completed", application_id=app.application_id, artifact=ref.to_dict()
        )
        self._closed = True
        return ref

    def consume_registration(self, ref: ArtifactRef) -> dict[str, Any] | None:
        """Single use, same transaction only. Reopened attempts have no in-memory receipt."""
        from curator_pretrain.infra.sealed_files import seal_version

        receipt = getattr(self, "_registration", None)
        self._registration = None
        if receipt and self._closed and receipt[0] == ref and receipt[2]["attempt_id"] == self.attempt_id:
            if seal_version(self.store.root / ref.relative_path) == receipt[1]:
                return deepcopy(receipt[2])
        return None

    def _publish(self) -> Path:
        app = self.application
        destination = self.store.root / app.relative_path
        destination.parent.mkdir(parents=True, exist_ok=True)
        if self.input_guard is not None:
            self.input_guard()
        self.publication_guard()
        try:
            self.work.rename(destination)
        except OSError:
            if not (destination / "_SUCCESS").is_file():
                raise
            existing = json.loads((destination / "manifest.json").read_text())
            if (
                existing["application_id"] != app.application_id
                or existing["recipe_fingerprint"] != app.recipe_fingerprint
            ):
                msg = "Conflicting successful artifact"
                raise ContractError(msg) from None
        return destination


class ArtifactStore:
    def __init__(
        self, root: Path | str, *, create: bool = True, read_batch_rows: int = 1024, share_file_checks: bool = False
    ):
        if type(read_batch_rows) is not int or read_batch_rows < 1:
            msg = "Artifact read_batch_rows must be a positive row budget"
            raise ContractError(msg)
        self.read_batch_rows = read_batch_rows
        self.read_row_cap = read_batch_rows
        self.read_byte_cap = 0
        from curator_pretrain.infra.sealed_files import SealedFileChecks

        self._file_checks = SealedFileChecks() if share_file_checks else None
        self.verification_metrics = {
            "successful_calls": 0,
            "sha256_payload_bytes": 0,
            "elapsed_seconds": 0.0,
            "payloads_hashed": 0,
            "payloads_reused": 0,
            "reused_payload_bytes": 0,
            "forced_audits": 0,
            "operation_manifest_hits": 0,
            "file_label_validations": 0,
            "file_label_reuses": 0,
        }
        self._verification_lock = threading.Lock()
        self._operation_inputs = threading.local()
        self._label_proofs: set[tuple[str, str]] = set()
        self.root = Path(root).resolve(strict=not create)
        if create:
            self.root.mkdir(parents=True, exist_ok=True)
        elif not self.root.is_dir():
            msg = "Inspection requires an existing artifact store"
            raise ContractError(msg)

    def create_run(
        self, config: dict[str, Any], repository: Path, recipe_dir: Path, *, execution: dict[str, Any] | None = None
    ) -> str:
        run_id = new_id("run")
        folder = self.root / "runs" / run_id
        folder.mkdir(parents=True)
        code, patch, sources = capture_code(repository, recipe_dir)
        _json_new(
            folder / "run.json",
            {
                "pipeline_run_id": run_id,
                "config": config,
                "code": code,
                "execution": execution or {"mode": "cpu_reference"},
                "level_schema_version": LEVEL_SCHEMA_VERSION,
                "created_at": _now(),
            },
        )
        (folder / "code.patch").write_bytes(patch)
        for name, payload in sources.items():
            target = folder / "code" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
        (self.root / "checkpoints" / run_id).mkdir(parents=True)
        self.event(run_id, "run_created")
        return run_id

    def run_info(self, run_id: str) -> dict[str, Any]:
        return json.loads((self.root / "runs" / validate_id(run_id) / "run.json").read_text())

    def event(self, run_id: str, event: str, **fields: object) -> None:
        observer = getattr(self, "stream_observer", None)
        if observer is not None and observer(run_id, event, fields):
            return
        _json_new(
            self.root / "runs" / validate_id(run_id) / "events" / f"{new_id('event')}.json",
            {"time": _now(), "event": event, **fields},
        )

    def new_application(
        self,
        run_id: str,
        operation: str,
        parameters: dict[str, Any],
        inputs: tuple[ArtifactRef, ...] = (),
        source_id: str | None = None,
        *,
        reuse_identity: dict[str, Any] | None = None,
    ) -> Application:
        input_manifests = [self.verify(ref) for ref in inputs]
        fingerprint = digest(
            {
                "operation": operation,
                "parameters": parameters,
                "input_contents": [m["logical_digest"] for m in input_manifests],
                "input_manifest_sha256": [ref.manifest_sha256 for ref in inputs],
                "code": code_identity(self.run_info(run_id)["code"]),
                "execution": self.run_info(run_id).get("execution"),
            }
        )
        app_id, artifact_id = new_id("apply"), new_id("artifact")
        relative = f"sources/{validate_id(source_id)}/{artifact_id}" if source_id else f"artifacts/{artifact_id}"
        app = Application(
            run_id,
            app_id,
            artifact_id,
            operation,
            parameters,
            inputs,
            fingerprint,
            relative,
            digest(reuse_identity) if reuse_identity is not None else None,
            reuse_identity,
        )
        _json_new(self.root / "runs" / run_id / "applications" / app_id / "application.json", self._app_dict(app))
        return app

    @staticmethod
    def _app_dict(app: Application) -> dict[str, Any]:
        return {
            **app.__dict__,
            "inputs": [ref.to_dict() for ref in app.inputs],
        }

    def load_application(self, run_id: str, application_id: str) -> Application:
        path = (
            self.root
            / "runs"
            / validate_id(run_id)
            / "applications"
            / validate_id(application_id)
            / "application.json"
        )
        data = json.loads(path.read_text())
        data["inputs"] = tuple(ArtifactRef(**ref) for ref in data["inputs"])
        return Application(**data)

    def start_attempt(self, app: Application) -> Snapshot:
        if (self.root / app.relative_path / "_SUCCESS").exists():
            msg = "Application already succeeded; a deliberate rerun needs a new application"
            raise ContractError(msg)
        for ref in app.inputs:
            self.verify(ref)
        attempt_id = new_id("attempt")
        work = (
            self.root
            / "runs"
            / app.pipeline_run_id
            / "applications"
            / app.application_id
            / "attempts"
            / attempt_id
            / "work"
        )
        work.mkdir(parents=True)
        self.event(app.pipeline_run_id, "attempt_started", application_id=app.application_id, attempt_id=attempt_id)
        return Snapshot(self, app, attempt_id, work)

    def register(self, ref: ArtifactRef) -> None:
        path = self.root / "catalog" / f"{validate_id(ref.artifact_id)}.json"
        try:
            _json_new(path, ref.to_dict())
        except FileExistsError:
            if json.loads(path.read_text()) != ref.to_dict():
                msg = "Catalog identity conflict"
                raise ContractError(msg) from None

    def resolve(self, artifact_id: str) -> ArtifactRef:
        path = self.root / "catalog" / f"{validate_id(artifact_id)}.json"
        ref = ArtifactRef(**json.loads(path.read_text()))
        self.verify(ref)
        return ref

    @contextmanager
    def verified_inputs(self, refs: tuple[ArtifactRef, ...], *, executor=None) -> Iterator[Callable[[], None]]:
        """Check immutable direct parents on entry and once more immediately before publishing.

        The calling operation installs the yielded guard on its own snapshot. Other
        threads and workers verify independently of the operation manifest shortcut.
        Callers receive private manifest copies and cannot mutate a cached proof.
        """
        previous = getattr(self._operation_inputs, "parents", None)
        unique = tuple(dict.fromkeys(refs))
        if executor is None:
            parents = {ref: self._verify_full(ref) for ref in unique}
        else:
            from curator_pretrain.infra.parallel_checks import checked_map

            parents = dict(zip(unique, checked_map(executor, self._verify_full, unique), strict=True))
        self._operation_inputs.parents = parents

        def recheck() -> None:
            if executor is None:
                for ref in parents:
                    self.audit(ref)
            else:
                # All original independent fresh audits finish before publication.
                list(checked_map(executor, self.audit, parents))

        try:
            yield recheck
        finally:
            self._operation_inputs.parents = previous

    def verify(self, ref: ArtifactRef) -> dict[str, Any]:
        parents = getattr(self._operation_inputs, "parents", None)
        if parents and ref in parents:
            with self._verification_lock:
                self.verification_metrics["operation_manifest_hits"] += 1
            return deepcopy(parents[ref])
        return self._verify_full(ref)

    def audit(self, ref: ArtifactRef) -> dict[str, Any]:
        """Read sealed bytes, including external L0 objects, independently of any prior proof."""
        manifest = self._verify_full(ref, fresh=True)
        if manifest["metadata"].get("logical_contract"):
            # Follow every evidence edge once, including DF-only sources and cached Eval dependencies.
            seen, pending = {ref}, list(manifest["inputs"])
            while pending:
                parent = ArtifactRef(**pending.pop())
                if parent in seen:
                    continue
                seen.add(parent)
                doc = self._verify_full(parent, fresh=True)
                if doc["metadata"].get("artifact_kind") == "stream_evidence" or doc["metadata"].get("logical_contract"):
                    pending.extend(doc["inputs"])
        return manifest

    def _verify_full(self, ref: ArtifactRef, *, fresh: bool = False) -> dict[str, Any]:
        started = time.perf_counter()
        checked_bytes = reused_bytes = reads = hits = 0
        # Stream scheduling may parallelize independent external raw file reads.
        # The same checksum function and all existing label checks remain authoritative.
        counters_lock = threading.Lock()

        def checksum(path: Path) -> str:
            nonlocal checked_bytes, reused_bytes, reads, hits
            if self._file_checks is None:
                size = path.stat().st_size
                actual, reused = file_sha256(path), False
            else:
                actual, reused, size = self._file_checks.checksum(path, fresh=fresh)
            with counters_lock:
                if reused:
                    reused_bytes += size
                    hits += 1
                else:
                    checked_bytes += size
                    reads += 1
            return actual

        folder = _sealed_member(self.root, ref.relative_path)
        success = json.loads(_sealed_member(folder, "_SUCCESS").read_text())
        document = _sealed_member(folder, "manifest.json").read_bytes()
        manifest_sha = hashlib.sha256(document).hexdigest()
        if manifest_sha != ref.manifest_sha256 or manifest_sha != success.get("manifest_sha256"):
            msg = "Artifact manifest checksum mismatch"
            raise ContractError(msg)
        manifest = json.loads(document)
        meter = getattr(self, "stream_meter", None)
        if (meter is not None and manifest.get("pipeline_run_id") == meter.run_id
                and manifest.get("metadata", {}).get("level") == "L1"):
            meter.forbid("physical_reader", ref.artifact_id)
        if manifest.get("schema_version") not in {"1.0", "2.0"}:
            msg = "Unsupported artifact manifest schema"
            raise ContractError(msg)
        if manifest["artifact_id"] != ref.artifact_id or manifest["status"] != "completed":
            msg = "Artifact is not a completed result with the requested identity"
            raise ContractError(msg)
        inventory = _sealed_member(folder, "files.jsonl")
        inventory_sha = file_sha256(inventory)
        if inventory_sha != success.get("inventory_sha256") or inventory_sha != manifest["inventory"]["sha256"]:
            msg = "File inventory checksum mismatch"
            raise ContractError(msg)
        listed, counts, verified_files = set(), {}, {}
        with inventory.open(encoding="utf-8") as stream:
            for line in stream:
                item = json.loads(line)
                payload = _sealed_member(folder, item["path"])
                _validate_payload_format(Path(item["path"]), manifest["metadata"])
                if item["path"] in listed:
                    raise ContractError(f"Duplicate sealed inventory path: {item['path']}")
                listed.add(item["path"])
                before = checked_bytes
                if payload.stat().st_size != item["bytes"] or checksum(payload) != item["sha256"]:
                    msg = f"Artifact payload mismatch: {item['path']}"
                    raise ContractError(msg)
                if meter is not None:
                    meter.payload(manifest["pipeline_run_id"], ref.artifact_id, manifest["metadata"],
                                  item, "read", checked_bytes-before)
                verified_files[item["path"]] = item
                if Path(item["path"]).parts[0] != "raw" and payload.suffix == ".parquet":
                    actual_rows = pq.ParquetFile(payload).metadata.num_rows
                    if actual_rows != item.get("rows"):
                        msg = "Parquet row count does not match inventory"
                        raise ContractError(msg)
                    channel = Path(item["path"]).parts[0]
                    if channel in CHANNELS:
                        counts[channel] = counts.get(channel, 0) + actual_rows
        if counts != manifest["counts"]:
            msg = "Physical table counts do not match the artifact manifest"
            raise ContractError(msg)
        actual = {p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file()}
        if actual != listed | {"manifest.json", "files.jsonl", "_SUCCESS"}:
            msg = "Artifact contains files outside its sealed inventory"
            raise ContractError(msg)
        from curator_pretrain.stages.s01_normalize.raw_objects import verify_reference_manifest

        raw_verifier = getattr(self, "stream_raw_verifier", verify_reference_manifest)
        raw_verifier(folder, manifest, checksum=checksum)
        self._check_labels(folder, manifest_sha, manifest, verified_files, fresh=fresh)
        self._record_checks(reads, hits, (reused_bytes, checked_bytes), fresh, started)
        return manifest

    def _record_checks(self, reads: int, hits: int, sizes: tuple[int, int], fresh: bool, started: float) -> None:
        reused_bytes, checked_bytes = sizes
        with self._verification_lock:
            self.verification_metrics["payloads_hashed"] += reads
            self.verification_metrics["payloads_reused"] += hits
            self.verification_metrics["reused_payload_bytes"] += reused_bytes
            self.verification_metrics["forced_audits"] += int(fresh)
            self.verification_metrics["successful_calls"] += 1
            self.verification_metrics["sha256_payload_bytes"] += checked_bytes
            self.verification_metrics["elapsed_seconds"] += time.perf_counter() - started

    def _check_labels(
        self, folder: Path, manifest_sha: str, manifest: dict, verified_files: dict, *, fresh: bool = False
    ) -> None:
        """Reuse only the decoded comparison, after authenticating every target and label."""
        from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION
        from curator_pretrain.core.file_labels import validate_file_labels

        if manifest["metadata"].get("upstream_binding") is not None:
            from curator_pretrain.registry.l0_annotations import verify_binding

            verify_binding(manifest["metadata"], manifest["operation"]["effective_parameters"], fresh=fresh)
            return
        key = str(folder), manifest_sha
        with self._verification_lock:
            if not fresh and key in self._label_proofs:
                self.verification_metrics["file_label_reuses"] += 1
                return
        metadata = manifest["metadata"]
        if metadata.get("level") == "L0" and metadata.get("source_label_schema_version") is not None:
            from curator_pretrain.core.labels import validate_source_file_labels

            validate_source_file_labels(folder, metadata)
        validate_file_labels(
            folder,
            manifest,
            verified_files,
            required=metadata.get("publication_schema_version") == PUBLICATION_SCHEMA_VERSION,
        )
        with self._verification_lock:
            if len(self._label_proofs) >= 4096:
                self._label_proofs.clear()
            self._label_proofs.add(key)
            self.verification_metrics["file_label_validations"] += 1

    def read_rows(self, ref: ArtifactRef, channel: str = "data") -> list[dict[str, Any]]:
        self.verify(ref)
        if channel not in CHANNELS:
            msg = "Unknown channel"
            raise ContractError(msg)
        rows = []
        for path in sorted((self.root / ref.relative_path / channel).glob("*.parquet")):
            rows.extend(pq.read_table(path).to_pylist())
        return rows

    def iter_batches(
        self, parquet: pq.ParquetFile, columns: list[str] | None = None, batch_size: int | None = None
    ) -> Iterator[pa.RecordBatch]:
        from curator_pretrain.infra.read_sizing import derived_windows

        cap = self.read_row_cap if batch_size is None else batch_size
        fallback = self.read_batch_rows if batch_size is None else batch_size
        for groups, rows in derived_windows(parquet, cap, self.read_byte_cap, fallback):
            yield from parquet.iter_batches(batch_size=rows, row_groups=groups, columns=columns, use_threads=False)

    def iter_rows(
        self,
        ref: ArtifactRef,
        channel: str = "data",
        *,
        columns: list[str] | None = None,
        batch_size: int | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Stream in sealed shard/row order and recheck integrity after consumption."""
        if channel not in CHANNELS or (batch_size is not None and (type(batch_size) is not int or batch_size < 1)):
            msg = "Streaming requires a valid channel and a positive batch_size"
            raise ContractError(msg)
        self.verify(ref)
        try:
            for path in sorted((self.root / ref.relative_path / channel).glob("*.parquet")):
                with pq.ParquetFile(path) as parquet:
                    for batch in self.iter_batches(parquet, columns, batch_size):
                        yield from batch.to_pylist()
        finally:
            self.verify(ref)
