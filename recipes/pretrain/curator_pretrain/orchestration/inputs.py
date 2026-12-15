# SPDX-License-Identifier: Apache-2.0
"""Contributor inputs refer to sealed, normalized L1 tables in the artifact store."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import validate_tracing_columns
from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, ContractError, validate_level_metadata
from curator_pretrain.core.record_index import EvidenceIndex

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from curator_pretrain.core.artifacts import ArtifactStore


def resolve_l0_inputs(
    store: ArtifactStore, artifact_ids: list[str], sources: dict[str, dict]
) -> tuple[ArtifactRef, ...]:
    if len(set(artifact_ids)) != len(artifact_ids):
        msg = "Fixed L0 input identities must be distinct"
        raise ContractError(msg)
    refs, seen_sources = [], set()
    for identity in artifact_ids:
        ref = store.resolve(identity)
        metadata = store.verify(ref)["metadata"]
        validate_level_metadata(metadata)
        source = metadata.get("source_id")
        if metadata["level"] != "L0" or source not in sources:
            msg = "Each fixed L0 must be raw and have a matching source field/profile configuration"
            raise ContractError(msg)
        configured = sources[source]
        if (
            not metadata.get("upstream_binding")
            or metadata["upstream_binding"] != configured.get("resolved_l0_labels")
            or metadata.get("raw_object_roots") != [configured.get("input_root")]
            or metadata.get("revision") != configured.get("revision")
            or metadata.get("role", "training") != configured.get("role", "training")
        ):
            message = f"needs_review: L0 reference does not match the certified source {source!r}"
            raise ContractError(message)
        if source in seen_sources:
            msg = "One run accepts one raw snapshot per source; compare raw versions in separate runs"
            raise ContractError(msg)
        seen_sources.add(source)
        refs.append(ref)
    return tuple(refs)


def _partition_ids(path: Path, allowed_levels: frozenset[str] = frozenset({"L1"})) -> Iterator[str]:
    parquet = pq.ParquetFile(path)
    names = parquet.schema_arrow.names
    if "text" not in names or not (
        pa.types.is_string(parquet.schema_arrow.field("text").type)
        or pa.types.is_large_string(parquet.schema_arrow.field("text").type)
    ):
        msg = "A normalized L1 must contain document text"
        raise ContractError(msg)
    columns = [
        name for name in names if name.startswith("trace_") or name in {"level", "level_schema_version", "text"}
    ]
    validate_tracing_columns(pa.Table.from_batches([], schema=parquet.schema_arrow).select(columns))
    for batch in parquet.iter_batches(columns=columns, batch_size=1024, use_threads=False):
        table = pa.Table.from_batches([batch])
        validate_tracing_columns(table)
        if table["text"].null_count:
            msg = "Normalized L1 text must be non-null; malformed records belong to the errors channel"
            raise ContractError(msg)
        if not set(table["level"].to_pylist()) <= allowed_levels:
            msg = "Fixed-input records do not match the allowed input data levels"
            raise ContractError(msg)
        yield from table["trace_record_id"].to_pylist()


def _ready_metadata(metadata: dict) -> None:
    validate_level_metadata(metadata)
    if metadata.get("primary_domain_contract") != "single-v2" or metadata.get("additional_route_variants"):
        message = "needs_review: legacy routing is read-only. Rebuild from certified upstream L0"
        raise ContractError(message)
    if metadata.get("diagnostic_only"):
        msg = "A partial Eval diagnostic cannot enter a comparison Pool or be promoted"
        raise ContractError(msg)
    if metadata.get("l1_usage") == "df_only":
        msg = "DF statistics cannot enter a candidate or reference Pool"
        raise ContractError(msg)
    if metadata.get("selection_status") == "pending" or metadata.get("normalization_order_status") == "pending":
        msg = "Fixed L1/Pool inputs need completed selection and ordering. Use the final --until normalize result."
        raise ContractError(msg)
    from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION

    if metadata.get("publication_schema_version") != PUBLICATION_SCHEMA_VERSION:
        msg = "Fixed L1/L2 inputs must have passed the current publication gates; preserve and reprocess legacy artifacts"
        raise ContractError(msg)


def check_source_l1s(store: ArtifactStore, refs: tuple[ArtifactRef, ...], config: dict) -> None:
    """A candidate is one completed source. Pools have a separate input contract."""
    from curator_pretrain.registry.l1_plan import require_ordered_source

    seen = set()
    plans = config["resolved_domain_plan"]["source_l1"]
    for ref in refs:
        manifest = store.verify(ref)
        metadata = manifest["metadata"]
        source, domain = metadata.get("source_id"), metadata.get("processing_domain")
        require_ordered_source(manifest, plans.get(source))
        if source in seen or config["resolved_domain_plan"]["source_routes"].get(source, domain) != domain:
            msg = "Use one fixed L1 per source with its original Domain. Compare different recipes in separate runs."
            raise ContractError(msg)
        seen.add(source)
        changes = config.get("domain_overrides", {}).get(domain, {})
        if source not in plans and (
            changes.get("normalize")
            or changes.get("reader")
            or any(
                extensions.get(slot)
                for extensions in (changes.get("extensions", {}), config["extensions"])
                for slot in ("cleaner", "after_clean", "rules")
            )
        ):
            msg = "Include the source configuration to check L1 overrides or rerun from --from-l0"
            raise ContractError(msg)


def resolve_l1_inputs(
    store: ArtifactStore,
    artifact_ids: list[str],
    *,
    maximum_records: int | None = None,
    maximum_input_bytes: int | None = None,
    allowed_levels: frozenset[str] = frozenset({"L1"}),
) -> tuple[ArtifactRef, ...]:
    if not artifact_ids or len(set(artifact_ids)) != len(artifact_ids):
        msg = "Fixed-L1 processing needs a nonempty list of distinct artifact IDs"
        raise ContractError(msg)
    refs = []
    input_bytes = 0
    for artifact_id in artifact_ids:
        ref = store.resolve(artifact_id)
        manifest = store.verify(ref)
        _ready_metadata(manifest["metadata"])
        paths = sorted((store.root / ref.relative_path / "data").glob("*.parquet"))
        if manifest["metadata"].get("level") not in allowed_levels or not paths:
            msg = f"Use a sealed normalized L1 under schema {LEVEL_SCHEMA_VERSION}, not L0 raw files or a later level"
            raise ContractError(msg)
        if maximum_records is not None and manifest["counts"]["data"] > maximum_records:
            msg = "Fixed L1 exceeds the current coordinator record bound"
            raise ContractError(msg)
        input_bytes += sum(path.stat().st_size for path in paths)
        if maximum_input_bytes is not None and input_bytes > maximum_input_bytes:
            msg = "Fixed L1 data shards exceed the configured input byte bound"
            raise ContractError(msg)
        refs.append(ref)
    with EvidenceIndex() as identities:
        for ref in refs:
            for path in sorted((store.root / ref.relative_path / "data").glob("*.parquet")):
                identities.add(
                    "fixed_inputs", ((identity, "", None) for identity in _partition_ids(path, allowed_levels))
                )
            store.verify(ref)
    return tuple(refs)
