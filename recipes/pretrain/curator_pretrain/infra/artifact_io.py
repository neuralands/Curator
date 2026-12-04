# SPDX-License-Identifier: Apache-2.0
"""Versioned engineering controls shared by artifact and handoff adapters."""

from __future__ import annotations

from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.registry.stage_parameters import load_stage_parameters

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot

KEYS = frozenset(
    {
        "parquet_batch_rows",
        "mapping_batch_rows",
        "partition_shard_rows",
        "maximum_open_writers",
        "sqlite_cache_kib",
        "index_chunk_sequences",
        "max_evidence_bytes",
    }
)


def validate_io(settings: dict) -> dict[str, int]:
    if (
        not isinstance(settings, dict)
        or set(settings) != KEYS
        or any(type(value) is not int or value < 1 for value in settings.values())
    ):
        msg = "artifact_io requires the complete stage-2 positive-integer engineering controls"
        raise ContractError(msg)
    return dict(settings)


def io_parameters(snapshot: Snapshot | None = None) -> dict[str, int]:
    cached = getattr(snapshot, "_artifact_io_settings", None) if snapshot else None
    if cached is not None:
        return dict(cached)
    config = snapshot.store.run_info(snapshot.application.pipeline_run_id)["config"] if snapshot else {}
    settings = config.get("artifact_io")
    resolved = validate_io(settings if settings is not None else load_stage_parameters()["parameters"]["artifact_io"])
    resolved["parquet_batch_rows"] = effective_read_rows(config, resolved["parquet_batch_rows"])
    if snapshot is not None:
        snapshot._artifact_io_settings = resolved
    return dict(resolved)


def effective_read_rows(config: dict, requested: int) -> int:
    """Keep large per-file admission quotas separate from decoding batches."""
    execution = config.get("execution", {})
    if execution.get("data_mode") != "partitioned":
        return requested
    from curator_pretrain.infra.partitioned import partitioned_settings

    record_bytes = max(
        [
            8388608,
            *((source.get("reader") or {}).get("max_record_bytes", 8388608) for source in config.get("sources", [])),
        ]
    )
    return min(requested, max(1, partitioned_settings(execution)["batch_decoded_bytes"] // record_bytes))
