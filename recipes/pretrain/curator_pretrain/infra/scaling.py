# SPDX-License-Identifier: Apache-2.0
"""Read-only native-source layout and current execution-boundary planning."""

from __future__ import annotations

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.capacity import estimate
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.infra.read_sizing import group_ranges
from curator_pretrain.orchestration.config import _bounds
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.shared.paths import REPOSITORY
from curator_pretrain.stages.s01_normalize.raw_formats import NORMALIZATION_FORMATS, raw_format, raw_layout

if TYPE_CHECKING:
    from collections.abc import Iterator

MAX_FOOTER_WORKERS = 32
MAX_FILE_DETAILS = 1000


def _layout(filename: str, target_bytes: int) -> dict[str, Any]:
    path = Path(filename).resolve(strict=True)
    if path.is_relative_to(REPOSITORY):
        msg = "Contributor inputs must stay outside the source repository"
        raise ContractError(msg)
    kind = raw_format(path)
    if raw_layout(path) != ("parquet", None):
        return {
            "path": str(path),
            "format": kind,
            "physical_bytes": path.stat().st_size,
            "rows": None,
            "row_groups": None,
            "tasks": 1,
            "encoded_uncompressed_bytes": None,
            "largest_row_group_bytes": None,
            "largest_row_group_rows": None,
        }
    with pq.ParquetFile(path) as parquet:
        encoded_bytes = largest_bytes = largest_rows = 0
        for index in range(parquet.num_row_groups):
            group = parquet.metadata.row_group(index)
            size = sum(group.column(column).total_uncompressed_size for column in range(group.num_columns))
            encoded_bytes += size
            largest_bytes = max(largest_bytes, size)
            largest_rows = max(largest_rows, group.num_rows)
        return {
            "path": str(path),
            "format": kind,
            "physical_bytes": path.stat().st_size,
            "rows": parquet.metadata.num_rows,
            "row_groups": parquet.num_row_groups,
            "tasks": max(1, sum(1 for _ in group_ranges(parquet.metadata, target_bytes))),
            "encoded_uncompressed_bytes": encoded_bytes,
            "largest_row_group_bytes": largest_bytes,
            "largest_row_group_rows": largest_rows,
        }


def _layouts(
    pool: ThreadPoolExecutor, filenames: list[str], window: int, target_bytes: int
) -> Iterator[dict[str, Any]]:
    """Keep only a bounded window of footer futures, preserving source path order."""
    remaining = iter(filenames)
    pending = deque()
    try:
        for _ in range(window):
            if (filename := next(remaining, None)) is not None:
                pending.append(pool.submit(_layout, filename, target_bytes))
        while pending:
            yield pending.popleft().result()
            if (filename := next(remaining, None)) is not None:
                pending.append(pool.submit(_layout, filename, target_bytes))
    finally:
        for future in pending:
            future.cancel()


def scale_plan(
    config: dict[str, Any],
    *,
    footer_workers: int = 4,
    file_details: int = 32,
    rows_per_file: int = 0,
    corpus_bytes: int = 40_000_000_000_000,
    host_bytes: int = 0,
    workers: int = 1,
    peak_factor: float = 0,
    device_bytes: int = 0,
    device_factor: float = 0,
) -> dict[str, Any]:
    """Inspect native file metadata; planning grants no reuse, promotion or resources."""
    if type(footer_workers) is not int or not 1 <= footer_workers <= MAX_FOOTER_WORKERS:
        msg = "footer_workers must be an integer from 1 to 32"
        raise ContractError(msg)
    if type(file_details) is not int or not 0 <= file_details <= MAX_FILE_DETAILS:
        msg = "file_details must be an integer from 0 to 1000"
        raise ContractError(msg)
    maximum, maximum_bytes = _bounds(config)
    settings = partitioned_settings(config.get("execution", {}))
    sources = []
    with ThreadPoolExecutor(max_workers=footer_workers) as pool:
        for source in config["sources"]:
            files = []
            settings = partitioned_settings(
                config["resolved_domain_plan"]["effective_execution"][source["source_id"]]["settings"]["execution"]
            )
            tasks = 0
            physical = rows = encoded_bytes = file_count = row_groups = 0
            largest_file = largest_group_bytes = largest_group_rows = 0
            formats = set()
            rows_known = True
            for item in _layouts(pool, sorted(source["files"]), 2 * footer_workers, settings["raw_task_bytes"]):
                tasks += item["tasks"]
                file_count += 1
                physical += item["physical_bytes"]
                formats.add(item["format"])
                rows_known &= item["rows"] is not None
                rows += item["rows"] or 0
                row_groups += item["row_groups"] or 0
                encoded_bytes += item["encoded_uncompressed_bytes"] or 0
                largest_file = max(largest_file, item["physical_bytes"])
                largest_group_bytes = max(largest_group_bytes, item["largest_row_group_bytes"] or 0)
                largest_group_rows = max(largest_group_rows, item["largest_row_group_rows"] or 0)
                if len(files) < file_details:
                    files.append(item)
            target = source_profile(config, source["source_id"])["policy"]["normalize"]["target_partition_bytes"]
            logical_partitions = max(1, physical // target)
            blocked = []
            if logical_partitions > 1 and settings["data_mode"] == "bounded":
                blocked.append("select_partitioned_execution_for_multi_partition_layout")
            if rows > maximum:
                blocked.append("source_coordinator_record_bound")
            if formats - NORMALIZATION_FORMATS:
                blocked.append("normalization_reader_adapter_required")
            sources.append(
                {
                    "source_id": source["source_id"],
                    "files": files,
                    "file_details_truncated": file_count > len(files),
                    "file_detail_order": "path_ascending_prefix",
                    "physical_bytes": physical,
                    "formats": sorted(formats),
                    "rows": rows if rows_known else None,
                    "row_counts_known": rows_known,
                    "row_groups": row_groups if rows_known else None,
                    "encoded_uncompressed_bytes": encoded_bytes if rows_known else None,
                    "largest_file_bytes": largest_file,
                    "largest_row_group_bytes": largest_group_bytes if rows_known else None,
                    "largest_row_group_rows": largest_group_rows if rows_known else None,
                    "current_file_tasks": tasks if settings["data_mode"] == "partitioned" else file_count,
                    "marin_normalized_partitions": logical_partitions,
                    "marin_target_partition_bytes": target,
                    "blockers": blocked,
                }
            )
    physical = sum(item["physical_bytes"] for item in sources)
    all_rows_known = all(item["row_counts_known"] for item in sources)
    total_rows = sum(item["rows"] or 0 for item in sources) if all_rows_known else None
    blockers = sorted({reason for source in sources for reason in source["blockers"]})
    if physical > maximum_bytes:
        blockers.append("combined_coordinator_input_byte_bound")
    return {
        "status": "layout_inspected",
        "capacity": estimate(
            config,
            rows_per_file=rows_per_file,
            corpus_bytes=corpus_bytes,
            host_bytes=host_bytes,
            workers=workers,
            peak_factor=peak_factor,
            device_bytes=device_bytes,
            device_factor=device_factor,
        ),
        "execution_status": "not_started",
        "promotion_allowed": False,
        "sources": sources,
        "total_input_rows": total_rows,
        "total_physical_bytes": physical,
        "total_encoded_uncompressed_bytes": sum(item["encoded_uncompressed_bytes"] or 0 for item in sources)
        if all_rows_known
        else None,
        "footer_workers": footer_workers,
        "max_pending_footer_reads": 2 * footer_workers,
        "file_details_per_source": file_details,
        "parquet_batch_rows": config.get("execution", {}).get("parquet_batch_rows", 1024),
        "arrow_use_threads": config.get("execution", {}).get("arrow_use_threads", False),
        "data_mode": settings["data_mode"],
        "engineering_settings": partitioned_settings(config.get("execution", {})),
        "max_records": maximum,
        "max_input_bytes": maximum_bytes,
        "blockers": blockers,
        "warnings": [
            "L0 preserves native bytes. Row counts and decoded size are unknown without parsing non-Parquet originals; use preflight for JSONL.",
            "Parquet uncompressed column bytes are not a Python/Arrow peak-RSS estimate.",
            "Partitioned mode schedules original Parquet row groups; compressed/container inputs remain sequential file tasks. Read batches are not independent tasks.",
            "Rewriting original files changes raw IDs and can change logical partitions/DF sampling; internal row-group tasks retain original locators.",
            "Partitioned mode uses disk occurrence/DF indexes and copartitioned joins; native GPU execution and scale require separate evidence. Source sorting uses one worker.",
            "Cross-source dedup cannot be replaced by independent per-file dedup.",
            "Use an explicit comparison Pool and the sealed Eval for each required protection group.",
        ],
    }
