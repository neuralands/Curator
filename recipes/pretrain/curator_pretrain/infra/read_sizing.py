# SPDX-License-Identifier: Apache-2.0
"""Bound physical work without changing source partitions, row IDs or DF order."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator

    import pyarrow.parquet as pq


def group_ranges(metadata: pq.FileMetaData, target_bytes: int) -> Iterator[tuple[list[int], int]]:
    """Pack consecutive groups of one original. An oversized group runs on its own."""
    start = weight = 0
    for index in range(metadata.num_row_groups):
        size = metadata.row_group(index).total_byte_size
        if index > start and (not target_bytes or weight + size > target_bytes):
            yield list(range(start, index)), weight
            start, weight = index, 0
        weight += size
    if start < metadata.num_row_groups:
        yield list(range(start, metadata.num_row_groups)), weight


def derived_windows(
    parquet: pq.ParquetFile, row_cap: int, byte_cap: int, fallback_rows: int
) -> Iterator[tuple[list[int] | None, int]]:
    """Use measured Arrow bytes from sealed derived files only.

    A dictionary's encoded size can drastically understate its expansion.
    For these files the native writer recorded the largest input to a row
    group. Decode within a group to avoid spanning multiple such allocations.
    """
    maximum = (parquet.metadata.metadata or {}).get(b"nemo.max_written_batch_bytes")
    if maximum and 0 < int(maximum) <= byte_cap:
        for group in range(parquet.num_row_groups):
            yield [group], row_cap
    else:
        yield None, min(row_cap, fallback_rows)
