# SPDX-License-Identifier: Apache-2.0
"""Bounded Parquet runs and multi-pass merge for a native sort worker.

NeMo owns reading, writing and scheduling. This supplies the missing ordered
iterator; it does not create workers, publish artifacts or choose a dedup rule.
"""

from __future__ import annotations

import heapq
from itertools import islice
from typing import TYPE_CHECKING

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.arrow_spool import align_table, bounded_tables
from curator_pretrain.infra.partitioned import MIN_MERGE_FAN_IN

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from pathlib import Path


def table_batches(rows: Iterable[dict], schema: pa.Schema, batch_rows: int) -> Iterator[pa.Table]:
    iterator = iter(rows)
    while batch := list(islice(iterator, batch_rows)):
        yield pa.Table.from_pylist(batch, schema=schema)


def _rows(path: Path, batch_rows: int) -> Iterator[dict]:
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    for batch in ParquetReaderStage.iter_file_batches(str(path), batch_size=batch_rows):
        yield from batch.to_pylist()


def _merge(paths: list[Path], keys: tuple[str, ...], batch_rows: int) -> Iterator[dict]:
    streams = [iter(_rows(path, batch_rows)) for path in paths]
    heap = []
    try:
        for number, stream in enumerate(streams):
            if (row := next(stream, None)) is not None:
                heapq.heappush(heap, (tuple(row[name] for name in keys), number, row))
        while heap:
            _, number, row = heapq.heappop(heap)
            yield row
            if (row := next(streams[number], None)) is not None:
                heapq.heappush(heap, (tuple(row[name] for name in keys), number, row))
    finally:
        for stream in streams:
            stream.close()


def sorted_rows(
    inputs: list[Path],
    folder: Path,
    *,
    schema: pa.Schema,
    keys: tuple[str, ...],
    transform: Callable[[pa.Table], pa.Table],
    batch_rows: int,
    buffer_bytes: int,
    merge_fan_in: int,
    spill_quota_bytes: int,
    window: dict | None = None,
    fallback_rows: int = 1,
) -> Iterator[dict]:
    """One scatter scan, bounded sorted runs, then bounded multi-pass fan-in.

    Runs contain all target partitions sorted together, avoiding mapper by
    reducer files. This first adapter uses one native sort worker per source;
    it does not claim distributed-sort throughput or a measured RSS bound.
    """
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
    from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
    from nemo_curator.tasks import DocumentBatch

    if merge_fan_in < MIN_MERGE_FAN_IN or min(batch_rows, buffer_bytes, spill_quota_bytes) < 1:
        msg = "Invalid external sort budgets"
        raise ContractError(msg)
    folder.mkdir(parents=True, exist_ok=False)
    writer = ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"})
    runs, buffered = [], []
    size = used = serial = largest_row = 0

    def budget(path: Path) -> None:
        nonlocal used
        used += path.stat().st_size
        if used > spill_quota_bytes:
            msg = "External sort scratch quota exhausted; no completed layout is published"
            raise ContractError(msg)

    def flush() -> None:
        nonlocal buffered, size, serial
        if not buffered:
            return
        path = folder / f"run-{serial:09d}.parquet"
        serial += 1
        table = pa.concat_tables(buffered).sort_by([(key, "ascending") for key in keys])
        writer.write_data(DocumentBatch(dataset_name="sort_run", data=table), str(path))
        budget(path)
        runs.append(path)
        buffered, size = [], 0

    for path in inputs:
        import pyarrow.parquet as pq

        from curator_pretrain.infra.read_sizing import derived_windows

        with pq.ParquetFile(path) as parquet:
            groups = list(derived_windows(parquet, batch_rows, buffer_bytes, fallback_rows))
        for batch in (
            b for rg, n in groups for b in ParquetReaderStage.iter_file_batches(str(path), batch_size=n, row_groups=rg)
        ):
            table = transform(pa.Table.from_batches([batch]))
            table = align_table(table, schema)
            for piece in bounded_tables(table, buffer_bytes):
                largest_row = max(
                    largest_row, max((piece.slice(i, 1).nbytes for i in range(piece.num_rows)), default=0)
                )
                if buffered and size + piece.nbytes > buffer_bytes:
                    flush()
                buffered.append(piece)
                size += piece.nbytes
    if window is not None:
        window["rows"] = min(batch_rows, max(1, buffer_bytes // max(1, largest_row)))
    if not runs and buffered:
        import pyarrow.compute as pc

        # Only order the keys and fetch the bounded output slice. The original
        # wide table need not coexist with a second sorted copy of every body.
        table = pa.concat_tables(buffered)
        buffered.clear()
        order = pc.sort_indices(table.select(list(keys)), sort_keys=[(key, "ascending") for key in keys])
        rows = window["rows"] if window else batch_rows
        for start in range(0, table.num_rows, rows):
            yield from table.take(order.slice(start, rows)).to_pylist()
        return
    flush()
    # Account for one decoded batch per open run. A row group's encoded size
    # is neither a row width nor an RSS bound and would force tiny merges.
    merge_rows = min(batch_rows, max(1, buffer_bytes // max(1, merge_fan_in * largest_row)))
    try:
        while len(runs) > merge_fan_in:
            next_runs = []
            for start in range(0, len(runs), merge_fan_in):
                group = runs[start : start + merge_fan_in]
                path = folder / f"run-{serial:09d}.parquet"
                serial += 1
                writer.write_batches(
                    table_batches(_merge(group, keys, merge_rows), schema, merge_rows),
                    str(path),
                    schema=schema,
                    target_buffer_bytes=buffer_bytes,
                )
                budget(path)
                for old in group:
                    used -= old.stat().st_size
                    old.unlink()
                next_runs.append(path)
            runs = next_runs
        yield from _merge(runs, keys, merge_rows)
    finally:
        for path in runs:
            path.unlink(missing_ok=True)
