# SPDX-License-Identifier: Apache-2.0
"""Stage bounded CPU projections for NeMo MinHash, preserving one logical signature output per input."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest

if TYPE_CHECKING:
    from collections.abc import Iterator


def _detach_slice(batch: pa.RecordBatch, start: int, rows: int) -> pa.RecordBatch:
    piece = batch.slice(start, rows)
    if piece.get_total_buffer_size() > piece.nbytes * 2:
        return piece.take(pa.array(range(len(piece)), type=pa.int64()))
    return piece


def _read_range(path, start, rows, budget):
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    fields = ["trace_record_id", "text"]
    stop = start + rows
    pieces = []
    total = origin = 0
    with pq.ParquetFile(path, pre_buffer=False) as source:
        if start < 0 or rows < 1 or stop > source.metadata.num_rows:
            raise ContractError("MinHash range is outside its frozen source file")
        for group in range(source.num_row_groups):
            count = source.metadata.row_group(group).num_rows
            end = origin + count
            if origin < stop and end > start:
                written = (source.metadata.metadata or {}).get(b"nemo.max_written_batch_bytes")
                step = rows if written and 0 < int(written) <= budget else 1
                pos = origin
                for batch in ParquetReaderStage.iter_file_batches(
                    source, row_groups=[group], fields=fields, batch_size=step, use_threads=False
                ):
                    lo, hi = max(pos, start), min(stop, pos + len(batch))
                    if lo < hi:
                        piece = _detach_slice(batch, lo - pos, hi - lo)
                        total += piece.get_total_buffer_size()
                        if total > budget or batch.nbytes > budget:
                            raise ContractError("Projected MinHash input exceeds its decoded-byte limit")
                        pieces.append(piece)
                    pos += len(batch)
                    if pos >= stop:
                        break
            origin = end
            if origin >= stop:
                break
    table = pa.Table.from_batches(pieces)
    if len(table) != rows:
        raise ContractError("MinHash host projection lost original rows")
    return table


def _load(task):
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    from curator_pretrain.stages.s02_curation.native_inputs import verified_map

    started = time.perf_counter()
    spec = task._metadata["native_occurrence_mapping"]
    if len(task.data) != 1:
        raise ContractError("MinHash work item requires one frozen source and its verified map")
    data = _read_range(task.data[0], spec["start"], spec["rows"], spec["budget_bytes"])
    with verified_map(spec) as sealed, pq.ParquetFile(sealed) as source:
        if source.metadata.num_rows != spec["rows"]:
            raise ContractError("MinHash mapping length differs from the source range")
        mapping = source.read(columns=["trace_record_id", CURATOR_DEDUP_ID_STR], use_threads=False)
    if data.get_total_buffer_size() + mapping.get_total_buffer_size() > spec["budget_bytes"]:
        raise ContractError("Staged MinHash input and mapping exceed the host byte budget")
    return data, mapping, time.perf_counter() - started


def _projections(tasks, prefetch):
    """Keep at most one read ahead. Exiting the iterator drains any reader before propagating failure."""
    with ThreadPoolExecutor(max_workers=1) if prefetch else nullcontext() as reader:
        pending = reader.submit(_load, tasks[0]) if reader else None
        for i, task in enumerate(tasks):
            start = time.perf_counter()
            data, mapping, decoded_s = pending.result() if reader else _load(task)
            wait_s = time.perf_counter() - start
            if reader and i + 1 < len(tasks):
                pending = reader.submit(_load, tasks[i + 1])
            yield task, data, mapping, decoded_s, wait_s


class _SplitSignatures:
    """Bound allocation retries and retain one result per original task."""

    def signatures_for(self, frames: list, retries: int = 0) -> Iterator[tuple]:
        import cudf

        max_retries = 2

        # Retry allocation failures before writing any signature. The
        # indivisible unit is one original logical input mapping.
        try:
            frame = frames[0] if len(frames) == 1 else cudf.concat(frames, ignore_index=True)
            signatures = self.hash_frame(frame)
        except MemoryError:
            if len(frames) == 1 or retries >= max_retries:
                raise
        else:
            yield signatures, len(frames), retries
            return
        middle = len(frames) // 2
        yield from self.signatures_for(frames[:middle], retries + 1)
        yield from self.signatures_for(frames[middle:], retries + 1)

    def emit_group(self, group: list, results: list) -> None:
        if not group:
            return
        frames = [item[1] for item in group]
        first = 0
        for signatures, count, retries in self.signatures_for(frames):
            entries = group[first : first + count]
            first += count
            group_id = digest([task.task_id for task, _, _ in entries])
            if sum(len(item[1]) for item in entries) != len(signatures):
                raise ContractError("Native signatures changed the size of a work group")
            offset = 0
            for task, original, metrics in entries:
                finish = offset + len(original)
                output = self.write_signatures(task, signatures.iloc[offset:finish])
                output._metadata["minhash_input_metrics"] = {
                    **metrics,
                    "combined_tasks": count,
                    "allocation_retries": retries,
                    "work_group_id": group_id,
                }
                results.append(output)
                offset = finish
            del signatures
        group.clear()


def staged_minhash(mode, batch_bytes, task_window, kwargs):
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage
    from nemo_curator.stages.resources import Resources

    from curator_pretrain.stages.s02_curation.native_inputs import align_occurrences

    class StagedMinHash(_SplitSignatures, MinHashStage):
        def process_batch(self, tasks):
            import cudf

            if not tasks:
                return []
            group = []
            byte_count = 0
            results = []

            projections = _projections(tasks, mode == "prefetch")
            try:
                for task, data, mapping, read_s, wait_s in projections:
                    spec = task._metadata["native_occurrence_mapping"]
                    if group and byte_count + data.nbytes + mapping.nbytes > batch_bytes:
                        self.emit_group(group, results)
                        byte_count = 0
                    frame = align_occurrences(
                        cudf.DataFrame.from_arrow(data), cudf.DataFrame.from_arrow(mapping), spec
                    )
                    size = int(frame.memory_usage(deep=True).sum())
                    if group and byte_count + size > batch_bytes:
                        self.emit_group(group, results)
                        byte_count = 0
                    group.append(
                        (
                            task,
                            frame,
                            {"decoded_bytes": data.nbytes + mapping.nbytes, "read_s": read_s, "wait_s": wait_s},
                        )
                    )
                    byte_count += size
                    if byte_count >= batch_bytes:
                        self.emit_group(group, results)
                        byte_count = 0
                self.emit_group(group, results)
            finally:
                projections.close()
            return results

    stage = StagedMinHash(**kwargs)
    stage.batch_size = task_window
    stage.resources = Resources(cpus=2, gpus=1)
    return stage
