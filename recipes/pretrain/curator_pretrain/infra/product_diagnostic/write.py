# SPDX-License-Identifier: Apache-2.0
"""Bounded process-parallel L2 writing; workers use the repository row and Parquet writer."""

import json
import multiprocessing as mp
import os
import shutil
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, nullcontext
from functools import partial

from curator_pretrain.core.artifacts import Snapshot
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_schedule import local_cpus
from curator_pretrain.streaming import publication
from curator_pretrain.streaming.material import directory, groups, view

from .body_cache import MAX_FRAME, cache_path, read_clean, read_table


class CachedRows:
    def __init__(self, rows):
        self.rows = rows

    def recover(self, block):
        return self.rows, None


class WorkerLog:
    def __init__(self, settings):
        self.settings = settings
        self.counters = Counter()

    def count(self, **values):
        self.counters.update(values)

    def access(self, *_args, **_kwargs):
        return nullcontext()


def _init():
    import pyarrow as pa
    from threadpoolctl import threadpool_limits

    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    threadpool_limits(1)


def _write_group(folder, settings, app, cache, refs, parents, batches, pins):
    folder.mkdir()
    local = Snapshot(None, app, "private-worker", folder)
    log = WorkerLog(settings)
    from curator_pretrain.core.artifacts import table_from_rows

    from .column_writer import ColumnWriter, emit_block
    from .inventory import row_memory

    body = ColumnWriter(local, settings)

    class EvidenceWriter:
        def __init__(self):
            self.rows = {}
            self.count = 0
            self.bytes = 0

        def write(self, channel, source, row):
            self.rows.setdefault((channel, source), []).append(row)
            self.count += 1
            self.bytes += row_memory(row)
            if self.count >= 16384 or self.bytes >= 64 << 20:
                self.flush()

        def flush(self):
            for (channel, source), rows in self.rows.items():
                body.write(channel, source, table_from_rows(rows))
            self.rows.clear()
            self.count = 0
            self.bytes = 0

    evidence = EvidenceWriter()
    fallback = None
    fallback_folder = folder / ".json-fallback"
    missing = []

    class RoutingWriter:
        def write(self, channel, source, row):
            if channel in ("data", "rejected"):
                fallback.write(channel, source, row)
            else:
                evidence.write(channel, source, row)

    try:
        for block, entries in batches:
            pin = pins.get(block)
            if pin is None:
                missing.append((block, entries))
                continue
            if (
                pin.get("block") != block
                or pin.get("format") not in {"arrow", "json"}
                or pin.get("view") != "clean"
                or pin.get("projected_baseline")
            ):
                raise ContractError("Invalid private body cache receipt")
            if cache_path(cache, block, pin).is_symlink():
                raise ContractError("Private body cache file is a symlink")
            arrow = pin["format"] == "arrow"
            try:
                rows = read_table(cache, block, pin) if arrow else read_clean(cache, block, pin)
            except FileNotFoundError:
                missing.append((block, entries))
                continue
            if arrow:
                emit_block(block, entries, rows, refs, parents, evidence, body)
                log.count(l2_arrow_frames=1)
            else:
                if fallback is None:
                    fallback_folder.mkdir()
                    fallback_snapshot = Snapshot(None, app, "private-json-worker", fallback_folder)
                    fallback = publication.Writer(fallback_snapshot, log, size_of=row_memory)
                readers = {entries[0]["source"]: CachedRows(rows)}
                publication._emit_block(
                    block, entries, readers, partial(publication._append_row, RoutingWriter(), refs, parents)
                )
                log.count(l2_json_fallback_frames=1)
    finally:
        evidence.flush()
        body.close()
        if fallback is not None:
            fallback.close()
    if fallback is not None:
        for channel, count in fallback_snapshot.counts.items():
            target = folder / channel
            target.mkdir(exist_ok=True)
            for path in sorted((fallback_folder / channel).glob("*.parquet")):
                index = local._next_parts.get(channel, 0)
                dest = target / f"part-{index:06d}.parquet"
                if dest.exists():
                    raise ContractError("Duplicate mixed cache output shard")
                from curator_pretrain.infra.sealed_files import _identity

                previous = fallback_snapshot._written_digests.get(path)
                good = previous and _identity(previous[0]) == _identity(path.stat())
                path.rename(dest)
                local._next_parts[channel] = index + 1
                if good:
                    local._written_digests[dest] = (dest.stat(), previous[1])
            local.counts[channel] = local.counts.get(channel, 0) + count
        shutil.rmtree(fallback_folder)
    return folder, local.counts, dict(log.counters), local._written_digests, missing


def _groups(db, query, maximum_rows, target, pins):
    items, weight, rows = [], 0, 0
    for block, entries in groups(db, query, maximum_rows):
        size = pins[block]["clean_bytes"] if block in pins else 0
        if size > MAX_FRAME:
            raise ContractError("Unexpected cached frame size")
        if items and (weight + size > target or rows + len(entries) > 32768):
            yield items
            items, weight, rows = [], 0, 0
        items.append((block, entries))
        weight += size
        rows += len(entries)
    if items:
        yield items


def _adopt(snapshot, log, result, replay, adopted=None, evidence_roll=None):
    completed = []
    folder, counts, counters, digests, missing = result
    for channel, count in sorted(counts.items()):
        if evidence_roll is not None and channel in ("lineage", "decisions"):
            observed = 0
            import pyarrow as pa
            import pyarrow.parquet as pq

            for path in sorted((folder / channel).glob("*.parquet")):
                from curator_pretrain.core.artifacts import file_sha256

                proof = digests[path][1]
                if file_sha256(path) != proof:
                    raise ContractError("Private narrow evidence changed before assembly")
                with pq.ParquetFile(path) as file:
                    for batch in file.iter_batches(batch_size=4096, use_threads=False):
                        observed += batch.num_rows
                        evidence_roll.write(channel, "", pa.Table.from_batches([batch]))
            if observed != count:
                raise ContractError("Narrow evidence group count changed")
            continue
        dest = snapshot.work / channel
        dest.mkdir(exist_ok=True)
        for path in sorted((folder / channel).glob("*.parquet")):
            index = snapshot._next_parts.get(channel, 0)
            target = dest / f"part-{index:06d}.parquet"
            if target.exists():
                raise ContractError("Duplicate shard adoption")
            from curator_pretrain.infra.sealed_files import _identity

            previous = digests.get(path)
            good = previous and _identity(previous[0]) == _identity(path.stat())
            path.rename(target)
            if good:
                snapshot._written_digests[target] = (target.stat(), previous[1])
            completed.append(target)
            snapshot._next_parts[channel] = index + 1
        snapshot.counts[channel] = snapshot.counts.get(channel, 0) + count
    for block, entries in missing:
        replay(block, entries)
    log.count(**counters, l2_replayed_cache_misses=len(missing))
    shutil.rmtree(folder)
    if adopted is not None:
        adopted(completed)


def write(
    log, snapshot, readers, ranges, logical, decisions, staged, *, cache=None, workers=11, pool=None, adopted=None
):
    import pyarrow as pa
    import pyarrow.parquet as pq

    if staged:
        return publication._write(log, snapshot, readers, ranges, logical, decisions, staged)
    settings = log.settings
    workers = min(workers, max(1, local_cpus() - 1), settings["open_files"] // 8)
    if workers < 2:
        return publication._write(log, snapshot, readers, ranges, logical, decisions, staged)
    # Per-worker writer budget is retained. The group byte cap bounds queued task descriptors;
    # each worker recovers a single frame at a time and owns its private output snapshot.
    pins = getattr(log, "l2_clean_pins", {})
    if not pins or cache is None:
        return publication._write(log, snapshot, readers, ranges, logical, decisions, staged)
    if workers * (settings["writer_bytes"] + 4 * MAX_FRAME) > settings["host_budget_bytes"]:
        raise ContractError("Insufficient bounded host budget for L2 workers")
    refs = {sid: reader.ref for sid, reader in readers.items()}
    parents = {log.run.store.verify(ref)["metadata"]["proof"]["source"]: ref for ref in logical}
    base = directory(log.run, decisions)
    stage = snapshot.work / ".staging"
    stage.mkdir(mode=0o700)
    # The replay writer owns a separate snapshot while the coordinator adopts cached shards.
    replayed = Snapshot(None, snapshot.application, "private-cache-miss", stage / "replayed")
    with closing(publication.Writer(replayed, log)) as replay_writer, log.sql() as db:
        view(db, "decided", [base / "decisions.parquet"])
        view(db, "local_excluded", [base / "locals.parquet"])
        view(db, "raw_keys", [directory(log.run, ref) / "clean.parquet" for ref in ranges])

        def replay(block, entries):
            # The native block emitter recovers and checks this frame without opening another SQL connection.
            replayed.work.mkdir(exist_ok=True)
            publication._emit_block(
                block, entries, readers, partial(publication._append_row, replay_writer, refs, parents)
            )

        db.execute("CREATE VIEW early_data AS SELECT rid,version FROM decided WHERE false")
        pending = deque()
        count = 0
        from .column_writer import ColumnWriter

        evidence_roll = ColumnWriter(snapshot, settings, adopted=adopted)
        with (
            nullcontext(pool)
            if pool is not None
            else ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init)
        ) as pool:
            # Size groups for balancing, retaining the original per-worker frame and writer caps.
            group_count = (3 * workers + 1) // 2
            target = min(
                10 << 30,
                max(1 << 30, (sum(pin["clean_bytes"] for pin in pins.values()) + group_count - 1) // group_count),
            )
            log.event("p0_l2_group_budget", workers=workers, target_bytes=target, max_pending=workers + 2)
            for batch in _groups(db, publication._FINAL_QUERY, settings["max_rows"], target, pins):
                if len(pending) == workers + 2:
                    _adopt(snapshot, log, pending.popleft().result(), replay, adopted, evidence_roll)
                pending.append(
                    pool.submit(
                        _write_group,
                        stage / f"{count:08d}",
                        settings,
                        snapshot.application,
                        cache,
                        refs,
                        parents,
                        batch,
                        {block: pins[block] for block, _ in batch if block in pins},
                    )
                )
                count += 1
            while pending:
                _adopt(snapshot, log, pending.popleft().result(), replay, adopted, evidence_roll)
        evidence_roll.close()
    if replayed.counts:
        _adopt(snapshot, log, (replayed.work, replayed.counts, {}, replayed._written_digests, []), replay, adopted)
    stage.rmdir()
    log.count(l2_parallel_groups=count, l2_parallel_workers=workers)
    # Raw rule-rejected rows retain the original writer and source provenance.
    writer = publication.Writer(snapshot, log)
    append = partial(publication._append_row, writer, refs, parents)
    try:
        for ref in ranges:
            with pq.ParquetFile(directory(log.run, ref) / "rejected.parquet") as file:
                for batch in log.run.store.iter_batches(file):
                    for rejection in batch.to_pylist():
                        append(json.loads(rejection["payload"]), "exclude", rejection["reason"], {})
    finally:
        writer.close()
    if "data" not in snapshot.counts:
        snapshot.write_rows("data", [])
    for channel, field in (("lineage", "output_record_id"), ("decisions", "trace_record_id")):
        if channel not in snapshot.counts:
            with snapshot._partition_output(channel) as (_, writer):
                pq.write_table(pa.table({field: pa.array([], pa.string())}), writer)
            snapshot.counts[channel] = 0
