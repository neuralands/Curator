# SPDX-License-Identifier: Apache-2.0
"""Product Global initial verification. The original verifier owns every decision and comparison."""

from __future__ import annotations

import multiprocessing as mp
import os
import sys
import tempfile
import threading
import time
from collections import Counter, OrderedDict, deque
from concurrent.futures import ProcessPoolExecutor
from itertools import groupby
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, NamedTuple

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.streaming.material import same, view
from curator_pretrain.streaming.verification import DECISION, PAIR, verify

if TYPE_CHECKING:
    from collections.abc import Iterator

    from duckdb import DuckDBPyConnection

    from curator_pretrain.streaming.ledger import Ledger
    from curator_pretrain.streaming.source import Source

MiB = 1 << 20
_MAX_PROJECTIONS = 8192
_MIN_WORKERS = 2
_FIELDS = ("trace_record_id", "id", "text", "source_payload_json")
_SELECT = "SELECT rid,version,source,domain,block,pos,exempt,cluster,numeric_id,blocked,guard FROM verification_input"
# One pool belongs to the Global driver. Never reserve a full pool for each actor or domain.
_driver = threading.Lock()


class _Projection:
    """An invocation-local bounded LRU. No key or data survive a run or a reader change."""

    def __init__(self, readers: dict[str, Source], limit: int, counters: Counter) -> None:
        self.readers, self.limit, self.info = readers, limit, counters
        self.blocks = OrderedDict()
        self.held = 0

    def fetch(self, row: dict) -> dict:
        sid, block = row["source"], row["block"]
        reader = self.readers[sid]
        key = (id(reader), sid, block)
        if key in self.blocks:
            self.blocks.move_to_end(key)
            rows, _ = self.blocks[key]
            self.info["reused_rows"] += 1
        else:
            start = time.perf_counter()
            rows = reader.recover(block)[0]
            self.info["recover_s"] += time.perf_counter() - start
            self.info["recovered_blocks"] += 1
            # The frozen reader holds two immutable Arrow tables. Other readers
            # keep their native cache unless the retained projection is measurable.
            tables = [getattr(rows, k, None) for k in ("table", "fields")]
            charge = self.limit + 1
            if all(isinstance(t, pa.Table) for t in tables):
                charge = 1024 + sum(t.get_total_buffer_size() for t in tables)
            if charge <= self.limit:
                while self.blocks and (self.held + charge > self.limit or len(self.blocks) >= _MAX_PROJECTIONS):
                    self.held -= self.blocks.popitem(last=False)[1][1]
                    self.info["evictions"] += 1
                self.blocks[key] = rows, charge
                self.held += charge
                self.info["peak_cache_bytes"] = max(self.held, self.info["peak_cache_bytes"])
        doc = rows[row["pos"]]
        if (doc["trace_record_id"], doc["id"]) != (row["rid"], row["version"]):
            msg = "Stale verification payload"
            raise ContractError(msg)
        return {k: doc.get(k) for k in _FIELDS}


class _Reader:
    def __init__(self, sid: str, payload: dict | None, visits: list, original: Source | None = None) -> None:
        self.sid, self.payload, self.visits = sid, payload, visits
        self.original = original

    def recover(self, block: str) -> tuple | list:
        key = self.sid, block
        if not self.visits:
            self.visits.append(key)
            self.visits.append(key)
        self.visits[-1] = key
        if self.original is not None:
            return self.original.recover(block)
        return (self.payload[key],)


class _BatchLog:
    def __init__(self, config: dict, batch: int) -> None:
        self.run = SimpleNamespace(config=config)
        self.settings = {"max_rows": batch}
        self.receipt = None

    def event(self, name: str, **values) -> None:
        if name != "direct_fuzzy_verification" or values["final"] or self.receipt is not None:
            msg = "Unexpected verifier receipt"
            raise ContractError(msg)
        self.receipt = values


def _init() -> None:
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    from threadpoolctl import threadpool_limits

    threadpool_limits(1)


class _Result(NamedTuple):
    stats: dict
    visits: list
    wall_s: float
    cpu_s: float
    maxrss_kib: int
    verify_s: float
    pid: int


def _work(
    options: tuple[dict, int],
    table: pa.Table,
    payload: dict | None,
    directory: str,
    direct: dict[str, Source] | None = None,
) -> _Result:
    """Original verify(), including all policies, SQL, pair/byte limits and coverage checks."""
    import resource

    import duckdb

    start, cpu = time.perf_counter(), time.process_time()
    config, batch = options
    visits = []
    readers = (
        {s: _Reader(s, None, visits, r) for s, r in direct.items()}
        if direct is not None
        else {s: _Reader(s, payload, visits) for s, _ in payload}
    )
    sink = _BatchLog(config, batch)
    folder = Path(directory)
    with duckdb.connect(
        config={
            "threads": 1,
            "memory_limit": "160MB",
            "temp_directory": str(folder / "db"),
            "max_temp_directory_size": "512MB",
        }
    ) as db:
        db.register("verification_input", table)
        a = time.perf_counter()
        result = verify(sink, db, readers, folder)
        verify_s = time.perf_counter() - a
    if (
        sink.receipt is None
        or result != sink.receipt["stats"]
        or sink.receipt["policy"] != digest(config["domain_hooks"])
    ):
        msg = "Unbound verifier response"
        raise ContractError(msg)
    return _Result(
        result,
        visits,
        time.perf_counter() - start,
        time.process_time() - cpu,
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        verify_s,
        os.getpid(),
    )


class _Output:
    """Append only in request order and retain the original Parquet row group size."""

    def __init__(self, path: str, writer: pq.ParquetWriter, schema: pa.Schema, batch: int) -> None:
        self.path, self.writer, self.schema, self.batch = path, writer, schema, batch
        self.parts, self.rows = [], 0

    def add(self, folder: Path) -> None:
        with pq.ParquetFile(folder / self.path) as file:
            if not file.schema_arrow.equals(self.schema):
                msg = "Verifier output schema changed"
                raise ContractError(msg)
            for chunk in file.iter_batches(batch_size=self.batch, use_threads=False):
                piece = chunk
                while len(piece):
                    n = min(len(piece), self.batch - self.rows)
                    self.parts.append(piece.slice(0, n))
                    piece = piece.slice(n)
                    self.rows += n
                    if self.rows == self.batch:
                        self.flush()

    def flush(self) -> None:
        if self.parts:
            self.writer.write_table(pa.Table.from_batches(self.parts, schema=self.schema).combine_chunks())
            self.parts.clear()
            self.rows = 0


def verify_initial(log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path, domain: str) -> dict:
    """Select the pool only for initial Global verification. Final rechecks use the original caller."""
    if domain == "global" and os.environ.get("CURATOR_P0_FUZZY_POOL") == "1" and _enabled(log):
        return verify_global(log, db, readers, folder)
    return verify(log, db, readers, folder)


def _enabled(log: Ledger) -> bool:
    config = log.run.config
    return (
        config.get("pipeline_mode") == "product"
        and config["evaluation"]["mode"] == "diagnostic"
        and config["automation"]["cache_mode"] == "off"
        and not log.run.resuming
        and log.settings["audit_mode"] != "off"
        and config.get("candidate_backend") == "duckdb"
    )


def _capacity(log: Ledger) -> tuple[int, int]:
    opt = log.settings
    cpus = min(
        opt["ray_cpus"], len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    )
    cap = Path("/sys/fs/cgroup/cpu.max")
    if cap.exists():
        quota, period = cap.read_text().split()
        if quota != "max":
            cpus = min(cpus, int(quota) // int(period))
    # Reserve the originally admitted host windows and one CPU for the producer.
    room = log.global_fuzzy_headroom
    cache = min(opt["memory_bytes"] // 2, 2048 * MiB, room // 4)
    workers = min(
        6,
        cpus - opt["gpu_workers"] - opt["reducer_workers"] - 1,
        (opt["open_files"] - 4) // 3,
        opt["ready_batches"],
        (room - cache - opt["ready_bytes"]) // (1024 * MiB),
    )
    return max(0, workers), cache


def _ordered(db: DuckDBPyConnection, batch: int) -> Iterator[list[dict]]:
    sql = _SELECT + " ORDER BY cluster NULLS LAST,numeric_id"
    batches = db.sql(sql).fetch_record_batch(batch)
    # groupby across Arrow boundaries. NULLs are independent singleton records.
    for cluster, group in groupby((r for part in batches for r in part.to_pylist()), key=lambda r: r["cluster"]):
        if cluster is None:
            for row in group:
                yield [row]
        else:
            yield list(group)


def _project_group(group: list[dict], limits: dict, projection: _Projection, budget: int) -> tuple[list, int, bool]:
    new, charge, body = [], 0, 0
    # A component that could hit a pair budget follows the lazy serial path.
    direct = len(group) * (len(group) - 1) // 2 > limits["pairs"]
    for row in group:
        if direct or row["blocked"] or row["cluster"] is None:
            continue
        doc = projection.fetch(row)
        if not all(v is None or isinstance(v, str) for v in doc.values()):
            direct = True
            break
        body += len(doc["text"].encode("utf-8"))
        charge += 1024 + sum(sys.getsizeof(v) for v in doc.values())
        if body > limits["component_bytes"] or charge > budget:
            direct = True
            break
        new.append(((row["source"], row["block"]), row["pos"], doc))
    charge += len(group) * 1536
    return new, charge, direct


def _chunks(
    db: DuckDBPyConnection, batch: int, limits: dict, projection: _Projection, budget: int
) -> Iterator[tuple[list, dict | None, int]]:
    pending, payload, size = [], {}, 0
    for group in _ordered(db, batch):
        new, charge, direct = _project_group(group, limits, projection, budget)
        if pending and (direct or size + charge > budget or len(pending) + len(group) > batch):
            yield pending, payload, size
            pending, payload, size = [], {}, 0
        if direct or charge > budget:
            yield group, None, 0
            continue
        for key, pos, doc in new:
            if pos in payload.setdefault(key, {}):
                msg = "Repeated Fuzzy location"
                raise ContractError(msg)
            payload[key][pos] = doc
        pending.extend(group)
        size += charge
    if pending:
        yield pending, payload, size


class _OrderedResults:
    """Consume worker responses in input order, including synchronous fallback work."""

    def __init__(self, sinks: list[_Output], info: Counter, stats: Counter) -> None:
        self.sinks, self.info, self.stats = sinks, info, stats
        self.pending = deque()
        self.previous = None
        self.pids = set()

    def collect(self) -> None:
        item, directory = self.pending.popleft()
        start = time.perf_counter()
        result = item if isinstance(item, _Result) else item.result()
        self.info["wait_s"] += time.perf_counter() - start
        if not isinstance(item, _Result):
            self.info["child_cpu_s"] += result.cpu_s
            self.info["child_verify_s"] += result.verify_s
            self.info["child_wall_s"] += result.wall_s
            self.info["child_maxrss_kib"] = max(self.info["child_maxrss_kib"], result.maxrss_kib)
            self.pids.add(result.pid)
        if result.visits:
            # Adjacent tasks can share a block. Count it once as in the serial reader.
            if self.previous == result.visits[0]:
                result.stats["decoded_blocks"] -= 1
            self.previous = result.visits[-1]
        self.stats.update(result.stats)
        start = time.perf_counter()
        for sink in self.sinks:
            sink.add(Path(directory.name))
        directory.cleanup()
        self.info["merge_s"] += time.perf_counter() - start


def _run(
    log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path, capacity: tuple[int, int]
) -> dict:
    workers, cache = capacity
    start, cpu = time.perf_counter(), time.thread_time()
    opt = log.settings
    config = {k: log.run.config[k] for k in ("domain_hooks", "verification_limits")}
    limits = config["verification_limits"]
    batch = min(4096, opt["max_rows"])
    depth = min(workers + 1, opt["ready_batches"], opt["max_requests"])
    budget = min(16 * MiB, opt["ready_bytes"] // (8 * depth), opt["writer_bytes"] // depth)
    stats, info = Counter(), Counter()
    lookup = _Projection(readers, cache, info)
    schema = db.sql(_SELECT + " LIMIT 0").arrow().schema
    with (
        tempfile.TemporaryDirectory(dir=log.temp, prefix="verify-") as working,
        pq.ParquetWriter(folder / "pair-evidence.parquet", PAIR, compression="zstd") as pw,
        pq.ParquetWriter(folder / "verification.parquet", DECISION, compression="zstd") as dw,
        ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init) as pool,
    ):
        sinks = [
            _Output("pair-evidence.parquet", pw, PAIR, batch),
            _Output("verification.parquet", dw, DECISION, batch),
        ]

        results = _OrderedResults(sinks, info, stats)
        for rows, payload, charge in _chunks(db, batch, limits, lookup, budget):
            if len(results.pending) >= depth:
                results.collect()
            table = pa.Table.from_pylist(rows, schema=schema)
            directory = tempfile.TemporaryDirectory(dir=working)
            if payload is None:
                while results.pending:
                    results.collect()
                result = _work((config, batch), table, None, directory.name, readers)
                results.pending.append((result, directory))
                results.collect()
                info["serial_components"] += 1
            else:
                job = pool.submit(_work, (config, batch), table, payload, directory.name)
                results.pending.append((job, directory))
                info["tasks"] += 1
                info["payload_bytes"] += charge
                info["max_inflight"] = max(info["max_inflight"], len(results.pending))
        while results.pending:
            results.collect()
        for sink in sinks:
            sink.flush()
    view(db, "verified", [folder / "verification.parquet"])
    same(db, "verification_input", "verified")
    elapsed = time.perf_counter() - start
    info.update(
        {
            "workers": workers,
            "actual_workers": len(results.pids),
            "byte_limit": budget,
            "cache_limit": cache,
            "logical_blocks": stats["decoded_blocks"],
            "elapsed_s": elapsed,
            "parent_thread_s": time.thread_time() - cpu,
        }
    )
    log.event("p0_fuzzy_pool", **dict(info))
    log.event("direct_fuzzy_verification", final=False, stats=dict(stats), policy=digest(config["domain_hooks"]))
    return dict(stats)


def verify_global(log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path) -> dict:
    workers, cache = _capacity(log)
    if workers < _MIN_WORKERS or not _driver.acquire(blocking=False):
        return verify(log, db, readers, folder)
    try:
        limit = min(log.run.config["verification_limits"]["component_rows"], 4096)
        if db.sql(
            "SELECT 1 FROM verification_input WHERE cluster IS NOT NULL GROUP BY cluster HAVING count(*) > ? LIMIT 1",
            params=[int(limit)],
        ).fetchone():
            log.event("p0_fuzzy_fallback", reason="component_limit")
            return verify(log, db, readers, folder)
        return _run(log, db, readers, folder, (workers, cache))
    finally:
        _driver.release()
