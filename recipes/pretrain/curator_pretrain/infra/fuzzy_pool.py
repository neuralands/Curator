# SPDX-License-Identifier: Apache-2.0
"""Product Global verification. The original verifier owns every decision and comparison."""

from __future__ import annotations

import hashlib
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
from typing import TYPE_CHECKING, NamedTuple, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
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


class _Rows(Protocol):
    def __getitem__(self, pos: int, /) -> dict: ...


def _compact(rows: _Rows, limit: int) -> tuple[_Rows, int] | None:
    """Charge retained Arrow buffers or just the four scalar fields consumed by verify()."""
    tables = [getattr(rows, k, None) for k in ("table", "fields")]
    if all(isinstance(t, pa.Table) for t in tables):
        charge = 1024 + sum(t.get_total_buffer_size() for t in tables)
        return (rows, charge) if charge <= limit else None
    if not isinstance(rows, list) or not rows:
        return None
    # Product recovers a JSON list. Do not retain whole decoded records, nested
    # objects or the second (DF) view. Strings are shared, with conservative charging.
    projected = []
    charge = 1024
    for row in rows:
        if not isinstance(row, dict):
            return None
        record = {k: row.get(k) for k in _FIELDS}
        if not all(v is None or isinstance(v, str) for v in record.values()):
            return None
        projected.append(record)
        charge += sys.getsizeof(record) + sum(sys.getsizeof(v) for v in record.values())
        if charge + sys.getsizeof(projected) > limit:
            return None
    return projected, charge + sys.getsizeof(projected)


class _Projection:
    """An invocation-local bounded LRU. No key or data survive a run or a reader change."""

    def __init__(self, readers: dict[str, Source], limit: int, counters: Counter) -> None:
        self.readers, self.limit, self.info = readers, limit, counters
        self.blocks = OrderedDict()
        self.held = 0
        self.current = None

    def read(self, sid: str, block: str) -> _Rows:
        reader = self.readers[sid]
        key = (id(reader), sid, block)
        if self.current is not None and self.current[0] == key:
            self.info["last_block_hits"] += 1
            return self.current[1]
        self.current = None
        if key in self.blocks:
            self.blocks.move_to_end(key)
            self.info["reused_rows"] += 1
            return self.blocks[key][0]
        start = time.perf_counter()
        rows = reader.recover(block)[0]
        self.info["recover_s"] += time.perf_counter() - start
        self.info["recovered_blocks"] += 1
        retained = _compact(rows, self.limit)
        if retained is None:
            # Match the serial verifier's single active block. Release it before
            # decoding the next block, even when no extra LRU space is available.
            self.current = key, rows
            self.info["uncached_blocks"] += 1
            return rows
        rows, charge = retained
        while self.blocks and (self.held + charge > self.limit or len(self.blocks) >= _MAX_PROJECTIONS):
            self.held -= self.blocks.popitem(last=False)[1][1]
            self.info["evictions"] += 1
        self.blocks[key] = rows, charge
        self.held += charge
        self.info["peak_cache_bytes"] = max(self.held, self.info["peak_cache_bytes"])
        return rows

    def fetch(self, row: dict) -> dict:
        rows = self.read(row["source"], row["block"])
        doc = rows[row["pos"]]
        if (doc["trace_record_id"], doc["id"]) != (row["rid"], row["version"]):
            msg = "Stale verification payload"
            raise ContractError(msg)
        return {k: doc.get(k) for k in _FIELDS}


class _Reader:
    def __init__(self, sid: str, payload: dict | None, visits: list, original: _Projection | None = None) -> None:
        self.sid, self.payload, self.visits = sid, payload, visits
        self.original = original

    def recover(self, block: str) -> tuple | list:
        key = self.sid, block
        if not self.visits:
            self.visits.append(key)
            self.visits.append(key)
        self.visits[-1] = key
        if self.original is not None:
            return (self.original.read(self.sid, block),)
        return (self.payload[key],)


class _BatchLog:
    def __init__(self, config: dict, batch: int, final: bool = False) -> None:
        self.final = final
        self.run = SimpleNamespace(config=config)
        self.settings = {"max_rows": batch}
        self.receipt = None

    def event(self, name: str, **values) -> None:
        if name != "direct_fuzzy_verification" or values["final"] != self.final or self.receipt is not None:
            msg = "Unexpected verifier receipt"
            raise ContractError(msg)
        self.receipt = values


def _init() -> None:
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    from threadpoolctl import threadpool_limits

    threadpool_limits(1)


class _Receipt(NamedTuple):
    batch_id: str
    name: str
    rows: int
    sha256: str


def _receipt(folder: Path, name: str) -> _Receipt:
    path = folder / name
    return _Receipt(folder.name, name, pq.read_metadata(path).num_rows, file_sha256(path))


class _Result(NamedTuple):
    stats: dict
    visits: list
    wall_s: float
    cpu_s: float
    maxrss_kib: int
    verify_s: float
    pid: int
    receipts: tuple[_Receipt, _Receipt]


def _work(
    options: tuple[dict, int],
    table: pa.Table,
    payload: dict | None,
    directory: str,
    direct: _Projection | None = None,
    final: bool = False,
) -> _Result:
    """Original verify(), including all policies, SQL, pair/byte limits and coverage checks."""
    import resource

    import duckdb

    start, cpu = time.perf_counter(), time.process_time()
    config, batch = options
    visits = []
    readers = (
        {s: _Reader(s, None, visits, direct) for s in direct.readers}
        if direct is not None
        else {s: _Reader(s, payload, visits) for s, _ in payload}
    )
    sink = _BatchLog(config, batch, final)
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
        result = verify(sink, db, readers, folder, final=final)
        verify_s = time.perf_counter() - a
    if (
        sink.receipt is None
        or result != sink.receipt["stats"]
        or sink.receipt["policy"] != digest(config["domain_hooks"])
    ):
        msg = "Unbound verifier response"
        raise ContractError(msg)
    prefix = "final-" if final else ""
    pairs = _receipt(folder, prefix + "pair-evidence.parquet")
    decisions = _receipt(folder, prefix + "verification.parquet")
    if decisions.rows != table.num_rows:
        msg = "Incomplete Fuzzy worker decisions"
        raise ContractError(msg)
    return _Result(
        result,
        visits,
        time.perf_counter() - start,
        time.process_time() - cpu,
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        verify_s,
        os.getpid(),
        (pairs, decisions),
    )


class _Output:
    """Append only in request order and retain the original Parquet row group size."""

    def __init__(self, path: str, writer: pq.ParquetWriter, schema: pa.Schema, batch: int) -> None:
        self.path, self.writer, self.schema, self.batch = path, writer, schema, batch
        self.parts, self.rows = [], 0
        self.accepted = 0

    def add(self, folder: Path, receipt: _Receipt) -> None:
        path = folder / self.path
        if receipt.batch_id != folder.name or receipt.name != self.path or path.is_symlink():
            msg = "Misrouted Fuzzy worker receipt"
            raise ContractError(msg)
        with path.open("rb") as stream:
            stamp = os.fstat(stream.fileno())
            if hashlib.file_digest(stream, "sha256").hexdigest() != receipt.sha256:
                msg = "Fuzzy worker output changed before merge"
                raise ContractError(msg)
            stream.seek(0)
            with pq.ParquetFile(stream) as file:
                if file.metadata.num_rows != receipt.rows:
                    msg = "Incomplete Fuzzy worker output"
                    raise ContractError(msg)
                count = self._append(file)
            final = os.fstat(stream.fileno())
            if count != receipt.rows or stamp.st_ctime_ns != final.st_ctime_ns or stamp.st_size != final.st_size:
                msg = "Fuzzy worker output changed during merge"
                raise ContractError(msg)
            self.accepted += count

    def _append(self, file: pq.ParquetFile) -> int:
        count = 0
        if not file.schema_arrow.equals(self.schema):
            msg = "Verifier output schema changed"
            raise ContractError(msg)
        for chunk in file.iter_batches(batch_size=self.batch, use_threads=False):
            count += len(chunk)
            piece = chunk
            while len(piece):
                n = min(len(piece), self.batch - self.rows)
                self.parts.append(piece.slice(0, n))
                piece = piece.slice(n)
                self.rows += n
                if self.rows == self.batch:
                    self.flush()
        return count

    def flush(self) -> None:
        if self.parts:
            self.writer.write_table(pa.Table.from_batches(self.parts, schema=self.schema).combine_chunks())
            self.parts.clear()
            self.rows = 0


def verify_initial(log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path, domain: str) -> dict:
    """Select the pool only for initial Global verification. Final rechecks use the original caller."""
    schedule = getattr(log, "schedule_plan", None)
    if domain == "global" and schedule and schedule.feed_workers:
        from curator_pretrain.infra.product_diagnostic.projections import projected_readers

        readers = projected_readers(log, readers)
    if domain == "global" and (os.environ.get("CURATOR_P0_FUZZY_POOL") == "1" or (schedule and schedule.request.fuzzy_pool)):
        if _enabled(log):
            return verify_global(log, db, readers, folder)
        log.event(
            "p0_fuzzy_fallback",
            reason="ineligible",
            cache_mode=log.run.config.get("automation", {}).get("cache_mode"),
            resuming=log.run.resuming,
            gpu_workers=log.settings["gpu_workers"],
        )
    return verify(log, db, readers, folder)


def _enabled(log: Ledger) -> bool:
    config = log.run.config
    from curator_pretrain.infra.cudf_partitions import enabled

    devices = getattr(getattr(log.run, "native_session", None), "_devices", None)
    parallel = enabled(log, "df") or enabled(log, "vote")
    gpu_count = log.settings["gpu_workers"]
    supported = gpu_count == devices == 1 or (parallel and isinstance(devices, int) and 1 <= gpu_count <= devices)
    return (
        config.get("pipeline_mode") == "product"
        and config["evaluation"]["mode"] == "diagnostic"
        and config["automation"]["cache_mode"] == "off"
        and not log.run.resuming
        and supported
        and log.settings["audit_mode"] != "off"
        and config.get("candidate_backend") == "duckdb"
    )


def _limits(log: Ledger, *, final: bool = False) -> tuple[dict[str, int], int]:
    opt = log.settings
    cpus = min(
        opt["ray_cpus"],
        log.global_fuzzy_cpus,
        len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1,
    )
    cap = Path("/sys/fs/cgroup/cpu.max")
    if cap.exists():
        quota, period = cap.read_text().split()
        if quota != "max":
            cpus = min(cpus, int(quota) // int(period))
    # Reserve the originally admitted host windows and one CPU for the producer.
    room = log.global_fuzzy_headroom
    late = getattr(log, "p0_feed_drained", False)
    cache = min(opt["memory_bytes"] // 2, (4096 if late else 2048) * MiB, room // 4)
    wider = os.environ.get("CURATOR_P0_SIGN_PARALLEL") == "1"
    # Final verification starts only after all three branches and scope votes.
    # Keep one coordinator and one spare CPU in that phase.
    reserve = (1 if final else 2) if wider and late else (2 if wider and final else opt["reducer_workers"] + 1)
    limits = {
        "pool": (10 if final and late else 9) if wider else 6,
        "cpu": cpus - opt["gpu_workers"] - reserve,
        "files": (opt["open_files"] - 4) // 3,
        "inflight": min(opt["ready_batches"], opt["max_requests"]),
        "memory": (room - cache - opt["ready_bytes"]) // (1024 * MiB),
    }
    return limits, cache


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
        for sink, receipt in zip(self.sinks, result.receipts, strict=True):
            sink.add(Path(directory.name), receipt)
        directory.cleanup()
        self.info["merge_s"] += time.perf_counter() - start


def _run(
    log: Ledger,
    db: DuckDBPyConnection,
    readers: dict[str, Source],
    folder: Path,
    capacity: tuple[int, int],
    *,
    final: bool = False,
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
    prefix = "final-" if final else ""
    with (
        tempfile.TemporaryDirectory(dir=log.temp, prefix="verify-") as working,
        pq.ParquetWriter(folder / (prefix + "pair-evidence.parquet"), PAIR, compression="zstd") as pw,
        pq.ParquetWriter(folder / (prefix + "verification.parquet"), DECISION, compression="zstd") as dw,
        ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init) as pool,
    ):
        sinks = [
            _Output(prefix + "pair-evidence.parquet", pw, PAIR, batch),
            _Output(prefix + "verification.parquet", dw, DECISION, batch),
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
                result = _work((config, batch), table, None, directory.name, lookup, final)
                results.pending.append((result, directory))
                results.collect()
                info["serial_components"] += 1
            else:
                job = pool.submit(_work, (config, batch), table, payload, directory.name, None, final)
                results.pending.append((job, directory))
                info["tasks"] += 1
                info["payload_bytes"] += charge
                info["max_inflight"] = max(info["max_inflight"], len(results.pending))
        while results.pending:
            results.collect()
        for sink in sinks:
            sink.flush()
    for sink in sinks:
        if pq.read_metadata(folder / sink.path).num_rows != sink.accepted:
            msg = "Incomplete merged Fuzzy output"
            raise ContractError(msg)
    info.update(pair_rows=sinks[0].accepted, decision_rows=sinks[1].accepted)
    view(db, "verified", [folder / (prefix + "verification.parquet")])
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
    log.event("p0_fuzzy_pool", final=final, **dict(info))
    log.event("direct_fuzzy_verification", final=final, stats=dict(stats), policy=digest(config["domain_hooks"]))
    return dict(stats)


def verify_global(
    log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path, *, final: bool = False
) -> dict:
    limits, cache = _limits(log, final=final)
    workers = max(0, min(limits.values()))
    if workers < _MIN_WORKERS:
        log.event("p0_fuzzy_fallback", reason="capacity", limits=limits, headroom=log.global_fuzzy_headroom)
        return verify(log, db, readers, folder, final=final)
    if not _driver.acquire(blocking=False):
        log.event("p0_fuzzy_fallback", reason="busy")
        return verify(log, db, readers, folder, final=final)
    try:
        limit = min(log.run.config["verification_limits"]["component_rows"], 4096)
        if db.sql(
            "SELECT 1 FROM verification_input WHERE cluster IS NOT NULL GROUP BY cluster HAVING count(*) > ? LIMIT 1",
            params=[int(limit)],
        ).fetchone():
            log.event("p0_fuzzy_fallback", reason="component_limit")
            return verify(log, db, readers, folder, final=final)
        return _run(log, db, readers, folder, (workers, cache), final=final)
    finally:
        _driver.release()


def verify_final(log: Ledger, db: DuckDBPyConnection, readers: dict[str, Source], folder: Path) -> dict:
    schedule = getattr(log, "schedule_plan", None)
    if schedule and schedule.feed_workers:
        from curator_pretrain.infra.product_diagnostic.projections import projected_readers

        readers = projected_readers(log, readers)
    if (os.environ.get("CURATOR_P0_FUZZY_FINAL_POOL") == "1" or (schedule and schedule.request.fuzzy_pool)) and _enabled(log):
        return verify_global(log, db, readers, folder, final=True)
    return verify(log, db, readers, folder, final=True)
