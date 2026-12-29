# SPDX-License-Identifier: Apache-2.0
"""Bounded key partitions for Product relational GPU diagnostics."""

# All SQL fragments below are built from fixed internal operator projections,
# partition keys and integer execution budgets, never source text or user SQL.
# ruff: noqa: S608

from __future__ import annotations

import math
import os
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.candidate_backend import DF_ROWS, RESIDENT_ROWS
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.material import output, reject, same, view

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from duckdb import DuckDBPyConnection

    from curator_pretrain.streaming.ledger import Ledger

MIB = 1 << 20
MAX_FANOUT = 64
MAX_DEPTH = 8


def enabled(log: Ledger, operator: str) -> bool:
    """The real backend stays DuckDB, including the existing Fuzzy pool."""
    flag = {"df": "CURATOR_P0_CUDF_DF", "vote": "CURATOR_P0_CUDF_VOTE"}[operator]
    if os.getenv(flag) != "1":
        return False
    config = log.run.config
    return (
        config.get("pipeline_mode") == "product"
        and config["evaluation"]["mode"] == "diagnostic"
        and config["automation"]["cache_mode"] == "off"
        and config.get("candidate_backend") == "duckdb"
        and not log.run.resuming
        and log.settings["audit_mode"] != "off"
        and log.settings["gpu_workers"] >= 1
    )


@dataclass(frozen=True)
class Window:
    rows: int
    request_bytes: int
    return_bytes: int

    @classmethod
    def for_operator(cls, log: Ledger, op: str) -> Window:
        queue = log.candidate_devices
        # Leave room for futures from other branches and for more than one actor.
        response = min(
            32 * MIB,
            queue.result_limit // log.settings["gpu_workers"],
            queue.result_limit // (log.settings["reducer_workers"] * log.settings["ready_batches"]),
        )
        # Account for the producer's Arrow tables plus their serialized copies,
        # in addition to requests already admitted by the shared device queue.
        request = min(30 * MIB, queue.limit // (4 * log.settings["reducer_workers"]), response // 2)
        # Fixed-width DF tables are at most 24 bytes per row before Arrow framing.
        rows = (
            min(DF_ROWS, request // 64)
            if op != "vote"
            else min(RESIDENT_ROWS, log.settings["max_rows"], request // 1024)
        )
        if rows < 1:
            msg = "Insufficient GPU exchange capacity"
            raise ContractError(msg)
        return cls(rows, request, response)


@dataclass(frozen=True)
class Partition:
    key: tuple[int, ...]
    files: dict[str, list[Path]]
    rows: int
    queries: dict[str, str] | None = None
    fanouts: tuple[int, ...] = ()

    def bind(self, db: DuckDBPyConnection, prefix: str) -> None:
        if self.queries is not None:
            for name, sql in self.queries.items():
                db.sql(sql).create_view(prefix + name, replace=True)
        else:
            for name, paths in self.files.items():
                view(db, prefix + name, paths)

    def discard(self) -> None:
        # Empty-table schema files are shared by the other partitions. Only
        # files owned by this physical bucket can be discarded.
        for paths in self.files.values():
            for path in paths:
                if path.parent.name.startswith("gpu_bucket="):
                    path.unlink()


def _rows(paths: list[Path]) -> int:
    return sum(pq.read_metadata(path).num_rows for path in paths)


def _scatter(  # noqa: PLR0913
    log: Ledger,
    db: DuckDBPyConnection,
    root: Path,
    queries: dict[str, str],
    key_column: str,
    fanouts: tuple[int, ...],
) -> None:
    root.mkdir()
    buckets = fanouts[-1]
    if key_column == "rid":
        # Changing the second hash argument can just permute already fixed low bits.
        # Read the next mixed-radix digit instead. Even 64**MAX_DEPTH fits in UBIGINT.
        stride = math.prod(fanouts[:-1])
        bucket = f"(hash(rid,0) // {stride}::UBIGINT) % {buckets}"
    else:
        bucket = f"hash({key_column},{len(fanouts) - 1}) % {buckets}"
    for name, query in queries.items():
        # The partition function is purely physical. Equal logical keys always travel together.
        relation = db.sql(f"SELECT t.*,{bucket} AS gpu_bucket FROM ({query}) t")
        with log.access("cudf_scatter", reserve=1):
            relation.write_parquet(str(root / name), compression="zstd", partition_by=["gpu_bucket"])
        log.count(cudf_scatter_bytes=sum(p.stat().st_size for p in (root / name).rglob("*.parquet")))


def _children(
    root: Path, empty: dict[str, Path], primary: str, parent_key: tuple[int, ...], fanouts: tuple[int, ...]
) -> Iterator[Partition]:
    for part in sorted((root / primary).glob("gpu_bucket=*")):
        files = {}
        for name, zero in empty.items():
            files[name] = sorted((root / name / part.name).glob("*.parquet")) or [zero]
        yield Partition((*parent_key, int(part.name.split("=")[1])), files, _rows(files[primary]), fanouts=fanouts)


def _leaves(  # noqa: PLR0913
    log: Ledger,
    db: DuckDBPyConnection,
    root: Path,
    queries: dict[str, str],
    empty: dict[str, Path],
    primary: str,
    key_column: str,
    rows: int,
    target: int,
    previous: Partition | None = None,
) -> Iterator[Partition]:
    parent = previous.key if previous else ()
    depth = len(parent)
    fanout = min(MAX_FANOUT, log.settings["join_max_partitions"], max(1, math.ceil(rows / target)))
    fanouts = (*previous.fanouts, fanout) if previous else (fanout,)
    level = root / uuid.uuid4().hex
    _scatter(log, db, level, queries, key_column, fanouts)
    children = list(_children(level, empty, primary, parent, fanouts))
    if sum(part.rows for part in children) != rows:
        msg = "cuDF scatter changed partition coverage"
        raise ContractError(msg)
    if previous is not None:
        previous.discard()
    for part in children:
        if part.rows <= target or depth >= MAX_DEPTH or fanout == 1:
            yield part
            continue
        if key_column == "rid" and part.rows == rows:
            # Keep the existing SQL fallback for an unsplittable range. Do not write
            # the same four large relations at every remaining depth.
            log.count(cudf_vote_stalled_splits=1, cudf_vote_stalled_rows=rows)
            yield part
            continue
        part.bind(db, "scatter_")
        # A hot key cannot be separated without changing grouping semantics. It
        # will use the exact DuckDB operator for that bounded physical partition.
        single_key = db.sql(
            f"SELECT min({key_column}) IS NOT DISTINCT FROM max({key_column}) FROM scatter_{primary}"
        ).fetchone()[0]
        if single_key:
            yield part
            continue
        nested = {name: "SELECT * FROM scatter_" + name for name in queries}
        yield from _leaves(log, db, root, nested, empty, primary, key_column, part.rows, target, part)


@contextmanager
def partitions(  # noqa: PLR0913
    log: Ledger,
    db: DuckDBPyConnection,
    queries: dict[str, str],
    primary: str,
    key_column: str,
    target: int,
) -> Iterator[Iterator[Partition]]:
    """Scatter once per level, then expose immutable Parquet references, never all rows."""
    import shutil

    root = log.temp / ("cudf-" + uuid.uuid4().hex)
    root.mkdir()
    try:
        rows = db.sql(f"SELECT count(*) FROM ({queries[primary]})").fetchone()[0]
        if rows <= target:
            yield iter([Partition((0,), {}, rows, queries)]) if rows else iter(())
            return
        empty = {}
        for name, query in queries.items():
            empty[name] = root / (name + "-empty.parquet")
            output(db, empty[name], f"SELECT * FROM ({query}) WHERE false")
        yield _leaves(log, db, root, queries, empty, primary, key_column, rows, target)
    finally:
        for prefix in ("scatter_", "cu_part_"):
            for name in queries:
                db.execute("DROP VIEW IF EXISTS " + prefix + name)
        shutil.rmtree(root)


def bounded_table(db: DuckDBPyConnection, query: str, window: Window) -> pa.Table | None:
    """Avoid materializing an oversized partition on the driver."""
    table = db.sql(f"SELECT * FROM ({query}) LIMIT {window.rows + 1}").to_arrow_table()
    if len(table) > window.rows or table.nbytes > window.request_bytes:
        return None
    return table


def request(log: Ledger, tables: dict[str, pa.Table], window: Window, options: dict) -> tuple | None:
    from curator_pretrain.streaming.candidates import pack

    # Reject an oversized combined set before constructing an IPC envelope.
    if sum(t.nbytes for t in tables.values()) > window.request_bytes:
        return None
    table = pa.table({"batch": [uuid.uuid4().hex], **{name: [pack(t)] for name, t in tables.items()}})
    if max(table.nbytes, table.get_total_buffer_size()) > window.request_bytes:
        return None
    spec = {
        "scratch": str(log.temp),
        "serial": uuid.uuid4().hex,
        "options": options,
        "partition_return_bytes": window.return_bytes,
    }
    return table, spec


def response(table: pa.Table, result: pa.Table, name: str) -> pa.Table:
    from curator_pretrain.streaming.candidates import unpack

    if len(result) != 1 or result["batch"][0].as_py() != table["batch"][0].as_py():
        msg = "Mismatched cuDF partition response"
        raise ContractError(msg)
    return unpack(result[name][0].as_py())


def _df_sql(op: str, options: dict, rel: str) -> str:
    if op == "pairs":
        return f"""SELECT hash,count(*) FILTER (ordinal<{int(options["local"])}) AS local_df,
            count(*) AS contribution FROM (SELECT DISTINCT hash,ordinal FROM {rel}) GROUP BY hash"""
    return f"""SELECT hash,sum(contribution)::BIGINT AS contribution,sum(support)::BIGINT AS support
        FROM {rel} WHERE contribution>0 GROUP BY hash"""


def _counts_schema(op: str) -> pa.Schema:
    columns = ["local_df", "contribution"] if op == "pairs" else ["contribution", "support"]
    return pa.schema([("hash", pa.uint64()), *((name, pa.int64()) for name in columns)])


def grouped(log: Ledger, db: DuckDBPyConnection, path: Path, op: str, options: dict, sql: str) -> None:  # noqa: PLR0913
    """Every feature hash belongs to one leaf. Thus source distinct and fold sums stay exact."""
    window = Window.for_operator(log, op)
    schema = _counts_schema(op)
    started = time.monotonic()
    outputs = []
    rows, calls, fallbacks = 0, 0, 0
    with partitions(log, db, {"data": sql}, "data", "hash", window.rows) as leaves:

        def requests() -> Iterator[tuple]:
            for part in leaves:
                part.bind(db, "cu_part_")
                # A narrow, tiny DF reduction has negligible CPU cost and should
                # not wait behind a reservation for a native GPU stage.
                if os.environ.get("CURATOR_P0_DF_SMALL_CPU") == "1" and part.rows <= 1024:
                    log.event(
                        "cudf_partition_fallback",
                        operator=op,
                        partition=list(part.key),
                        rows=part.rows,
                        reason="small_df_partition",
                    )
                    yield None, {}, part
                    continue
                table = bounded_table(db, "SELECT * FROM cu_part_data", window) if part.rows <= window.rows else None
                prepared = None
                reason = "row_or_byte_limit"
                if table is not None and all(not col.null_count for col in table.columns):
                    prepared = request(log, {"pairs" if op == "pairs" else "parts": table}, window, options)
                    reason = "ipc_budget"
                elif table is not None:
                    reason = "sql_null_semantics"
                if prepared is None:
                    log.event(
                        "cudf_partition_fallback", operator=op, partition=list(part.key), rows=part.rows, reason=reason
                    )
                del table
                yield (*prepared, part) if prepared else (None, {}, part)

        for sent, part, received in log.candidate_devices.map_batches("trial_" + op, requests()):
            part.bind(db, "cu_part_")
            destination = path.parent / (".cudf-" + uuid.uuid4().hex + ".parquet")
            if sent is None:
                output(db, destination, _df_sql(op, options, "cu_part_data"))
                fallbacks += 1
            else:
                counts = response(sent, received, "counts").cast(schema)
                with log.access("cudf_partition_write", reserve=counts.nbytes):
                    pq.write_table(counts, destination, compression="zstd")
                calls += 1
            rows += part.rows
            outputs.append(destination)
            log.event(
                "cudf_partition",
                operator=op,
                partition=list(part.key),
                rows=part.rows,
                backend="duckdb" if sent is None else "cudf",
                request_bytes=0 if sent is None else sent.nbytes,
                response_bytes=0 if received is None else received.nbytes,
            )
            part.discard()
        if outputs:
            view(db, "cu_df_output", outputs)
            # Preserve the original global hash order of the fold export, independent of completion order.
            output(db, path, "SELECT * FROM cu_df_output ORDER BY hash")
            db.execute("DROP VIEW cu_df_output")
        else:
            pq.write_table(schema.empty_table(), path, compression="zstd")
        for item in outputs:
            item.unlink()
    log.event(
        "cudf_partition_summary",
        operator=op,
        rows=rows,
        gpu_partitions=calls,
        cpu_partitions=fallbacks,
        elapsed_s=time.monotonic() - started,
    )


VOTE_QUERIES = {
    "selected": "SELECT rid,version,domain,role FROM selected",
    "exacts": "SELECT rid,version,global_id,protection,exact_rep FROM exacts",
    "fuzzy": "SELECT rid,version,domain,fuzzy_rep,retained,removed FROM fuzzy",
    "marks": "SELECT rid,version,scope,result FROM marks",
}


def _vote_request(
    log: Ledger, db: DuckDBPyConnection, window: Window, protection: str, part: Partition
) -> tuple | None:
    def fallback(reason: str) -> None:
        log.event("cudf_partition_fallback", operator="vote", partition=list(part.key), rows=part.rows, reason=reason)

    if part.rows > window.rows:
        return fallback("row_limit")
    tables = {}
    size = 0
    for name in VOTE_QUERIES:
        # Mark evidence stays in DuckDB. Only the decision bit and its logical
        # lookup keys enter the device request.
        expr = "rid,version,scope,result.contaminated AS dirty" if name == "marks" else "*"
        table = bounded_table(db, f"SELECT {expr} FROM cu_part_{name}", window)
        if table is None:
            return fallback("row_or_byte_limit")
        size += table.nbytes
        if size > window.request_bytes:
            return fallback("combined_input_budget")
        keys = ["rid", "version"]
        if name in ("selected", "fuzzy"):
            keys.append("domain")
        if name == "marks":
            keys.append("scope")
        if any(table[key].null_count for key in keys):
            # Preserve SQL null-key join semantics on unusual inputs.
            return fallback("sql_null_semantics")
        tables[name] = table
    prepared = request(log, tables, window, {"union": protection == "union"})
    if prepared is None:
        fallback("ipc_budget")
    return prepared


@contextmanager
def _attached_votes(db: DuckDBPyConnection, votes: pa.Table) -> Iterator[None]:
    """Reattach the unmodified Mark result by the same logical keys used by op_vote."""
    db.register("cu_vote_result", votes)
    try:
        db.execute("""CREATE OR REPLACE TEMP VIEW gpu_votes AS
            SELECT v.* EXCLUDE(mr),m.result
            FROM cu_vote_result v JOIN cu_part_selected s USING(rid)
            LEFT JOIN cu_part_marks m ON m.rid=s.rid AND m.version=s.version AND m.scope=v.protection""")
        reject(
            db,
            """SELECT v.rid FROM cu_vote_result v JOIN cu_part_selected s USING(rid)
            LEFT JOIN cu_part_marks m ON m.rid=s.rid AND m.version=s.version AND m.scope=v.protection
            WHERE (v.mr IS NULL) IS DISTINCT FROM (m.rid IS NULL)
                OR v.domain IS DISTINCT FROM s.domain OR v.role IS DISTINCT FROM s.role""",
            "GPU vote detached from occurrence or Mark result",
        )
        yield
    finally:
        db.execute("DROP VIEW IF EXISTS vote_input")
        db.execute("DROP VIEW IF EXISTS gpu_votes")
        db.unregister("cu_vote_result")


def _seal_vote(  # noqa: PLR0913
    log: Ledger,
    db: DuckDBPyConnection,
    part: Partition,
    sent: pa.Table | None,
    received: pa.Table | None,
    protection: str,
    inputs: list,
) -> tuple[Path, dict]:
    from curator_pretrain.streaming.join import _decide

    part.bind(db, "cu_part_")
    key = ["cudf-rid-v2", inputs, protection, list(part.key), list(part.fanouts)]
    limit = log.settings["max_rows"]

    def compute(dst: Path) -> dict:
        target = dst / "votes.parquet"
        if sent is None:
            _decide(db, target, limit, protection, prefix="cu_part_")
            db.execute("DROP VIEW vote_input")
        else:
            votes = response(sent, received, "votes")
            with _attached_votes(db, votes):
                _decide(db, target, limit, protection, gpu_prepared=True)
        view(db, "cu_sealed_votes", [target])
        same(db, "cu_sealed_votes", "cu_part_selected", "rid")
        actual = db.sql("SELECT count(*) FROM cu_sealed_votes").fetchone()[0]
        db.execute("DROP VIEW cu_sealed_votes")
        if actual != part.rows:
            msg = "cuDF decision partition changed occurrence coverage"
            raise ContractError(msg)
        return {"rows": actual}

    sealed = log.build("decision_partition", key, compute)
    receipt = log.verify(sealed)
    if receipt["metadata"]["rows"] != part.rows:
        msg = "Sealed vote partition row count changed"
        raise ContractError(msg)
    return sealed / "votes.parquet", {"key": list(part.key), "seal": receipt["seal"], **receipt["metadata"]}


def vote(log: Ledger, db: DuckDBPyConnection, folder: Path, protection: str, inputs: list) -> None:
    """Execute independent vote groups concurrently; seal and assemble in the driver."""
    from curator_pretrain.streaming.join import _decide

    rows = db.sql("SELECT count(*) FROM selected").fetchone()[0]
    window = Window.for_operator(log, "vote")
    if not rows:
        _decide(db, folder / "votes.parquet", log.settings["max_rows"], protection)
        view(db, "votes", [folder / "votes.parquet"])
        log.event(
            "cudf_partition_summary",
            operator="vote",
            rows=0,
            gpu_partitions=0,
            cpu_partitions=0,
            gpu_rows=0,
            cpu_rows=0,
            max_depth=0,
        )
        return
    started = time.monotonic()
    results = []
    calls = fallbacks = gpu_rows = cpu_rows = max_depth = 0
    with partitions(log, db, VOTE_QUERIES, "selected", "rid", window.rows) as leaves:

        def requests() -> Iterator[tuple]:
            for part in leaves:
                part.bind(db, "cu_part_")
                prepared = _vote_request(log, db, window, protection, part)
                yield (*prepared, part) if prepared else (None, {}, part)

        for sent, part, received in log.candidate_devices.map_batches("trial_vote", requests()):
            results.append(_seal_vote(log, db, part, sent, received, protection, inputs))
            calls += int(sent is not None)
            fallbacks += int(sent is None)
            if sent is None:
                cpu_rows += part.rows
            else:
                gpu_rows += part.rows
            max_depth = max(max_depth, len(part.fanouts))
            log.event(
                "cudf_partition",
                operator="vote",
                partition=list(part.key),
                fanouts=list(part.fanouts),
                rows=part.rows,
                backend="duckdb" if sent is None else "cudf",
                request_bytes=0 if sent is None else sent.nbytes,
                response_bytes=0 if received is None else received.nbytes,
            )
            part.discard()

        results.sort(key=lambda item: item[1]["key"])
        if sum(item[1]["rows"] for item in results) != rows:
            msg = "Missing vote partition"
            raise ContractError(msg)
        index = [
            {"bucket": i, "partitions": len(results), "seal": info["seal"], "rows": info["rows"]}
            for i, (_, info) in enumerate(results)
        ]
        log.table(folder, "partition-index", pa.Table.from_pylist(index))
        view(db, "partition_votes", [p for p, _ in results])
        output(db, folder / "votes.parquet", "SELECT * FROM partition_votes")
        db.execute("DROP VIEW partition_votes")
    view(db, "votes", [folder / "votes.parquet"])
    same(db, "votes", "selected", "rid")
    log.event(
        "cudf_partition_summary",
        operator="vote",
        rows=rows,
        gpu_partitions=calls,
        cpu_partitions=fallbacks,
        gpu_rows=gpu_rows,
        cpu_rows=cpu_rows,
        max_depth=max_depth,
        elapsed_s=time.monotonic() - started,
    )
