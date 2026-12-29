# SPDX-License-Identifier: Apache-2.0
"""Shared resident LSH and bounded cuDF alternatives to DuckDB relational operators."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.candidate_backend import GPU_BACKEND, RESIDENT_ROWS, resolve_backend

if TYPE_CHECKING:
    from collections.abc import Callable

    from curator_pretrain.streaming.ledger import Ledger


def pack(t):
    stream = pa.BufferOutputStream()
    with pa.ipc.new_stream(stream, t.schema) as sink:
        sink.write_table(t)
    return stream.getvalue().to_pybytes()


def unpack(data):
    return pa.ipc.open_stream(data).read_all()


def call(log, op, options=None, **args):
    table = pa.table({"batch": [uuid.uuid4().hex], **{k: [pack(t)] for k, t in args.items()}})
    if table.nbytes > 30 << 20:
        raise MemoryError("Diagnostic window exceeded")
    s = dict(scratch=str(log.temp), serial=uuid.uuid4().hex, options=options or {})
    ans = log.candidate_devices.submit("trial_" + op, table, s).result(timeout=300)
    if len(ans) != 1 or ans["batch"][0].as_py() != table["batch"][0].as_py():
        raise ValueError("Batch mismatch")
    return {k: unpack(ans[k][0].as_py()) for k in ans.column_names if k != "batch"}


def execute(op, request, spec):
    import cupy as cp

    opts = spec["options"]
    if len(request) != 1:
        raise ValueError("Independent requests required")
    tables = {name: unpack(request[name][0].as_py()) for name in request.column_names if name != "batch"}
    operators = {
        "lsh": op_lsh,
        "source": op_source,
        "global": op_global,
        "order": op_order,
        "pairs": op_pairs,
        "fold": op_fold,
        "vote": op_vote,
    }
    if op in ("resident_exact", "resident_lsh", "resident_cc"):
        from curator_pretrain.infra.resident_dedup import execute_operator

        if tables:
            raise ValueError("Resident work accepts only authenticated file references")
        res = execute_operator(op, opts)
    else:
        res = operators[op](opts, **tables)
    cp.cuda.runtime.deviceSynchronize()
    output = pa.table({"batch": request["batch"], **{k: [pack(t)] for k, t in res.items()}})
    if output.nbytes > spec["return_limit"]:
        raise MemoryError("Response above tested budget")
    return output


def op_lsh(o):
    import cudf
    from nemo_curator.stages.deduplication.fuzzy.lsh.lsh import LSHActor
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_LSH_BUCKET_FIELD as bucket
    from types import SimpleNamespace

    actor = SimpleNamespace(
        num_bands=o["bands"],
        minhashes_per_band=o["width"],
        id_field=o["id"],
        minhash_field=o["minhash"],
        _generate_band_ranges=LSHActor._generate_band_ranges,
    )
    files = o["files"]
    n = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
    if not 0 < n <= RESIDENT_ROWS:
        msg = "LSH signature population outside the resident worker window"
        raise ValueError(msg)
    df = cudf.read_parquet(files, columns=[o["id"], o["minhash"]])
    if len(df) != n or int(df[o["id"]].nunique()) != n:
        raise ValueError("Invalid signature coverage")
    for part, (first, stop) in zip(o["outputs"], o["iterations"], strict=True):
        flat = LSHActor.minhash_to_bands(actor, df, (first, stop)).sort_values([bucket, o["id"]])
        if len(flat) != n * (stop - first):
            raise ValueError("LSH membership mismatch")
        pq.write_table(
            flat.to_arrow().select(list(flat.columns)).replace_schema_metadata(None), part, compression="zstd"
        )
    return {}


def resident_buckets(log, stage, folder, signatures):
    from nemo_curator.tasks import FileGroupTask

    files = [str(f) for task in signatures for f in task.data]
    spans = list(stage.get_band_iterations())
    folders = [Path(folder) / ("single-bands-" + str(i)) for i in range(len(spans))]
    for p in folders:
        p.mkdir(exist_ok=False)
    stage.output_paths = [str(p) for p in folders]
    outputs = [str(p / "buckets.parquet") for p in folders]
    call(
        log,
        "lsh",
        dict(
            files=files,
            outputs=outputs,
            iterations=spans,
            id=stage.id_field,
            minhash=stage.minhash_field,
            bands=stage.num_bands,
            width=stage.minhashes_per_band,
        ),
    )
    tasks = []
    for i, file in enumerate(outputs):
        task = FileGroupTask(dataset_name="single_lsh", data=[file], _metadata={"storage_options": None})
        task._set_task_id("lsh", i)
        tasks.append(task)
    return tasks


def frame(t):
    import cudf

    return cudf.DataFrame.from_arrow(t.combine_chunks())


def result(df):
    return df.to_arrow().select(list(df.columns)).replace_schema_metadata(None)


def seq(df):
    import cupy as cp

    return cp.arange(len(df), dtype="int64")


def op_order(o, keys):
    df = frame(keys)
    df["orig"] = seq(df)
    return dict(order=result(df.sort_values(keys.column_names)[["orig"]]))


def numbered_map(log, db, table, path, order, scope):
    x = db.sql("SELECT * FROM " + table).to_arrow_table()
    idx = call(log, "order", keys=x.select(order.split(",")))["order"]["orig"]
    t = x.take(idx).append_column("numeric_id", pa.array(range(len(x)), pa.int64()))
    pq.write_table(t, path, compression="zstd")
    log.event("cu_order", scope=scope, rows=len(x))


def op_source(o, keys):
    t = frame(keys)
    if o["bypass"]:
        t["first_id"] = t.numeric_id
    else:
        g = ["snapshot", "md5"]
        m = t.groupby(g, as_index=False).agg({"numeric_id": "min"}).rename(columns={"numeric_id": "first_id"})
        t = t.merge(m, on=g, how="inner")
    if len(t) != len(keys):
        raise ValueError("Local map coverage")
    t = t.sort_values("numeric_id").reset_index(drop=True)
    winners = t[t.first_id == t.numeric_id].sort_values(["source", "shard", "version", "rid"]).reset_index(drop=True)
    winners["logical_pos"] = winners.groupby(["source", "shard"]).cumcount().astype("int64")
    return dict(rep=result(t[["first_id"]]), order=result(winners[["numeric_id", "logical_pos"]]))


def local_map(log, db, src, folder, name):
    import pyarrow.compute as pc

    x = db.sql("SELECT * FROM numbered").to_arrow_table()
    x = x.take(pc.sort_indices(x["numeric_id"]))
    if not len(x):
        rep = pa.array([], type=pa.int64())
        w = pa.table({"numeric_id": rep, "logical_pos": rep})
    else:
        ans = call(
            log,
            "source",
            dict(bypass=src.layout["dedup_mode"] == "none"),
            keys=x.select(["snapshot", "md5", "numeric_id", "source", "shard", "version", "rid"]),
        )
        rep = ans["rep"]["first_id"]
        w = ans["order"]
    sel = (
        x.select(["rid", "version", "numeric_id"])
        .append_column("local_rep", pc.take(x["rid"], rep))
        .append_column("selected", pc.equal(x["numeric_id"], rep))
    )
    pq.write_table(sel, folder / (name + "-selection.parquet"), compression="zstd")
    t = x.drop_columns(["numeric_id"]).take(w["numeric_id"]).append_column("logical_pos", w["logical_pos"])
    pq.write_table(t, folder / (name + "-survivors.parquet"), compression="zstd")
    log.event("cu_source", rows=len(x), elected=len(w))


def op_global(o, keys, alive, domains):
    n = frame(keys)
    p = frame(alive).groupby("md5", as_index=False).agg({"numeric_id": "min"}).rename(columns={"numeric_id": "winner"})
    p = p.merge(
        n[["numeric_id", "rid"]].rename(columns={"numeric_id": "winner", "rid": "exact_rep"}), on="winner", how="inner"
    )
    merged = n.merge(p, on="md5", how="inner").merge(frame(domains), on="md5", how="inner")
    if len(merged) != len(n):
        raise ValueError("Global map coverage")
    cols = ["rid", "version", "source", "global_id", "exact_rep", "protection"]
    merged = merged.rename(columns={"numeric_id": "global_id"}).sort_values(["source", "global_id"])
    return dict(out=result(merged[cols]))


def global_map(log, db, folder):
    n = db.sql("SELECT rid,version,source,numeric_id,md5 FROM numbered").to_arrow_table()
    alive = db.sql("SELECT md5,numeric_id FROM leaders ANTI JOIN removed USING(numeric_id)").to_arrow_table()
    scopes = db.sql(
        "SELECT md5,string_agg(DISTINCT domain,'+' ORDER BY domain) protection FROM numbered GROUP BY md5"
    ).to_arrow_table()
    rows = call(log, "global", keys=n, alive=alive, domains=scopes)["out"]
    pq.write_table(rows, folder / "exact.parquet", compression="zstd")
    log.event("cu_global", rows=len(rows))


def op_pairs(o, pairs):
    t = frame(pairs).drop_duplicates(subset=["hash", "ordinal"])
    t["local_df"] = (t["ordinal"] < o["local"]).astype("int64")
    t["contribution"] = t["local_df"] * 0 + 1
    g = t.groupby("hash", as_index=False).agg({"local_df": "sum", "contribution": "sum"}).sort_values("hash")
    return dict(counts=result(g[["hash", "local_df", "contribution"]]))


def op_fold(o, parts):
    t = frame(parts)
    g = (
        t[t["contribution"] > 0]
        .groupby("hash", as_index=False)
        .agg({"contribution": "sum", "support": "sum"})
        .sort_values("hash")
    )
    return dict(counts=result(g[["hash", "contribution", "support"]]))


def grouped(log, db, path, op, options, sql):
    rows = db.sql(sql).to_arrow_table()
    schema = pa.schema(
        [("hash", pa.uint64())]
        + [(k, pa.int64()) for k in (["local_df", "contribution"] if op == "pairs" else ["contribution", "support"])]
    )
    key = "pairs" if op == "pairs" else "parts"
    counts = call(log, op, options, **{key: rows})["counts"].cast(schema) if len(rows) else schema.empty_table()
    pq.write_table(counts, path, compression="zstd")
    log.event("cu_counts", op=op, rows=len(rows), keys=len(counts))


def op_vote(o, selected, exacts, fuzzy, marks):
    import cupy as cp
    from cudf import Series

    df = (
        frame(selected)
        .merge(frame(exacts), on=["rid", "version"], how="inner")
        .merge(frame(fuzzy), on=["rid", "version", "domain"], how="inner")
    )
    if len(marks):
        m = frame(marks).rename(columns={"scope": "protection"})
        m["mr"] = seq(m)
        df = df.merge(m, on=["rid", "version", "protection"], how="left").reset_index(drop=True)
    else:
        df = df.reset_index(drop=True)
        df["mr"] = Series(cp.zeros(len(df), dtype="int64")).where(df["rid"].isnull(), None)
        df["dirty"] = False
    if len(df) != len(selected):
        raise ValueError("GPU votes coverage mismatch")
    ex = df.rid != df.exact_rep
    fz = df.rid != df.fuzzy_rep
    substantive = fz & (~df.retained)
    repeat = ex | substantive
    pending = df.protection.str.contains("+", regex=False) & (not o["union"])
    unknown = df.mr.isnull() | df.dirty.isnull() | pending
    exclude = df.dirty.fillna(False) | df.removed.fillna(False)
    safe = (~df.retained) & ((~ex) | (~substantive) | (df.exact_rep == df.fuzzy_rep))
    df["target"] = df.exact_rep.where(ex, df.fuzzy_rep).where(repeat, None)
    df["state"] = "keep"
    df["state"] = df["state"].where(~repeat, "duplicate").where(~exclude, "exclude").where(~unknown, "pending")
    df["ex"] = ex
    df["fz"] = fz
    df["substantive"] = substantive
    df["undecided"] = pending
    df["safe"] = safe
    return dict(
        votes=result(
            df[
                [
                    "rid",
                    "domain",
                    "role",
                    "global_id",
                    "protection",
                    "exact_rep",
                    "fuzzy_rep",
                    "retained",
                    "removed",
                    "ex",
                    "fz",
                    "substantive",
                    "undecided",
                    "target",
                    "state",
                    "safe",
                    "mr",
                ]
            ]
        )
    )


def gpu_votes(log, db, inherited):
    import pyarrow.compute as pc

    m = db.sql("SELECT rid,version,scope,result,result.contaminated AS dirty FROM marks").to_arrow_table()
    v = call(
        log,
        "vote",
        dict(union=inherited == "union"),
        selected=db.sql("SELECT rid,version,domain,role FROM selected").to_arrow_table(),
        exacts=db.sql("SELECT rid,version,global_id,protection,exact_rep FROM exacts").to_arrow_table(),
        fuzzy=db.sql("SELECT rid,version,domain,fuzzy_rep,retained,removed FROM fuzzy").to_arrow_table(),
        marks=m.drop_columns(["result"]),
    )["votes"]
    result = pc.take(m["result"], v["mr"]) if len(m) else pa.nulls(len(v), type=m["result"].type)
    db.register("gpu_votes", v.drop_columns(["mr"]).append_column("result", result))
    log.event("cu_votes", rows=len(v))


def enabled(
    log: Ledger, rows: int | Callable[[], int], *, common: bool = False, limit: int = RESIDENT_ROWS
) -> bool:
    """Both v2 routes can keep LSH resident. Only cuDF offloads relational work."""
    config = log.run.config
    if not config.get("pipeline_mode"):
        return False
    selected = resolve_backend(config)
    if not common and selected != GPU_BACKEND:
        return False
    # Some counts require scanning a relation. Don't evaluate them on the default path.
    if callable(rows):
        rows = rows()
    if log.settings["gpu_workers"] != 1 or not 0 < rows <= limit:
        log.event(
            "candidate_fallback", backend=selected, rows=rows, limit=limit, gpu_workers=log.settings["gpu_workers"],
            fallback="nemo_lsh" if common else "duckdb",
            reason="worker_count" if log.settings["gpu_workers"] != 1 else "empty" if rows == 0 else "rows",
        )
        return False
    return True
