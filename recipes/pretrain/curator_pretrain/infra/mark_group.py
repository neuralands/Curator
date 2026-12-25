# SPDX-License-Identifier: Apache-2.0
"""Provide several authenticated frame plans to the existing Mark device queue."""

import os
import time
from contextlib import ExitStack
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming import evaluation
from curator_pretrain.streaming.material import reject, same, view


def width(log):
    config = log.run.config
    if (
        os.environ.get("CURATOR_P0_MARK_GROUP") != "1"
        or config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or log.run.resuming
    ):
        return 1
    settings = log.settings
    # One open result file per frame, with headroom for concurrent reducer lanes.
    if os.environ.get("CURATOR_P0_MARK_PACKED_PLAN") == "1":
        return max(1, min(48, settings["ready_batches"] * 2, settings["open_files"] // 3))
    return max(
        1, min(12, settings["ready_batches"], settings["open_files"] // max(1, 2 * settings["reducer_workers"]))
    )


def packed_plans(log, frames, name, common, union):
    raw_paths, feature_paths, keys = [], [], []
    # A next-group plan may overlap the active group, so share the original byte budget.
    limit = log.settings["ready_bytes"] // max(1, 2 * log.settings["reducer_workers"])
    size = 0
    for origin, probe in frames:
        raw = log.verify(origin)
        c1 = log.verify(probe)
        routes = raw["metadata"]["domains"]
        if name not in routes:
            raise ContractError("Mark request outside prepared domain scope")
        keys.append([name, common.manifest_sha256, union["manifest_sha256"], raw["seal"], c1["seal"]])
        raw_paths.append(str(origin / ("routes.parquet" if len(routes) > 1 else "clean.parquet")))
        feature_paths.append(str(probe / "c1.parquet"))
        for path in (raw_paths[-1], feature_paths[-1]):
            with pq.ParquetFile(path) as parquet:
                size += sum(parquet.metadata.row_group(i).total_byte_size for i in range(parquet.num_row_groups))
        if size * 4 > limit:
            return [], keys
    if len(set(raw_paths)) != len(frames) or len(set(feature_paths)) != len(frames):
        raise ContractError("Repeated Mark frame in packed plan")
    with log.sql() as db:
        for table, files in (("raw", raw_paths), ("features", feature_paths)):
            db.read_parquet(files, filename=True, union_by_name=True, hive_partitioning=False).create_view(
                table + "_files", replace=True
            )
            db.register(table + "_map", pa.table({"filename": files, "frame": list(range(len(files)))}))
            reject(
                db,
                f"SELECT filename FROM {table}_files ANTI JOIN {table}_map USING(filename)",
                "Mark plan cannot bind input file",
            )
            db.execute(
                f"CREATE TEMP VIEW {table} AS SELECT f.*,m.frame FROM {table}_files f JOIN {table}_map m USING(filename)"
            )
        db.register("scope_name", pa.table({"name": [name]}))
        db.execute(
            "CREATE TEMP VIEW targets AS SELECT frame,rid,version,domain,source,block,pos FROM raw WHERE domain=(SELECT name FROM scope_name)"
        )
        plan = db.sql("""SELECT t.*,f.possible FROM targets t JOIN features f USING(frame,rid,version,domain)
                         ORDER BY frame,block,pos""").fetch_arrow_table()
        db.register("planned_rows", plan)
        same(db, "targets", "planned_rows", "frame,rid,version,domain")
        reject(db, "SELECT rid FROM planned_rows WHERE possible IS NULL", "Missing C1 result")
    if plan.get_total_buffer_size() > limit:
        return [], keys
    # Preserve each original frame's row order and Parquet write boundaries.
    plans = [plan.slice(0, 0).drop(["frame"]) for _ in frames]
    offset = 0
    for index, rows in groupby(plan["frame"].to_pylist()):
        count = sum(1 for _ in rows)
        plans[index] = plan.slice(offset, count).drop(["frame"]).combine_chunks()
        offset += count
    return plans, keys


def prepare_group(log, frames, scope, common, union):
    """Prepare the next narrow, authenticated plan without GPU or fragment publication."""
    if len(frames) < 2 or os.environ.get("CURATOR_P0_MARK_PACKED_PLAN") != "1":
        return None
    started = time.monotonic()
    plans, keys = packed_plans(log, frames, scope[0], common, union)
    return plans, keys, time.monotonic() - started


def mark_group(
    log, devices, readers, scope, union, policy, index, bloom, local, common, frames, *, prepared_plan=None
):
    """Reuse a reducer connection across frame plans and submit a bounded group of GPU requests.

    Each frame retains its original receipt key, coverage test, output and inline audit.
    No frame is handed off ahead of an earlier frame within this group.
    """
    if len(scope) != 1 or not frames or len(frames) > width(log):
        raise ContractError("Invalid ordinary Mark frame group")
    (name,) = scope
    if len(frames) == 1:
        return [
            evaluation.mark(
                log, devices, readers, [], [], scope, union, policy, index, bloom, local, common, batch_input=frames[0]
            )
        ]
    started = time.monotonic()
    plan_bytes = 0
    plans = []
    keys = []
    spec = evaluation.mark_spec(log, policy, bloom, common, local, name, union)
    packed = os.environ.get("CURATOR_P0_MARK_PACKED_PLAN") == "1"
    if packed:
        if prepared_plan is not None:
            plans, keys, prefetch_s = prepared_plan
            log.count(p0_mark_plan_prefetch_groups=1)
            log.event("p0_mark_plan_prefetch", frames=len(frames), service_s=prefetch_s)
        else:
            plans, keys = packed_plans(log, frames, name, common, union)
        plan_bytes = sum(plan.nbytes for plan in plans)
    else:
        with log.sql() as db:
            for origin, probe in frames:
                raw = log.verify(origin)
                c1 = log.verify(probe)
                routes = raw["metadata"]["domains"]
                if name not in routes:
                    raise ContractError("Mark request outside prepared domain scope")
                keys.append([name, common.manifest_sha256, union["manifest_sha256"], raw["seal"], c1["seal"]])
                view(db, "raw", [origin / ("routes.parquet" if len(routes) > 1 else "clean.parquet")])
                db.execute(
                    "CREATE OR REPLACE TEMP TABLE targets AS SELECT rid,version,domain,source,block,pos "
                    "FROM raw WHERE domain=?",
                    [name],
                )
                view(db, "features", [probe / "c1.parquet"])
                plan = db.execute(
                    "SELECT t.*,f.possible FROM targets t JOIN features f USING(rid,version,domain) ORDER BY block,pos"
                ).fetch_arrow_table()
                db.register("planned_rows", plan)
                same(db, "targets", "planned_rows", "rid,version,domain")
                reject(db, "SELECT rid FROM planned_rows WHERE possible IS NULL", "Missing C1 result")
                db.unregister("planned_rows")
                plans.append(plan)
                plan_bytes += plan.get_total_buffer_size()
                if plan_bytes > log.settings["ready_bytes"] // max(1, log.settings["reducer_workers"]):
                    break
    if len(plans) != len(frames) or plan_bytes > log.settings["ready_bytes"] // max(
        1, log.settings["reducer_workers"]
    ):
        # A narrow frame with unusual identifiers can exceed the group budget.
        del plans
        log.event("p0_mark_group_fallback", reason="plan_bytes", frames=len(frames))
        return [
            evaluation.mark(
                log, devices, readers, [], [], scope, union, policy, index, bloom, local, common, batch_input=frame
            )
            for frame in frames
        ]
    prepared = time.monotonic()

    def requests():
        for i, plan in enumerate(plans):
            for batch in plan.to_batches(max_chunksize=log.settings["max_rows"]):
                for block, rows in groupby(batch.to_pylist(), key=lambda row: row["block"]):
                    work, args, entries = evaluation.mark_work(readers, block, list(rows), spec, name)
                    yield work, args, (i, entries)

    proof = dict(
        source=None,
        scope=name,
        eval_sha256=union["manifest_sha256"],
        status=union["status"],
        source_df={sid: ref.to_dict() for sid, ref in local.items()},
    )
    with TemporaryDirectory(prefix="mark-group-", dir=log.temp) as scratch:
        paths = [Path(scratch) / (str(i) + ".parquet") for i in range(len(frames))]
        independent = packed and all(
            len(p) <= log.settings["max_rows"] and len(set(p["block"].to_pylist())) <= 1 for p in plans
        )
        safe_width = max(
            1,
            min(
                24,
                log.settings["ready_batches"],
                log.settings["open_files"] // max(1, 2 * log.settings["reducer_workers"]),
            ),
        )
        if not independent and len(frames) > safe_width:
            return [
                part
                for i in range(0, len(frames), safe_width)
                for part in mark_group(
                    log,
                    devices,
                    readers,
                    scope,
                    union,
                    policy,
                    index,
                    bloom,
                    local,
                    common,
                    frames[i : i + safe_width],
                )
            ]
        if independent:
            seen = set()
            for work, (i, batch), response in devices.map_batches("mark", requests(), independent_negatives=True):
                if i in seen:
                    raise ContractError("A one-shot Mark plan produced additional requests")
                with pq.ParquetWriter(paths[i], evaluation.ANSWERS, compression="zstd") as writer:
                    writer.write_table(evaluation.mark_answers(work, batch, response, name))
                seen.add(i)
            for i, plan in enumerate(plans):
                if i not in seen:
                    if len(plan):
                        raise ContractError("Missing one-shot Mark result")
                    with pq.ParquetWriter(paths[i], evaluation.ANSWERS, compression="zstd"):
                        pass
        else:
            with ExitStack() as writers:
                outputs = [
                    writers.enter_context(pq.ParquetWriter(p, evaluation.ANSWERS, compression="zstd")) for p in paths
                ]
                for work, (i, batch), response in devices.map_batches("mark", requests(), independent_negatives=False):
                    outputs[i].write_table(evaluation.mark_answers(work, batch, response, name))
        computed = time.monotonic()
        if packed:
            with log.sql() as db:
                expected = pa.concat_tables(
                    [
                        plan.select(["rid", "version"]).append_column("frame", pa.repeat(i, len(plan)))
                        for i, plan in enumerate(plans)
                    ]
                )
                db.register("planned_rows", expected)
                files = list(map(str, paths))
                db.read_parquet(files, filename=True, union_by_name=True, hive_partitioning=False).create_view(
                    "answer_files", replace=True
                )
                db.register("answer_map", pa.table({"filename": files, "frame": list(range(len(files)))}))
                reject(
                    db,
                    "SELECT filename FROM answer_files ANTI JOIN answer_map USING(filename)",
                    "Mark output cannot bind its frame",
                )
                db.execute(
                    "CREATE TEMP VIEW answers AS SELECT rid,version,frame FROM answer_files JOIN answer_map USING(filename)"
                )
                same(db, "planned_rows", "answers", "frame,rid,version")
        else:
            with log.sql() as db:
                for plan, path in zip(plans, paths, strict=True):
                    db.register("planned_rows", plan)
                    view(db, "answers", [path])
                    same(db, "planned_rows", "answers")
                    db.unregister("planned_rows")
                    db.execute("DROP VIEW answers")
        parts = []
        for frame, key, path in zip(frames, keys, paths, strict=True):
            if [log.verify(p)["seal"] for p in frame] != key[-2:]:
                raise ContractError("Mark frame changed during grouped processing")

            def produce(folder, path=path):
                path.rename(folder / "mark.parquet")
                return proof

            parts.append(log.build("mark_batch", key, produce))
    log.event(
        "p0_mark_group",
        scope=name,
        frames=len(frames),
        rows=sum(len(p) for p in plans),
        plan_bytes=plan_bytes,
        prepare_s=prepared - started,
        device_s=computed - prepared,
        seal_s=time.monotonic() - computed,
        elapsed_s=time.monotonic() - started,
    )
    return parts
