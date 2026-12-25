# SPDX-License-Identifier: Apache-2.0
"""Narrow maps. A physical batch number cannot serve as a duplicate representative."""
from __future__ import annotations

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.material import directory, material, output, reject, route_proof, same, view

RAW = "priority,source,file_order,rg,row_idx,rid"
ORDER = "priority,source,shard,logical_pos,rid"


def number(db, root, table, scope, mode, fuzzy=False, *, log, prefix_files=()):
    import time

    start = time.monotonic()
    order = ORDER if fuzzy else RAW
    interval = "priority,source,shard" if fuzzy else "priority,source,file_order,rg"
    count = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    if count > 2**63:
        raise ContractError(f"Signed ID overflow in {scope}")
    reject(db, f"SELECT rid FROM {table} GROUP BY rid HAVING count(*)<>1 OR rid IS NULL", "Duplicate occurrence")
    legacy = f"SELECT *,row_number() OVER (ORDER BY {order})-1 AS numeric_id FROM {table}"
    counts = f"SELECT {interval}, count(*) AS n FROM {table} GROUP BY {interval}"
    ranges = f"""SELECT *,cast(coalesce(sum(n) OVER (ORDER BY {interval}
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS BIGINT) AS prefix FROM ({counts})"""
    output(db, root / (scope + "-ranges.parquet"), ranges)
    view(db, "intervals", [root / (scope + "-ranges.parquet")])
    local = f"""SELECT *,row_number() OVER (PARTITION BY {interval} ORDER BY {order})-1 AS offset_id
        FROM {table}"""
    partitioned = f"""SELECT r.* EXCLUDE(offset_id),cast(i.prefix+r.offset_id AS BIGINT) AS numeric_id
        FROM ({local}) r JOIN intervals i USING({interval})"""
    used_prefix = False
    if prefix_files and not fuzzy and mode != "legacy":
        view(db, "stream_prefix", prefix_files)
        reject(db, """SELECT source,block FROM stream_prefix WHERE rows_in_range>0 GROUP BY source,block HAVING count(*)<>1""",
               "Ambiguous prefix range")
        reject(db, """SELECT source,sequence FROM stream_prefix GROUP BY source,sequence
                       HAVING sequence IS NULL OR sequence<0 OR count(*)<>1""", "Invalid stream sequence")
        reject(db, """SELECT source FROM (SELECT *,coalesce(sum(rows_in_range) OVER (
                     PARTITION BY source ORDER BY sequence ROWS BETWEEN UNBOUNDED PRECEDING AND
                     1 PRECEDING),0) expected, row_number() OVER (PARTITION BY source ORDER BY sequence)-1 AS wanted
                     FROM stream_prefix) WHERE wanted<>sequence OR rows_in_range IS NULL OR rows_in_range<0
                     OR (rows_in_range>0 AND expected IS DISTINCT FROM offset_base)
                     OR (rows_in_range=0 AND offset_base IS NOT NULL AND expected<>offset_base)""",
               "Noncontiguous prefix")
        reject(db, f"""SELECT source,block FROM stream_prefix FULL OUTER JOIN (
                     SELECT source,block,count(*) actual FROM {table} GROUP BY source,block) USING(source,block)
                     WHERE rows_in_range IS NULL OR coalesce(actual,0)<>rows_in_range""", "Wrong prefix size")
        # Logical positions are valid only if physical order agrees with the frozen comparator.
        # Historic snapshots may be ordered by content, in which case use the interval plan above.
        mismatch = db.sql(f"""SELECT 1 FROM (
            SELECT row({order}) current_key,lag(row({order})) OVER (
              PARTITION BY source ORDER BY offset_base,pos) previous_key
            FROM {table} JOIN stream_prefix USING(source,block)
        ) WHERE previous_key IS NOT NULL AND current_key<=previous_key LIMIT 1""").fetchone()
        if mismatch is None:
            partitioned = f"""WITH bases AS (
                SELECT source,min(prefix) start_id FROM intervals GROUP BY source)
                SELECT t.*,cast(start_id::HUGEINT+offset_base+t.pos AS BIGINT) AS numeric_id
                FROM {table} t JOIN stream_prefix USING(source,block) JOIN bases USING(source)"""
            used_prefix = True
    path = root / (scope + "-map.parquet")
    from curator_pretrain.streaming.narrow import distribute

    distributed = (mode != "legacy" and not used_prefix and
                   distribute(log, db, count, table, "intervals", interval, interval, (interval, order), path))
    from .candidates import enabled,numbered_map
    if not distributed and not used_prefix and mode!="legacy" and enabled(log,count):
        numbered_map(log,db,table,path,order,scope)
    elif not distributed:
        output(db, path, legacy if mode == "legacy" else partitioned)
    view(db, "numbered", [path])
    if mode == "shadow":
        db.sql(legacy).create_view("reference_ids", replace=True)
        bad = db.sql("""SELECT rid,version,n.numeric_id,r.numeric_id FROM numbered n FULL OUTER JOIN
                     reference_ids r USING(rid,version) WHERE n.numeric_id IS DISTINCT FROM r.numeric_id
                     LIMIT 20""").fetchall()
        log.event("id_difference", scope=scope, different=bool(bad), examples=bad)
        if bad:
            raise ContractError(f"Shadow IDs disagree for {scope}")
    same(db, "numbered", table)
    if db.execute("SELECT count(DISTINCT numeric_id),coalesce(min(numeric_id),0),coalesce(max(numeric_id),-1) "
                  "FROM numbered").fetchone() != (count, 0, count - 1):
        raise ContractError(f"Non-bijective signed ID map {scope}")
    # Validate the comparison order independently of the prefix construction, including ties.
    # Only narrow keys cross the sort, never payloads. A valid set of numbers alone is insufficient.
    comparator = "row(" + order + ")"
    reject(db, f"""SELECT rid FROM (
        SELECT rid,{comparator} AS current_key,lag({comparator}) OVER (ORDER BY numeric_id) AS prior_key
        FROM numbered) WHERE prior_key IS NOT NULL AND current_key<=prior_key""",
        "Integer order differs from the frozen representative order")
    reject(db, f"""SELECT n.rid FROM numbered n JOIN intervals i USING({interval})
        WHERE n.numeric_id<i.prefix OR n.numeric_id>=i.prefix::HUGEINT+i.n""", "ID outside its interval")
    log.event("id_mapping", scope=scope, mode=mode, count=count, prefix_reused=used_prefix, distributed=distributed,
              elapsed_s=time.monotonic()-start, mapped_bytes=path.stat().st_size)
    return count


def local_source(log, src, ranges, view_name="clean"):
    if view_name == "baseline" and getattr(src, "logical_replay", None) is not None:
        return src.base

    def build(folder):
        with log.sql(threads=4 if view_name=="baseline" and getattr(log, "p0_feed_drained", False) else 1) as db:
            name = view_name
            view(db, name, [directory(log.run, ranges) / (name + ".parquet")])
            number(db, folder, name, name, log.settings["dedup_id_mode"], log=log,
                   prefix_files=[] if name == "clean" and src.layout["dedup_mode"] == "none"
                   else [directory(log.run, ranges) / "prefix.parquet"])
            from .candidates import enabled, local_map

            gpu = enabled(log, lambda: db.sql("SELECT count(*) FROM numbered").fetchone()[0])
            if gpu:
                local_map(log,db,src,folder,name)
            else:
                criterion = "numeric_id" if src.layout["dedup_mode"] == "none" else "min(numeric_id) OVER (PARTITION BY snapshot,md5)"
                selected = f"SELECT *,{criterion} AS first_id FROM numbered"
                output(db, folder / (name + "-selection.parquet"), f"""
                    SELECT s.rid,s.version,s.numeric_id,r.rid AS local_rep,s.numeric_id=s.first_id AS selected
                    FROM ({selected}) s JOIN numbered r ON s.first_id=r.numeric_id""")
            view(db, "selection", [folder / (name + "-selection.parquet")])
            same(db, "selection", name)
            if src.layout["dedup_mode"] != "none":
                reject(db, """WITH winners AS (SELECT snapshot,md5,
                    arg_min(rid,row(file_order,rg,row_idx,rid)) AS expected
                    FROM numbered GROUP BY snapshot,md5)
                    SELECT s.rid FROM selection s JOIN numbered n USING(rid,version)
                    JOIN winners w USING(snapshot,md5) WHERE s.local_rep IS DISTINCT FROM w.expected""",
                    "Source representative disagrees with raw order")
            if not gpu:
                output(db, folder / (name + "-survivors.parquet"), """
                    SELECT n.* EXCLUDE(numeric_id),row_number() OVER
                        (PARTITION BY n.source,n.shard ORDER BY n.version,n.rid)-1 AS logical_pos
                    FROM numbered n JOIN selection s USING(rid,version) WHERE s.selected""")
            view(db, "selected", [folder / (view_name + "-survivors.parquet")])
            count = db.execute("SELECT count(*) FROM selected").fetchone()[0]
            routes = route_proof(db, "selected", folder, "clean-survivors.parquet",
                "rid,version,domain,source,priority,shard,logical_pos,block,pos,exempt,role") if view_name == "clean" else {}
            return dict(view=view_name, layout=src.layout, effective=count, source=src.sid, raw=src.ref.to_dict(),
                        routes=routes)
    name = "source_selection" if view_name == "clean" else "baseline_source"
    return material(log, name, [src.sid, view_name, src.layout, log.settings["dedup_id_mode"]], [ranges], build)


def membership(log,src,projection):
    """Logical L1 v2 indexes every valid cleaned occurrence, including exact copies."""
    def build(folder):
        meta = log.run.store.verify(projection)["metadata"]
        proof = meta["proof"]
        if (meta["material"] != "probe_ranges" or proof["source"] != src.sid or proof["errors"]
                or proof["raw"] != proof["clean"] + proof["rejected"]):
            raise ContractError("Logical membership requires complete, error-free input coverage")
        with log.sql() as db:
            view(db,"clean",[directory(log.run,projection)/"clean.parquet"])
            output(db,folder/"clean-survivors.parquet","""SELECT *,
                row_number() OVER(PARTITION BY source,shard ORDER BY version,rid)-1 AS logical_pos FROM clean""")
            view(db,"occurrences",[folder/"clean-survivors.parquet"])
            same(db,"occurrences","clean")
            output(db,folder/"clean-selection.parquet","SELECT rid,version,rid AS local_rep,true AS selected FROM clean")
            routes=route_proof(db,"occurrences",folder,"clean-survivors.parquet",
                "rid,version,domain,source,priority,shard,logical_pos,block,pos,exempt,role")
            count=db.sql("SELECT count(*) FROM occurrences").fetchone()[0]
            if count != proof["clean"]:
                raise ContractError("Logical membership count differs from the sealed range inputs")
        return dict(view="clean",layout=src.layout,effective=count,source=src.sid,raw=src.ref.to_dict(),routes=routes,
                    coverage={k: proof[k] for k in ("raw", "clean", "rejected", "errors")},
                    occurrence_inventory=projection.to_dict(),
                    membership="cleaned_occurrences_v2")
    return material(log,"source_selection",[src.sid,"all_cleaned",src.layout],[projection],build)


def seal_logical(log, selection):
    """Publish only immutable references. Fuzzy consumes the selection, never this publication future."""
    import pyarrow as pa

    manifest = log.run.store.verify(selection)
    info = manifest["metadata"]["proof"]
    if manifest["metadata"]["material"] != "source_selection" or info["view"] != "clean":
        raise ContractError("Logical source cannot bind the DF-only view")

    def emit(folder):
        log.table(folder, "parent", pa.Table.from_pylist([{
            "source": info["source"], "selected": info["effective"],
            "selection": selection.artifact_id, "selection_manifest": selection.manifest_sha256,
            "raw": info["raw"]["artifact_id"], "raw_manifest": info["raw"]["manifest_sha256"],
            "layout": info["layout"]["layout_sha256"],
        }]))
        return {**info, "selection": selection.to_dict()}

    return material(log, "logical_source", info["source"], [selection], emit)


def ranges_for(log, src, parts, side="clean", keys=None, prefixes=None):
    keyed = keys or {}
    parts = sorted(parts)
    from concurrent.futures import ThreadPoolExecutor
    from curator_pretrain.infra.parallel_checks import checked_map
    from contextlib import nullcontext
    shared=getattr(log,"p0_range_checks",None)
    with (nullcontext(shared) if shared is not None else ThreadPoolExecutor(max_workers=3)) as checks:
        seals=list(checked_map(checks,log.verify,parts,width=8 if shared is not None else 4))
    if not seals:
        raise ContractError(f"No raw ranges in {src.sid}")
    if hasattr(src, "eof"):
        spans = {}
        for seal in seals:
            task, start, count = seal["key"][1]
            spans.setdefault(task, []).append((start, count))
            if seal["metadata"]["raw"] != count:
                raise ContractError("Incomplete range receipt")
        if set(spans) != set(src.tasks) or set(src.eof) != set(src.tasks):
            raise ContractError("Missing input tasks or EOF receipts")
        for task, intervals in spans.items():
            end = 0
            for start, count in sorted(intervals):
                if start != end:
                    raise ContractError("Missing or overlapping range")
                end += count
            if end != src.eof[task]:
                raise ContractError("Uncovered raw records")
    order = {name: i for i,name in enumerate(getattr(src, "tasks", {}))}
    def physical(i):
        span = seals[i]["key"][1]
        return (order[span[0]], span[1]) if order else tuple(span)
    sequence = sorted(range(len(parts)), key=physical)
    key_seals = []
    if side != "probe":
        with (nullcontext(shared) if shared is not None else ThreadPoolExecutor(max_workers=3)) as checks:
            responses=list(checked_map(checks,log.verify,(keyed[parts[i]] for i in sequence),width=8 if shared is not None else 4))
        for i,response in zip(sequence,responses,strict=True):
            if (response["metadata"]["parent"] != seals[i]["seal"]
                    or response["metadata"]["rows"] != seals[i]["metadata"][side]
                    or response["key"][1] != side):
                raise ContractError("Key range does not cover the expected input")
            key_seals.append(response["seal"])

    def gather(folder):
        import pyarrow as pa

        log.table(folder, "intervals", pa.Table.from_pylist([
            dict(task=str(s["key"][1][0]), span=str(s["key"][1]), start=s["key"][1][1] if hasattr(src, "eof") else None,
                 records=s["metadata"]["raw"],
                 seal=s["seal"], content_block=s["key"][2], eof=getattr(src, "eof", {}).get(s["key"][1][0]))
            for s in seals]))
        with log.sql(threads=4 if len(parts) >= 64 else 1) as db:
            if side != "probe":
                boundaries = []
                for index, key in zip(sequence, key_seals, strict=True):
                    ordinal, prefix, n = prefixes[key]
                    boundaries.append(dict(source=src.sid, block=seals[index]["key"][2], sequence=ordinal,
                                           offset_base=prefix, rows_in_range=n, seal=key))
                schema = pa.schema([("source", pa.string()), ("block", pa.string()), ("sequence", pa.int64()),
                                    ("offset_base", pa.int64()), ("rows_in_range", pa.uint64()), ("seal", pa.string())])
                log.table(folder, "prefix", pa.Table.from_pylist(boundaries, schema=schema))
            if side == "baseline":
                view(db, "baseline", [keyed[parts[i]] / "baseline.parquet" for i in sequence])
                output(db, folder / "baseline.parquet", "SELECT * FROM baseline")
                d = [keyed[parts[i]] / "derivation.parquet" for i in sequence]
                view(db, "derivation", d)
                same(db, "baseline", "derivation")
                output(db, folder / "key-decisions.parquet", "SELECT * FROM derivation")
                return {"source": src.sid, "raw": sum(s["metadata"]["raw"] for s in seals),
                        "errors": 0, "baseline": True, "keys": key_seals}
            if side == "probe":
                view(db, "clean", [part / "clean.parquet" for part in parts])
                fields = "*" if log.run.config.get("pipeline_mode") or src.layout["dedup_mode"] == "none" else "rid,version,source,domain,block,pos"
                output(db, folder / "clean.parquet", "SELECT " + fields + " FROM clean")
                routes = route_proof(db, "clean", folder, "clean.parquet", "rid,version,source,domain,block,pos")
                raw = sum(s["metadata"]["raw"] for s in seals)
                proof = dict(source=src.sid, raw=raw, errors=0, routes=routes, range_seals=[s["seal"] for s in seals])
                if log.run.config.get("pipeline_mode"):
                    # This path must remain independent of MD5, including for error accounting.
                    view(db, "reasons", [part / "rejected.parquet" for part in parts])
                    reject(db, """SELECT rid FROM (SELECT rid FROM clean UNION ALL SELECT rid FROM reasons)
                               GROUP BY rid HAVING rid IS NULL OR count(*)<>1""", "Ambiguous logical occurrence")
                    reject(db, "SELECT rid FROM reasons WHERE coalesce(reason,'')=''", "Missing exclusion reason")
                    output(db, folder / "reject-index.parquet", "SELECT rid,reason FROM reasons")
                    n, omitted = db.execute("SELECT (SELECT count(*) FROM clean),(SELECT count(*) FROM reasons)").fetchone()
                    if raw != n + omitted or n != sum(s["metadata"]["clean"] for s in seals):
                        raise ContractError("Unaccounted occurrence in logical manifest")
                    proof.update(clean=n, rejected=omitted, errors=sum(s["metadata"]["errors"] for s in seals))
                return proof
            view(db, "fragments", [keyed[p] / "leaders.parquet" for p in parts])
            output(db, folder / "leaders.parquet", "SELECT * FROM fragments")
            for name in ("clean", "rejected"):
                view(db, name, [(keyed[part] if name == "clean" else part) / (name + ".parquet") for part in parts])
                output(db, folder / (name + ".parquet"), "SELECT * FROM " + name)
            reject(db, """SELECT rid FROM (SELECT rid FROM clean UNION ALL SELECT rid FROM rejected)
                         GROUP BY rid HAVING count(*)<>1""", "Overlapping raw ranges")
            reject(db, "SELECT rid FROM clean WHERE label_pin IS NULL OR recipe IS NULL OR md5 IS NULL",
                   "Missing label, recipe or hash")
            totals = {k: sum(s["metadata"][k] for s in seals) for k in ("raw", "clean", "baseline", "rejected", "errors")}
            if totals["raw"] != totals["clean"] + totals["rejected"]:
                raise ContractError("Incomplete raw coverage")
            routes = route_proof(db, "clean", folder, "clean.parquet", "rid,version,domain,source,block,pos")
            allowed = src.routes if hasattr(src, "routes") else src.source["annotation_routes"]
            if not routes.keys() <= set(allowed):
                raise ContractError("Observed domain is outside the certified routes")
            return {"source": src.sid, **totals, "routes": routes, "empty_contribution": not totals["clean"],
                    "range_seals": [s["seal"] for s in seals]}
    parents = [src.ref, src.base] if hasattr(src, "base") else [src.ref]
    kind = {"clean": "ranges", "baseline": "baseline_ranges", "probe": "probe_ranges"}[side]
    ref = material(log, kind, [src.sid, [s["seal"] for s in seals], key_seals], parents, gather)
    result = log.run.store.verify(ref)["metadata"]["proof"]
    if result["raw"] > log.run.max_records:
        raise ContractError(f"Raw record limit exceeded by {src.sid}")
    if result["errors"]:
        raise ContractError(f"Review rejected inputs before release: {ref.artifact_id}")
    return ref


def _shuffle_inputs(log, db, count):
    """NeMo shuffles only precomputed keys and signed IDs. Cross-check removals against the frozen order."""
    import uuid

    import pyarrow as pa
    import pyarrow.parquet as pq
    from nemo_curator.tasks import FileGroupTask

    if count == 0:
        return None, []
    scratch = log.temp / uuid.uuid4().hex
    scratch.mkdir()
    tasks = []
    execution = log.run.config["execution"]
    rows = max(1, min(count, execution["raw_task_bytes"] // 64, log.settings["writer_bytes"] // 64))
    for i, batch in enumerate(db.sql("SELECT numeric_id, md5 FROM leaders").fetch_record_batch(rows)):
        path = scratch / f"keys-{i}.parquet"
        with log.access("exact_write", reserve=batch.nbytes):
            pq.write_table(pa.Table.from_batches([batch]), path, compression="zstd")
        log.count(exact_files=1, exact_write_bytes=path.stat().st_size)
        tasks.append(FileGroupTask(data=[str(path)], dataset_name="global_exact_keys"))
    return scratch, tasks


def _native_exact(log, scratch, tasks):
    if not tasks:
        return []
    from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
    from nemo_curator.stages.deduplication.exact.identification import ExactDuplicateIdentification
    from curator_pretrain.infra import resident_dedup

    resident = resident_dedup.exact(log, scratch, tasks)
    if resident is not None:
        return resident
    execution = log.run.config["execution"]
    stage = ExactDuplicateIdentification(
        text_field="text", output_path=str(scratch / "removed"), assign_id=False,
        id_field="numeric_id", precomputed_hash_field="md5", order_fields=["numeric_id"],
        total_nparts=max(1, len(tasks) // 3), rmm_pool_size=execution["native_shuffle_pool_bytes"] or "auto",
    )
    removed = log.run.native_session.pipeline("stream_global_exact", [stage], RayActorPoolExecutor(), tasks)
    paths = [path for task in removed for path in task.data]
    return paths


def _verify_exact(db, paths):
    if paths:
        view(db, "removed", paths)
    else:
        db.execute("CREATE VIEW removed AS SELECT numeric_id FROM leaders WHERE false")
    reject(db, "SELECT numeric_id FROM removed GROUP BY numeric_id HAVING count(*)<>1", "Repeated native removal")
    reject(db, "SELECT * FROM removed ANTI JOIN leaders USING(numeric_id)", "Unknown native removal")
    reject(db, """SELECT md5 FROM leaders n LEFT JOIN removed r USING(numeric_id) GROUP BY md5
                 HAVING count(*) FILTER (WHERE r.numeric_id IS NULL)<>1 OR
                 min(n.numeric_id) FILTER (WHERE r.numeric_id IS NULL)<>min(n.numeric_id)""",
           "Native Exact did not retain the first occurrence of each key")


def global_exact(log, sources):
    def build(folder):
        with log.sql(threads=4) as db:
            view(db, "all_raw", [directory(log.run, ref) / "clean.parquet" for ref in sources])
            count = number(db, folder, "all_raw", "global", log.settings["dedup_id_mode"], log=log,
                           prefix_files=[directory(log.run, r) / "prefix.parquet" for r in sources])
            reject(db, "SELECT md5 FROM numbered GROUP BY md5 HAVING count(DISTINCT version)>1",
                   "MD5 collision across distinct body versions")
            largest = db.execute("SELECT max(n) FROM (SELECT count(*) n FROM numbered GROUP BY md5)").fetchone()[0]
            log.event("exact_expansion", rows=count, largest_group=largest,
                      shuffle_initial_bytes=log.run.config["execution"]["native_shuffle_pool_bytes"])
            view(db, "candidates", [directory(log.run, ref) / "leaders.parquet" for ref in sources])
            db.execute("""CREATE VIEW leaders AS SELECT n.numeric_id,n.md5 FROM numbered n
                          SEMI JOIN candidates USING(rid,version,md5)""")
            scratch, tasks = _shuffle_inputs(log, db, db.sql("SELECT count(*) FROM leaders").fetchone()[0])
        paths = _native_exact(log, scratch, tasks)
        with log.sql(threads=4) as db:
            view(db, "numbered", [folder / "global-map.parquet"])
            view(db, "candidates", [directory(log.run, ref) / "leaders.parquet" for ref in sources])
            db.execute("""CREATE VIEW leaders AS SELECT n.numeric_id,n.md5 FROM numbered n
                          SEMI JOIN candidates USING(rid,version,md5)""")
            _verify_exact(db, paths)
            from .candidates import enabled,global_map
            if enabled(log,count):
                global_map(log,db,folder)
            else:
                output(db, folder / "exact.parquet", """
                    WITH parents AS (SELECT md5,min(n.numeric_id) FILTER (WHERE r.numeric_id IS NULL) AS winner,
                          any_value(domains.protection) AS protection
                          FROM leaders n LEFT JOIN removed r USING(numeric_id)
                          JOIN (SELECT md5,string_agg(DISTINCT domain,'+' ORDER BY domain) AS protection
                                FROM numbered GROUP BY md5) domains USING(md5) GROUP BY md5)
                    SELECT n.rid,n.version,n.source,n.numeric_id AS global_id,r.rid AS exact_rep,p.protection
                    FROM numbered n JOIN parents p USING(md5) JOIN numbered r ON r.numeric_id=p.winner
                    ORDER BY n.source,n.numeric_id""")
            view(db, "results", [folder / "exact.parquet"])
            same(db, "numbered", "results")
            reject(db, f"""WITH leaders AS (SELECT md5,arg_min(rid,row({RAW})) AS expected
                FROM numbered GROUP BY md5)
                SELECT r.rid FROM results r JOIN numbered n USING(rid,version)
                JOIN leaders l USING(md5) WHERE r.exact_rep IS DISTINCT FROM l.expected""",
                "Global representative differs from frozen source order")
            return {"rows": count}
    name="domain_exact" if log.run.config.get("test_domain") else "global_exact"
    return material(log,name,log.settings["dedup_id_mode"],sources,build)
