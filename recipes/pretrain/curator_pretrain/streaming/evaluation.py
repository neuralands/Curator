# SPDX-License-Identifier: Apache-2.0
"""Sealed evaluation materials and independent per-protection-group Mark."""
from __future__ import annotations

import json
import math
import os
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.candidate_backend import DF_ROWS
from curator_pretrain.core.contracts import ArtifactRef, ContractError, file_sha256
from curator_pretrain.stages.s02_curation.decontamination import build_eval_index
from curator_pretrain.stages.s02_curation.gpu_decontamination.prepared import material_key
from curator_pretrain.stages.s02_curation.independent_selection import MARK
from curator_pretrain.streaming.material import directory, material, output, reject, routed_view, same, view

PAIR = pa.schema([("hash", pa.uint64()), ("ordinal", pa.int64())])
ANSWERS = pa.schema([("rid", pa.string()), ("version", pa.string()), ("scope", pa.string()), ("result", MARK)])


def index(log, evaluation, policy):
    run = log.run
    batch = run.config["resolved_stage_parameters"]["parameters"]["eval_reference"]["batch_rows"]
    if evaluation["catalog_sha256"] != run.config["eval_catalog_sha256"] or policy.get("backend") != "cuda":
        raise ContractError("Wrong evaluation catalog or unsupported execution backend")
    key = material_key(evaluation, policy, (), batch)

    def produce(folder):
        build = build_eval_index
        if (
            os.environ.get("CURATOR_P0_EVAL_GROUP") == "1"
            and run.config.get("pipeline_mode") == "product"
            and run.config["evaluation"]["mode"] == "diagnostic"
            and run.config["automation"]["cache_mode"] == "off"
            and not run.resuming
            and run.config["streaming"]["gpu_workers"] == 1
            and getattr(run.native_session, "_devices", None) == 1
        ):
            from curator_pretrain.infra.eval_group import build_group

            build = build_group
        build(
            evaluation, folder / "index", policy, run._executor(),
            session=run.native_session, batch_rows=batch, index_only=True,
        )
        return {"eval_material": key, "targets": evaluation["targets"]}
    return material(log, "index", key, (), produce)


def bloom(log, policy, parent):
    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import GPUBloomBuildStage

    def produce(folder):
        root = directory(log.run, parent) / "index"
        files = [str(root / p) for p in json.loads((root / "index-files.json").read_text())]
        cache = folder / "bloom.parquet"
        result = log.run.native_session.pipeline(
            "stream_bloom", [GPUBloomBuildStage(policy, str(cache))], log.run._executor(),
            [FileGroupTask(data=files, dataset_name="eval_feature_union")])
        if len(result) != 1 or result[0].data != [str(cache)] or not cache.is_file():
            raise ContractError("Incomplete GPU Bloom build")
        return {"sha256": file_sha256(cache)}
    return material(log, "bloom", policy, [parent], produce)


def device_spec(log, policy, bloom_ref):
    path = directory(log.run, bloom_ref) / "bloom.parquet"
    return dict(policy=policy, scratch=str(log.temp / "cuda"),
                bloom=(str(path), log.run.store.verify(bloom_ref)["metadata"]["proof"]["sha256"]))


def grouped_rows(path, limit):
    """Grouping is a locality optimization. A block may contribute several bounded slices."""
    from itertools import groupby

    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(batch_size=limit, use_threads=False):
            for block, records in groupby(batch.to_pylist(), key=lambda r: r["block"]):
                yield block, list(records)


def source_df(log, devices, source, policy, baseline, bloom_ref, *, prefetched=()):
    spec = device_spec(log, policy, bloom_ref)
    rule = policy["common_features"]
    n, local = rule["global_sample_docs"], rule["source_sample_docs"]
    if local > n:
        raise ContractError("Local DF must fit the frozen global prefix")

    def produce(folder):
        with log.sql(threads=4 if getattr(log, "p0_feed_drained", False) else 1) as db:
            view(db, "baseline", [directory(log.run, baseline) / "baseline-survivors.parquet"])
            output(db, folder / "sample.parquet", f"""
                SELECT *,true AS nonempty,ordinal<{int(local)} AS in_source_prefix,true AS in_global_prefix FROM (
                    SELECT rid,version,block,pos,shard,logical_pos,
                           row_number() OVER (ORDER BY shard,logical_pos,rid)-1 AS ordinal
                    FROM baseline ORDER BY ordinal LIMIT {int(n)}) ORDER BY block,pos""")
            view(db, "sample", [folder / "sample.parquet"])
            reject(db, "SELECT rid FROM sample GROUP BY rid HAVING rid IS NULL OR count(*)<>1",
                   "Ambiguous baseline DF sample")
            count = db.execute("SELECT count(*) FROM sample").fetchone()[0]
            from curator_pretrain.infra.df_prefetch import remap

            seen, remaining, early_pairs = remap(log, db, folder, source, policy, bloom_ref, prefetched)
        # The sample already contains stable ordinals. Read it in bounded batches without
        # holding a SQL connection for the lifetime of GPU requests or a slow writer.
        pair_path = log.temp / (uuid.uuid4().hex + "-df.parquet")
        with pq.ParquetWriter(pair_path, PAIR, compression="zstd") as writer:
            if early_pairs is not None:
                with pq.ParquetFile(early_pairs) as file:
                    for batch in file.iter_batches(batch_size=log.settings["max_rows"], use_threads=False):
                        writer.write_table(pa.Table.from_batches([batch]).cast(PAIR))
            def requests():
                for block, entries in grouped_rows(remaining, log.settings["max_rows"]):
                    docs = source.projected_rows(block, entries, side=int(log.run.config.get("df_view","D0")=="D0"))
                    if docs["text"].null_count or pc.any(pc.equal(docs["text"], "")).as_py():
                        raise ContractError("Empty baseline DF document")
                    work = pa.table({"text": docs["text"],
                                     "ordinal": pa.array([r["ordinal"] for r in entries], pa.int64())})
                    yield work, {**spec, "_origin": [source.sid, block, "baseline"]}, block

            for work, _, pairs in devices.map_batches("df", requests()):
                writer.write_table(pairs.cast(PAIR))
                seen += len(work)
        if early_pairs is not None:
            early_pairs.unlink()
            remaining.unlink()
        if seen != count:
            raise ContractError("DF prefix was not exhausted exactly once")
        threshold = max(rule["source_common_min_abs"], math.floor(min(count, local) * rule["source_common_fraction"]))
        with log.sql(threads=4 if getattr(log, "p0_feed_drained", False) else 1) as db:
            view(db, "pairs", [pair_path])
            reject(db, f"SELECT ordinal FROM pairs WHERE ordinal<0 OR ordinal>={count}", "Invalid DF position")
            from .candidates import enabled,grouped
            from curator_pretrain.infra import cudf_partitions
            if cudf_partitions.enabled(log, "df"):
                cudf_partitions.grouped(log, db, folder/"counts.parquet", "pairs",
                                        {"local": int(local)}, "SELECT hash,ordinal FROM pairs")
            elif enabled(log, lambda: db.sql("SELECT count(*) FROM pairs").fetchone()[0], limit=DF_ROWS):
                grouped(log,db,folder/"counts.parquet","pairs",dict(local=int(local)),"SELECT hash,ordinal FROM pairs")
            else:
                log.event("candidate_execution", operator="pairs", actual_backend="duckdb")
                output(db, folder / "counts.parquet", f"""
                    SELECT hash, count(*) FILTER (ordinal<{int(local)}) AS local_df,
                           count(*) AS contribution
                    FROM (SELECT DISTINCT hash,ordinal FROM pairs) GROUP BY hash""")
            view(db, "counts", [folder / "counts.parquet"])
            output(db, folder / "drops.parquet", f"SELECT hash FROM counts WHERE local_df>={int(threshold)}")
            pair_path.unlink()
            return dict(source=source.sid, local_docs=min(count, local), global_docs=count, threshold=threshold,
                        drops=file_sha256(folder / "drops.parquet"))
    return material(log, "source_df", [source.sid, source.layout, rule, "prefix-membership-v1",log.run.config.get("df_view","D0")], [bloom_ref, baseline], produce)


def fold_counts(log, receipts):
    """Never apply a support threshold to a partial contribution."""
    membership = {}
    paths = []
    for part, refs in receipts:
        if membership.keys() & refs.keys():
            raise ContractError("Repeated DF contribution")
        membership.update(refs)
        if part is None:
            ref, = refs.values()
            paths.append(directory(log.run, ref) / "counts.parquet")
        else:
            if log.verify(part)["key"] != [[s, v.manifest_sha256] for s,v in sorted(refs.items())]:
                raise ContractError("Stale DF partial")
            paths.append(part / "counts.parquet")
    key = [[sid, ref.manifest_sha256] for sid, ref in sorted(membership.items())]

    def merge(dst):
        with log.sql() as db:
            view(db, "contributions", paths)
            support = "coalesce(support,1)" if "support" in db.table("contributions").columns else "1"
            from .candidates import enabled,grouped
            from curator_pretrain.infra import cudf_partitions
            if cudf_partitions.enabled(log, "df"):
                cudf_partitions.grouped(log, db, dst/"counts.parquet", "fold", {},
                    f"SELECT hash,contribution,cast({support} AS BIGINT) AS support FROM contributions")  # noqa: S608
            elif enabled(log, lambda: db.sql("SELECT count(*) FROM contributions").fetchone()[0], limit=DF_ROWS):
                grouped(log,db,dst/"counts.parquet","fold",{},f"SELECT hash,contribution,cast({support} AS BIGINT) AS support FROM contributions")
            else:
                log.event("candidate_execution", operator="fold", actual_backend="duckdb")
                output(db, dst / "counts.parquet", f"""SELECT hash,sum(contribution)::BIGINT AS contribution,
                    sum({support})::BIGINT AS support FROM contributions
                    WHERE contribution>0 GROUP BY hash ORDER BY hash""")
        log.event("df_fold", sources=len(membership), parents=len(receipts))
        return {"sources": len(membership)}
    return log.build("df_fold", key, merge), membership


def global_df(log, policy, required, sources, bloom_ref, folded=None):
    rules = policy["common_features"]
    if set(required) != set(sources) or len(set(sources.values())) != len(sources):
        raise ContractError("Missing or repeated Source DF receipt")

    def produce(folder):
        files = []
        for sid, ref in sorted(sources.items()):
            manifest = log.run.store.verify(ref)
            proof = manifest["metadata"]["proof"]
            if (manifest["metadata"]["material"] != "source_df" or proof["source"] != sid
                    or len(manifest["inputs"]) != 2 or manifest["inputs"][0] != bloom_ref.to_dict()
                    or not 0 <= proof["global_docs"] <= rules["global_sample_docs"]
                    or proof["local_docs"] != min(proof["global_docs"], rules["source_sample_docs"])):
                raise ContractError("Source DF identity differs from the frozen union")
            files.append(directory(log.run, ref) / "counts.parquet")
        with log.sql(threads=4 if getattr(log, "p0_feed_drained", False) else 1) as db:
            view(db, "counts", files)
            if folded is not None:
                path, membership = folded
                if (membership != sources or log.verify(path)["key"] !=
                        [[s, v.manifest_sha256] for s,v in sorted(sources.items())]):
                    raise ContractError("DF tree does not cover the frozen inputs")
                view(db, "reduced", [path / "counts.parquet"])
                output(db, folder / "global.parquet", "SELECT hash,contribution AS docs,support AS sources FROM reduced")
            else:
                from curator_pretrain.infra import cudf_partitions
                if cudf_partitions.enabled(log, "df"):
                    partial = log.temp / (uuid.uuid4().hex + "-global-df.parquet")
                    cudf_partitions.grouped(log, db, partial, "fold", {},
                        "SELECT hash,contribution,1::BIGINT AS support FROM counts")
                    view(db, "reduced", [partial])
                    output(db, folder / "global.parquet",
                           "SELECT hash,contribution AS docs,support AS sources FROM reduced")
                    db.execute("DROP VIEW reduced")
                    partial.unlink()
                else:
                    log.event("candidate_execution", operator="fold", actual_backend="duckdb")
                    output(db, folder / "global.parquet", """SELECT hash,sum(contribution)::BIGINT AS docs,
                        count(*) AS sources FROM counts WHERE contribution>0 GROUP BY hash ORDER BY hash""")
            view(db, "totals", [folder / "global.parquet"])
            output(db, folder / "drops.parquet", f"""SELECT hash FROM totals
                WHERE docs>={int(rules['global_common_min_abs'])}
                AND sources>={int(rules['global_common_min_sources'])}""")
        return dict(sources=sorted(sources), drops=file_sha256(folder / "drops.parquet"))
    return material(log, "global_df", [sorted(required), rules], [bloom_ref, *map(sources.get, sorted(required))], produce)


def mark_work(readers, block, batch, spec, name, exact=None):
    # Ordinary negatives are scoped. A union can protect additional references.
    candidates = [r for r in batch if exact is not None or r["possible"]]
    if candidates:
        docs = readers[batch[0]["source"]].projected_rows(block, candidates)
        work = docs.select(["trace_record_id", "text"]).append_column(
            "trace_source_id", pa.array([r["source"] for r in candidates], pa.string()))
        needed = {r["source"] for r in candidates}
        args = {**spec, "_origin": [batch[0]["source"], block, name], "drops": {s: spec["drops"][s] for s in needed}}
        return work, args, batch
    else:
        return None, None, batch


def mark_answers(work, batch, response, name, exact=None):
    import pyarrow.compute as pc

    # Position 0 is reserved for a proven C1 negative. Candidate results stay columnar.
    clear = dict(contaminated=False, max_overlap=0.0, matched_hashes_uint64=[])
    values = [pa.array([clear], type=ANSWERS.field("result").type)]
    if response is not None:
        if (response["result"].null_count or
                not work["trace_record_id"].equals(response["trace_record_id"])):
            raise ContractError("Mark changed occurrence membership or omitted a result")
        values.extend(response["result"].chunks)
    indices = []
    count = 0
    for item in batch:
        if exact is not None or item["possible"]:
            count += 1
            indices.append(count)
        else:
            indices.append(0)
    results = pa.chunked_array(values)
    if count + 1 != len(results):
        raise ContractError("Unmatched Mark candidates after C1 scatter")
    return pa.Table.from_arrays([
        pa.array([r["rid"] for r in batch], type=ANSWERS.field("rid").type),
        pa.array([r["version"] for r in batch], type=ANSWERS.field("version").type),
        pa.repeat(name, len(batch)), pc.take(results, pa.array(indices, pa.int64())),
    ], schema=ANSWERS)


def mark_spec(log, policy, bloom_ref, global_ref, local, name, evaluation):
    spec = {**device_spec(log, policy, bloom_ref), "protection": name,
            "eval_sha256": evaluation["manifest_sha256"], "global_df": global_ref.manifest_sha256}

    def drops(ref):
        manifest = log.run.store.verify(ref)
        return str(directory(log.run, ref) / "drops.parquet"), manifest["metadata"]["proof"]["drops"]

    global_pair = drops(global_ref)
    spec["drops"] = {s: [drops(v), global_pair] for s, v in local.items()}
    return spec


def mark(log, devices, readers, ranges, probes, scope, evaluation, policy, index_ref, bloom_ref, local, global_ref, exact=None, *, partition=False, batch_input=None, precomputed=None):
    if bool(exact) != (len(scope) > 1):
        raise ContractError("Joint Mark requires the precise Global Exact protection group")
    name = "+".join(scope)
    source = None
    if partition:
        raw, = ranges
        probe, = probes
        source = log.run.store.verify(raw)["metadata"]["proof"]["source"]
        if log.run.store.verify(probe)["inputs"] != [raw.to_dict()]:
            raise ContractError("C1 and Mark use different raw range inventories")
    spec = mark_spec(log, policy, bloom_ref, global_ref, local, name, evaluation)
    parents = [index_ref, bloom_ref, global_ref, *[local[k] for k in sorted(local)], *ranges, *probes]
    if exact:
        parents.append(exact)

    def produce(folder):
        with log.sql() as db:
            if batch_input:
                origin, probe = batch_input
                routes = log.verify(origin)["metadata"]["domains"]
                if name not in routes:
                    raise ContractError("Mark request outside prepared domain scope")
                view(db, "raw", [origin / ("routes.parquet" if len(routes) > 1 else "clean.parquet")])
                db.execute("CREATE TEMP TABLE targets AS SELECT rid,version,domain,source,block,pos "
                           "FROM raw WHERE domain=?", [name])
                view(db, "features", [probe / "c1.parquet"])
            elif exact:
                view(db, "clean", [directory(log.run, ref) / "clean.parquet" for ref in ranges])
                view(db, "features", [directory(log.run, ref) / "c1.parquet" for ref in probes])
                view(db, "protection", [directory(log.run, exact) / "exact.parquet"])
                query = """SELECT c.rid,c.version,c.source,c.domain,c.block,c.pos
                           FROM clean c JOIN protection e USING(rid,version) WHERE e.protection=?"""
                db.sql(query, params=[name]).write_parquet(str(folder / "targets.parquet"), compression="zstd")
                view(db, "targets", [folder / "targets.parquet"])
            else:
                routed_view(log, db, "targets", ranges, name, "clean.parquet", "rid,version,source,domain,block,pos")
                routed_view(log, db, "features", probes, name, "c1.parquet", "rid,version,domain,possible")
            if precomputed:
                for part in precomputed:
                    receipt = log.verify(part)
                    if receipt["key"][:3] != [name, global_ref.manifest_sha256, evaluation["manifest_sha256"]]:
                        raise ContractError("Different protection or frozen DF in a Mark segment")
                view(db, "early", [p / "mark.parquet" for p in precomputed])
                same(db, "targets", "early")
                output(db, folder / "mark.parquet", "SELECT * FROM early")
                return dict(source=source, scope=name, eval_sha256=evaluation["manifest_sha256"], status=evaluation["status"],
                            source_df={s: ref.to_dict() for s, ref in local.items()})
            query = """SELECT t.*,f.possible FROM targets t JOIN features f USING(rid,version,domain)
                       ORDER BY block,pos"""
            # Single-range requests fit the admitted input window. Multi-range requests can
            # spill a projection without text. Release the reducer before the first GPU wait.
            plan_path = None
            if batch_input:
                plan = db.execute(query).fetch_arrow_table()
                db.register("planned_rows", plan)
            else:
                import uuid

                plan_path = log.temp / (uuid.uuid4().hex + "-mark-plan.parquet")
                output(db, plan_path, query)
                log.count(mark_plan_bytes=plan_path.stat().st_size)
                view(db, "planned_rows", [plan_path])
            same(db, "targets", "planned_rows", "rid,version,domain")
            reject(db, "SELECT rid FROM planned_rows WHERE possible IS NULL", "Missing C1 result")

        def planned():
            if plan_path is not None:
                yield from grouped_rows(plan_path, log.settings["max_rows"])
            else:
                from itertools import groupby

                for batch in plan.to_batches(max_chunksize=log.settings["max_rows"]):
                    for block, rows in groupby(batch.to_pylist(), key=lambda r: r["block"]):
                        yield block, list(rows)

        with pq.ParquetWriter(folder / "mark.parquet", ANSWERS, compression="zstd") as writer:
            def requests():
                for block, batch in planned():
                    yield mark_work(readers, block, batch, spec, name, exact)

            for work, batch, response in devices.map_batches("mark", requests()):
                writer.write_table(mark_answers(work, batch, response, name, exact))

        with log.sql() as db:
            if plan_path is not None:
                view(db, "planned_rows", [plan_path])
            else:
                db.register("planned_rows", plan)
            view(db, "answers", [folder / "mark.parquet"])
            same(db, "planned_rows", "answers")
        if plan_path is not None:
            plan_path.unlink()
        return dict(source=source, scope=name, eval_sha256=evaluation["manifest_sha256"], status=evaluation["status"],
                    source_df={s: ref.to_dict() for s, ref in local.items()})
    if batch_input:
        return log.build("mark_batch", [name, global_ref.manifest_sha256,
                         evaluation["manifest_sha256"], *[log.verify(p)["seal"] for p in batch_input]], produce)
    return material(log, "mark_partition" if partition else "mark",
                    [name, evaluation["manifest_sha256"], policy], parents, produce)


def seal_mark(log, scope, evaluation, policy, references, pieces, participants):
    index, bloom_ref, local, global_ref = references
    name = "+".join(scope)
    expected = set(participants)
    if not expected or len(expected) != len(participants) or len(expected) != len(pieces) or not expected <= local.keys():
        raise ContractError("Mark needs one partition per routed source")
    parents = [index, bloom_ref, global_ref, *[local[k] for k in sorted(local)], *pieces]
    prefix = [ref.to_dict() for ref in parents[:-len(pieces)]]

    def produce(folder):
        paths, by_source = [], {}
        for partition in pieces:
            manifest = log.run.store.verify(partition)
            proof = manifest["metadata"]["proof"]
            source = proof["source"]
            if (manifest["metadata"]["material"] != "mark_partition"
                    or proof["scope"] != name or source not in expected or source in by_source
                    or proof["status"] != evaluation["status"]
                    or proof["eval_sha256"] != evaluation["manifest_sha256"]
                    or proof["source_df"] != {s: ref.to_dict() for s, ref in local.items()}
                    or manifest["inputs"][:len(prefix)] != prefix):
                raise ContractError("Foreign mark partition")
            by_source[source] = partition.manifest_sha256
            paths.append(directory(log.run, partition) / "mark.parquet")
        with log.sql(threads=4) as db:
            view(db, "answers", paths)
            reject(db, "SELECT rid FROM answers GROUP BY rid HAVING count(*)<>1", "Overlapping Mark receipts")
            output(db, folder / "mark.parquet", "SELECT * FROM answers")
        return dict(scope=name, partitions=by_source, eval_sha256=evaluation["manifest_sha256"], status=evaluation["status"],
                    source_df={s: ref.to_dict() for s, ref in local.items()})

    return material(log, "mark", [name, evaluation["manifest_sha256"], policy, sorted(expected)], parents, produce)


def frozen_df(log, plan, index, bloom, sources, policy, result=None):
    """A recovery pointer is only a hint. Authenticate the entire DF parent set before early Mark."""
    rules = policy["common_features"]
    key = [plan, index.to_dict(), bloom.to_dict(), sorted(sources), rules]
    if result is not None:
        local, common = result
        pins = dict(local={s: r.to_dict() for s, r in local.items()}, common=common.to_dict())
        receipt = log.build("df_receipt", key, lambda _: pins)
        if log.verify(receipt)["metadata"] != pins:
            raise ContractError("Frozen DF plan already refers to different receipts")
        return None
    root = log.path("df_receipt", key)
    if not root.exists():
        return None
    entry = log.verify(root, fresh=True)["metadata"]
    local = {s:ArtifactRef(**item) for s,item in entry["local"].items()}
    common = ArtifactRef(**entry["common"])
    if local.keys() != set(sources) or len(set(local.values())) != len(sources):
        raise ContractError("Frozen DF population changed")
    for sid, ref in local.items():
        document = log.run.store.audit(ref)
        expected = [sid, sources[sid].layout, rules, "prefix-membership-v1"]
        if (document["metadata"]["material"] != "source_df" or document["metadata"]["proof"]["source"] != sid
                or document["operation"]["effective_parameters"]["key"] != expected
                or len(document["inputs"]) != 2 or document["inputs"][0] != bloom.to_dict()):
            raise ContractError("Frozen DF contribution does not bind the selected Bloom")
        reader = sources[sid]
        baseline = ArtifactRef(**document["inputs"][1])
        owner = log.run.store.audit(baseline)
        proof = owner["metadata"]["proof"]
        if (owner["metadata"]["material"] != "baseline_source" or proof["source"] != sid
                or proof["view"] != "baseline" or len(owner["inputs"]) != 1):
            raise ContractError("Frozen DF owner is not the requested source baseline")
        # A logical history reuses its original baseline, not the current comparison snapshot.
        replay = getattr(reader, "logical_replay", None)
        if replay is not None and baseline != reader.base:
            raise ContractError("Frozen DF lost its historical baseline")
        origin = replay if replay is not None else reader
        if proof["raw"] != origin.ref.to_dict() or proof["layout"] != origin.layout:
            raise ContractError("Frozen DF raw origin or partition layout changed")
        inventory = log.run.store.audit(ArtifactRef(**owner["inputs"][0]))
        parents = [origin.ref]
        if replay is None and hasattr(reader, "base") and reader.base != reader.ref:
            parents.append(reader.base)
        if (inventory["metadata"]["material"] not in ({"baseline_ranges", "ranges"} if replay else {"baseline_ranges"})
                or inventory["metadata"]["proof"]["source"] != sid
                or inventory["inputs"] != [p.to_dict() for p in parents]):
            raise ContractError("Frozen DF ranges have different parent snapshots")
    global_doc = log.run.store.audit(common)
    if (global_doc["metadata"]["material"] != "global_df"
            or global_doc["operation"]["effective_parameters"]["key"] != [sorted(local), rules]
            or global_doc["metadata"]["proof"]["sources"] != sorted(local)
            or global_doc["inputs"] != [bloom.to_dict(), *[local[s].to_dict() for s in sorted(local)]]):
        raise ContractError("Global DF has the wrong source receipts")
    log.event("df_frozen_ready", plan=plan, sources=len(local), ref=common.to_dict())
    return index, bloom, local, common
