# SPDX-License-Identifier: Apache-2.0
"""Range signatures and native LSH/edges/CC over one frozen comparison space."""
from __future__ import annotations

import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.edge_budget import budget_edges
from curator_pretrain.stages.s02_curation.native_policy import NativeMinHashParams
from curator_pretrain.streaming.material import directory, groups, material, output, reject, routed_view, same, view
from curator_pretrain.streaming.rank import number


def _components(log, folder, signatures, params):
    from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
    from nemo_curator.stages.deduplication.fuzzy.buckets_to_edges import BucketsToEdgesStage
    from nemo_curator.stages.deduplication.fuzzy.connected_components import ConnectedComponentsStage
    from nemo_curator.stages.deduplication.fuzzy.lsh.stage import LSHStage

    def run_stage(name: str, stage: object, tasks: list) -> list:
        return log.run.native_session.pipeline("stream_" + name, [stage], RayActorPoolExecutor(), tasks)

    stage = LSHStage(output_path=str(folder), num_bands=params.num_bands, flat_buckets=True,
                     rmm_pool_size=log.run.config["execution"]["native_shuffle_pool_bytes"] or "auto",
                     minhashes_per_band=params.minhashes_per_band, bands_per_iteration=params.bands_per_iteration)
    from .candidates import enabled, resident_buckets
    resident = enabled(
        log, lambda: sum(pq.read_metadata(file).num_rows for task in signatures for file in task.data), common=True
    )
    buckets = resident_buckets(log, stage, folder, signatures) if resident else run_stage("lsh", stage, signatures)
    if {Path(p).parent.resolve() for t in buckets for p in t.data} != {Path(p).resolve() for p in stage.output_paths}:
        raise ContractError("Missing native LSH iterations")
    edge_stage = BucketsToEdgesStage(output_path=str(folder), edge_chunk_rows=log.settings["edge_chunk_rows"])
    edge_stage = budget_edges(log, edge_stage, len(buckets), resident=resident)
    edges = [edge_stage.process(b) for b in buckets] if resident else run_stage("edges", edge_stage, buckets) if buckets else []
    log.event("fuzzy_expansion", edges=sum(t._metadata["task_weight"] for t in edges),
              largest_bucket=max((t._metadata["largest_bucket"] for t in edges), default=0),
              edge_chunk_rows=log.settings["edge_chunk_rows"])
    if len(edges) != len(buckets):
        raise ContractError("Missing native edge partitions")
    nonempty = [t for t in edges if any(pq.ParquetFile(p).metadata.num_rows for p in t.data)]
    if not nonempty:
        return [], []
    components = run_stage("components", ConnectedComponentsStage(output_path=str(folder)), nonempty)
    return [p for task in nonempty for p in task.data], [p for task in components for p in task.data]


def _substring(db, component, readers, limit, folder):
    from nemo_curator.backends.base import BaseStageAdapter
    from nemo_curator.tasks import DocumentBatch

    from curator_pretrain.core.artifacts import table_from_rows
    from curator_pretrain.stages.s02_curation.substring_contract import SubstringBoundary

    stages = [SubstringBoundary(independent=True), *component.build(), SubstringBoundary(finalize=True, independent=True)]
    schema = pa.schema([("rid", pa.string()), ("removed", pa.bool_())])
    path = folder / "substring.parquet"
    active = []
    try:
        for stage in stages:
            if stage.resources.requires_gpu:
                raise ContractError("GPU substring requires a scheduled stream adapter")
            stage.setup_on_node()
            stage.setup()
            active.append(stage)
        with pq.ParquetWriter(path, schema, compression="zstd") as writer:
            for block, batch in groups(db, "SELECT * FROM matched ORDER BY block,pos", limit):
                docs = readers[batch[0]["source"]].recover(block)[0]
                rows = [dict(docs[r["pos"]], trace_clean_keep=r["rid"] == r["rep"] or r["exempt"],
                             trace_selection_reason="domain_fuzzy") for r in batch]
                value = DocumentBatch(dataset_name="substring", data=table_from_rows(rows))
                for stage in stages:
                    value, = BaseStageAdapter(stage).process_batch([value])
                result = value.to_pyarrow()
                if result["trace_record_id"].to_pylist() != [r["rid"] for r in batch]:
                    raise ContractError("Substring changed membership")
                writer.write_table(pa.table({"rid": result["trace_record_id"],
                                             "removed": result["trace_substring_removed"]}, schema=schema))
    finally:
        for stage in reversed(active):
            stage.teardown()
    view(db, "removed", [path])


def _signature_schema(params):
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_DEFAULT_MINHASH_FIELD as signature

    typ = pa.uint64() if NativeMinHashParams(**params).use_64_bit_hash else pa.uint32()
    return pa.schema([("rid", pa.string()), ("version", pa.string()), (signature, pa.list_(typ))])


def sign_range(log, devices, reader, scoped, domain, part):
    """Bind provisional signatures to the frozen member view before any LSH work."""
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_DEFAULT_MINHASH_FIELD as signature
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR as ident

    entry = log.verify(part)
    params = scoped.domain_execution["policy"]["dedup"]["minhash"]
    if domain not in entry["metadata"]["domains"] or not domain.replace("_", "").isalnum():
        raise ContractError("Unbound domain in provisional signatures")
    block = entry["key"][2]

    def emit(folder):
        domains = entry["metadata"]["domains"]
        path = part / ("routes.parquet" if len(domains) > 1 else "clean.parquet")
        with pq.ParquetFile(path) as parquet:
            fields = ["domain", "rid", "version", "pos"]
            subset = (parquet.read_row_group(domains.index(domain), columns=fields, use_threads=False)
                      if len(domains) > 1 else parquet.read(columns=fields, use_threads=False))
        if not len(subset) or not pc.all(pc.equal(subset["domain"], domain)).as_py():
            raise ContractError("Wrong declared domain contribution")
        docs = reader.project(block).take(subset["pos"])
        if (not docs["trace_record_id"].equals(subset["rid"])
                or not docs["trace_content_hash"].equals(subset["version"])):
            raise ContractError("Provisional signature input changed")
        work = pa.table({ident: subset["pos"], "text": docs["text"]})
        spec = {"minhash": params, "_origin": [reader.sid, block, domain]}
        for _, _, result in devices.map_batches("minhash", [(work, spec, domain)]):
            values = result[signature].combine_chunks()
            schema = _signature_schema(params)
            binding = NativeMinHashParams(**params)
            if (not work[ident].equals(result[ident]) or values.null_count or values.flatten().null_count
                    or values.type.value_type != schema.field(signature).type.value_type
                    or pc.any(pc.not_equal(pc.list_value_length(values), binding.num_perms)).as_py()):
                raise ContractError("Incomplete native signature map")
            log.table(folder, domain, pa.Table.from_arrays([
                subset["rid"], subset["version"], values.cast(schema.field(signature).type)], schema=schema))
        log.event("early_signatures", source=reader.sid, block=block, domain=domain, rows=len(subset))
        return dict(domain=domain, rows=len(subset), source=reader.sid)
    return log.build("provisional_signatures", [entry["seal"], domain, params], emit)


def sign_source(log, reader, scoped, domain, selected, parts):
    params = scoped.domain_execution["policy"]["dedup"]["minhash"]

    def emit(folder):
        files = []
        for part in parts:
            seal = log.verify(part)
            if (seal["name"] != "provisional_signatures" or seal["key"][1:] != [domain, params]
                    or seal["metadata"]["source"] != reader.sid):
                raise ContractError("Wrong MinHash policy or owner")
            files.append(part / (domain + ".parquet"))
        path = folder / "signatures.parquet"
        with log.sql() as db:
            routed_view(log, db, "survivors", [selected], domain, "clean-survivors.parquet", "rid,version,domain")
            if files:
                view(db, "early", files)
                output(db, path, "SELECT e.* FROM early e SEMI JOIN survivors USING(rid,version)")
            else:
                log.table(folder, "signatures", _signature_schema(params).empty_table())
            view(db, "frozen_signatures", [path])
            same(db, "survivors", "frozen_signatures")
            seen = db.execute("SELECT count(*) FROM frozen_signatures").fetchone()[0]
        log.event("signature_partition_ready", domain=domain, source=reader.sid, rows=seen)
        return dict(rows=seen, domain=domain, source=reader.sid)
    return log.build("signatures", [selected.to_dict(), domain, params], emit)


def domain_fuzzy(log, devices, readers, scoped, domain, sources, signed, *, scopes=None):
    from nemo_curator.stages.deduplication.fuzzy.utils import (
        CURATOR_DEFAULT_MINHASH_FIELD as signature,
        CURATOR_FUZZY_DUPLICATE_GROUP_FIELD as component,
    )
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR as ident
    from nemo_curator.tasks import FileGroupTask

    policy = scoped.domain_execution["policy"]["dedup"]
    params = NativeMinHashParams(**policy["minhash"])
    mode = log.settings["dedup_id_mode"]
    limit = log.settings["max_rows"]
    substring = scoped.components.get("substring")

    def produce(folder):
        scratch = log.temp / uuid.uuid4().hex
        scratch.mkdir()
        signatures = []
        with log.sql() as db:
            if scopes is not None:
                view(db,"domain_input",[directory(log.run,r)/"clean-survivors.parquet" for r in dict.fromkeys(sources)])
            else:
                routed_view(log, db, "domain_input", sources, domain, "clean-survivors.parquet",
                            "rid,version,domain,source,priority,shard,logical_pos,block,pos,exempt")
            count = number(db, folder, "domain_input", "fuzzy", mode, fuzzy=True, log=log)
            for part, parent in zip(signed, sources, strict=True):
                receipt=log.verify(part)
                owner=receipt["metadata"]["domain"] if scopes is not None else domain
                if receipt["key"] != [parent.to_dict(), owner, policy["minhash"]]:
                    raise ContractError("Signature scope changed before rebasing")
            view(db, "signatures", [p / "signatures.parquet" for p in signed])
            same(db, "signatures", "numbered")
            buffered, size = [], 0
            target = min(log.settings["minhash_bytes"], log.settings["writer_bytes"])

            def flush():
                nonlocal size
                if not buffered:
                    return
                path = scratch / ("signatures-" + str(len(signatures)) + ".parquet")
                with log.access("signature_write", reserve=size):
                    pq.write_table(pa.concat_tables(buffered), path, compression="zstd")
                log.count(signature_files=1, signature_batches=len(buffered),
                          signature_write_bytes=path.stat().st_size)
                signatures.append(FileGroupTask(data=[str(path)], dataset_name="domain_signatures",
                    _metadata={"num_hashes": params.num_perms, "minhash_field": signature, "storage_options": None}))
                buffered.clear()
                size = 0

            query = f"""SELECT numeric_id AS "{ident}",s."{signature}" FROM signatures s
                        JOIN numbered USING(rid,version)"""
            rows = max(1, min(limit, target // (params.num_perms * (8 if params.use_64_bit_hash else 4) + 16)))
            for batch in db.sql(query).fetch_record_batch(rows):
                result = pa.Table.from_batches([batch])
                charge = max(result.nbytes, result.get_total_buffer_size())
                if size + charge > target:
                    flush()
                buffered.append(result)
                size += charge
                if size >= target or len(buffered) >= log.settings["max_requests"]:
                    flush()
            flush()
        edges, labels = _components(log, scratch, signatures, params) if signatures else ([], [])
        with log.sql() as db:
            view(db, "numbered", [folder / "fuzzy-map.parquet"])
            if edges:
                view(db, "links", edges)
                view(db, "cc", labels)
                db.execute(f"""CREATE VIEW vertices AS SELECT {ident}_x AS numeric_id FROM links
                    UNION SELECT {ident}_y AS numeric_id FROM links""")
                db.execute(f"CREATE VIEW members AS SELECT {ident} AS numeric_id,{component} AS cluster FROM cc")
                same(db, "vertices", "members", "numeric_id")
                reject(db, "SELECT * FROM members ANTI JOIN numbered USING(numeric_id)", "Invalid CC vertex")
                reject(db, "SELECT * FROM members WHERE cluster IS NULL", "Missing CC label")
                largest = db.execute("SELECT max(n) FROM (SELECT count(*) n FROM members GROUP BY cluster)").fetchone()[0]
                log.event("fuzzy_components", domain=domain, largest=largest)
                db.execute("""CREATE VIEW leaders AS SELECT numeric_id,cluster,
                    min(numeric_id) OVER (PARTITION BY cluster) AS leader FROM members""")
            else:
                db.execute("""CREATE VIEW leaders AS SELECT 0::BIGINT AS numeric_id,
                    0::BIGINT AS "cluster", 0::BIGINT AS leader WHERE false""")
            db.execute("""CREATE VIEW matched AS SELECT n.*,l.cluster,r.rid AS rep
                FROM numbered n LEFT JOIN leaders l ON n.numeric_id=l.numeric_id
                JOIN numbered r ON r.numeric_id=coalesce(l.leader,n.numeric_id)""")
            if scopes is not None:
                output(db,folder/"components.parquet","SELECT * EXCLUDE(rep) FROM matched ORDER BY cluster NULLS LAST,numeric_id")
                return dict(scope=domain,rows=count,signatures=len(signatures),edge_files=len(edges))
            if edges:
                reject(db, """SELECT rid FROM (SELECT rid,rep,
                    arg_min(rid,row(priority,source,shard,logical_pos,rid)) OVER (PARTITION BY cluster) AS expected
                    FROM matched WHERE cluster IS NOT NULL) WHERE rep IS DISTINCT FROM expected""",
                    "Fuzzy representative differs from logical shard order")
            if substring:
                _substring(db, substring[0], readers, limit, folder)
            else:
                db.execute("CREATE VIEW removed AS SELECT rid,false AS removed FROM numbered")
            output(db, folder / "fuzzy.parquet", """SELECT rid,version,domain,source,cluster,rep AS fuzzy_rep,
                exempt AND rep<>rid AS retained,removed FROM matched JOIN removed USING(rid) ORDER BY source,numeric_id""")
            view(db, "results", [folder / "fuzzy.parquet"])
            same(db, "numbered", "results")
        return {"domain": domain, "rows": count, "signatures": len(signatures), "edge_files": len(edges)}
    if scopes is None:
        return material(log,"domain_fuzzy",[domain,mode,policy,scoped.domain_execution["recipe"]],sources,produce)

    from .verification import verify
    from curator_pretrain.core.contracts import digest
    parents=list(dict.fromkeys(sources))
    candidate=material(log,"fuzzy_candidates",[domain,mode,policy["minhash"]],parents,produce)
    config=log.run.config
    def check(folder):
        with log.sql() as db:
            view(db,"components",[directory(log.run,candidate)/"components.parquet"])
            db.execute("CREATE VIEW verification_input AS SELECT *,false AS blocked,false AS guard FROM components")
            stats=verify(log,db,readers,folder)
            db.execute("CREATE VIEW verified_members AS SELECT c.*,v.verified_rep AS rep FROM components c JOIN verified v USING(rid,version)")
            paths=[]
            for d in sorted(scopes):
                if domain!="global" and d!=domain:
                    continue
                if not d.replace("_","").isalnum():
                    raise ContractError("Unbound substring route")
                db.execute(f"CREATE OR REPLACE VIEW matched AS SELECT * FROM verified_members WHERE domain='{d}'")
                extra=scopes[d].components.get("substring")
                path=folder/("removed-"+d+".parquet")
                if extra and db.sql("SELECT count(*) FROM matched").fetchone()[0]:
                    target=folder/d
                    target.mkdir()
                    _substring(db,extra[0],readers,limit,target)
                    output(db,path,"SELECT * FROM removed")
                else:
                    output(db,path,"SELECT rid,false AS removed FROM matched")
                paths.append(path)
            view(db,"substring_results",paths)
            same(db,"substring_results","components","rid")
            output(db,folder/"fuzzy.parquet","""SELECT c.rid,c.version,c.domain,c.source,c.cluster,c.numeric_id,
                v.verified_rep AS fuzzy_rep,v.protected AS retained,v.review,v.verification_reason,v.policy,m.removed
                FROM components c JOIN verified v USING(rid,version) JOIN substring_results m USING(rid)
                ORDER BY c.source,c.numeric_id""")
            view(db,"results",[folder/"fuzzy.parquet"])
            same(db,"components","results","rid,version,domain")
            seen=[r[0] for r in db.sql("SELECT DISTINCT domain FROM components ORDER BY domain").fetchall()]
            return dict(domain=domain,domains=seen,scope_id=candidate.manifest_sha256,
                candidate=candidate.to_dict(),verification=digest(config["domain_hooks"]),stats=stats)
    return material(log,"global_fuzzy" if domain=="global" else "domain_fuzzy",
        [domain,config["domain_hooks"],config["verification_limits"]],[candidate],check)
