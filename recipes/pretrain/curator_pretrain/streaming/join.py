# SPDX-License-Identifier: Apache-2.0
"""Resolve representative chains on narrow projections. Never traverse a row at a time via SQL."""
from __future__ import annotations

import uuid

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.material import directory, material, output, reject, same, view


def protection_groups(log, exact):
    with log.sql() as db:
        view(db, "x", [directory(log.run, exact) / "exact.parquet"])
        return [tuple(s.split("+")) for (s,) in db.sql(
            "SELECT DISTINCT protection FROM x WHERE contains(protection,'+') ORDER BY 1").fetchall()]


def _decide(db, path, limit, inherited, prefix="",log=None, gpu_prepared: bool = False):  # noqa: PLR0913
    """Columnar equivalent of independent_selection._vote for the single-primary contract."""
    base = f"""SELECT s.rid,s.domain,s.role,e.global_id,e.protection,e.exact_rep,
               f.fuzzy_rep,f.retained,f.removed,m.result,
               s.rid<>e.exact_rep AS ex,s.rid<>f.fuzzy_rep AS fz,
               string_split(e.protection,'+') AS protected
               FROM {prefix}selected s JOIN {prefix}exacts e USING(rid,version)
               JOIN {prefix}fuzzy f USING(rid,version,domain)
               LEFT JOIN {prefix}marks m ON m.rid=s.rid AND m.version=s.version AND m.scope=e.protection"""
    if log is not None:
        from .candidates import gpu_votes
        gpu_votes(log,db,inherited)
    if log is not None or gpu_prepared:
        base="SELECT *,string_split(protection,'+') AS protected FROM gpu_votes"
    db.execute("CREATE OR REPLACE TEMP VIEW vote_input AS " + base)
    reject(db, """SELECT rid FROM vote_input WHERE domain IS NULL OR protected IS NULL
        OR NOT list_contains(protected,domain) OR coalesce(exact_rep,'')=''
        OR coalesce(fuzzy_rep,'')='' OR retained IS NULL OR global_id IS NULL
        OR (result IS NOT NULL AND result.contaminated IS NULL)""", "Invalid representative or protection evidence")
    review = "false" if inherited == "union" else "len(protected)>1"
    votes = f"""WITH candidates AS (
        SELECT *,fz AND NOT retained AS substantive,{review} AS undecided,
               CASE WHEN ex THEN exact_rep WHEN fz AND NOT retained THEN fuzzy_rep END AS target
        FROM vote_input)
        SELECT rid, CASE WHEN undecided OR result IS NULL THEN 'pending'
                   WHEN result.contaminated OR removed THEN 'exclude'
                   WHEN target IS NOT NULL THEN 'duplicate' ELSE 'keep' END AS state,
               target AS next_id,NOT retained AND (NOT ex OR NOT substantive OR exact_rep=fuzzy_rep) AS safe,
               global_id AS priority,role,"""
    if log is not None or gpu_prepared:
        votes="SELECT rid,state,target AS next_id,safe,global_id AS priority,role,"
    query=votes+"""CAST(to_json(struct_pack(
                   trace_record_id := rid,trace_exact_representative := exact_rep,
                   trace_fuzzy_representatives := CASE WHEN substantive THEN [fuzzy_rep] ELSE [] END,
                   trace_exact_protection_domains := protected, trace_representative_next := target,
                   trace_decon_result := result,
                   trace_decision_reasons := list_filter([
                     CASE WHEN undecided THEN 'exact_scope_pending_review' END,
                     CASE WHEN result IS NULL THEN 'joint_eval_missing' END,
                     CASE WHEN ex THEN 'exact_duplicate' END,
                     CASE WHEN result.contaminated THEN 'eval_feature_overlap' END,
                     CASE WHEN substantive THEN 'fuzzy_duplicate' WHEN fz THEN 'fuzzy_retained_by_profile' END,
                     CASE WHEN removed THEN 'substring_exclusion' END], x -> x IS NOT NULL)
               )) AS VARCHAR) AS attrs FROM """+("vote_input" if log is not None or gpu_prepared else "candidates")
    schema = pa.schema([
        ("rid", pa.string()), ("state", pa.string()), ("next_id", pa.string()),
        ("safe", pa.bool_()), ("priority", pa.int64()), ("role", pa.string()), ("attrs", pa.large_string()),
    ])
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        for batch in db.sql(query).fetch_record_batch(limit):
            writer.write_table(pa.Table.from_batches([batch]).cast(schema))


def _partition_vote(root, member, names, destination, limit, protection, db):
    for name in names:
        files = sorted((root / name / member).glob("*.parquet"))
        if not files and name == "marks":
            files = [root / "empty-marks.parquet"]
        view(db, "p_" + name, files)
    _decide(db, destination, limit, protection, prefix="p_")
    view(db, "p_votes", [destination])
    same(db, "p_votes", "p_selected", "rid")
    return db.execute("SELECT count(*) FROM p_votes").fetchone()[0]


def _remote_vote(root, member, names, attempt, owner, settings, protection):
    """Only immutable file references cross Ray. Workers never sign or publish receipts."""
    import time

    import duckdb
    import ray
    from threadpoolctl import threadpool_limits

    started = time.monotonic()
    marker = root.parent / "_OWNER"
    if marker.read_text() != owner or attempt.parent != root:
        raise ContractError("Remote vote cannot prove shared scratch ownership")
    attempt.mkdir()
    output_path = attempt / "votes.parquet"
    with threadpool_limits(limits=1), duckdb.connect(config={
        "threads": "1", "preserve_insertion_order": "false",
        "temp_directory": str(attempt / "sort"),
        "memory_limit": str(settings["reducer_memory_bytes"]) + "B",
        "max_temp_directory_size": str(settings["reducer_spill_bytes"]) + "B",
    }) as db:
        rows = _partition_vote(root, member, names, output_path, settings["max_rows"], protection, db)
    if marker.read_text() != owner:
        raise ContractError("Remote vote lost ownership before handoff")
    return rows, ray.get_runtime_context().get_node_id(), time.monotonic() - started


def _vote_partitions(log, db, folder, protection, inputs):
    """Partition by permanent ID before attaching attributes. Numerical scopes never mix."""
    from curator_pretrain.infra.cudf_partitions import enabled as partition_enabled
    from curator_pretrain.infra.cudf_partitions import vote

    if partition_enabled(log, "vote"):
        vote(log, db, folder, protection, inputs)
        return
    limit = log.settings["max_rows"]
    rows = db.execute("SELECT count(*) FROM selected").fetchone()[0]
    target = log.settings["join_partition_rows"]
    buckets = min(log.settings["join_max_partitions"], max(1, (rows + target - 1) // target))
    if buckets == 1:
        from .candidates import enabled
        use_gpu = enabled(log, rows)
        _decide(db, folder / "votes.parquet", limit, protection, log=log if use_gpu else None)
        log.event("candidate_execution", operator="vote", actual_backend="cudf" if use_gpu else "duckdb", rows=rows)
        view(db, "votes", [folder / "votes.parquet"])
        return
    root = log.temp / uuid.uuid4().hex
    root.mkdir()
    # Partition files are expendable. Committed results are independently recoverable by scope and ID.
    columns = {"selected": "rid,version,domain,role", "exacts": "*", "fuzzy": "*", "marks": "*"}
    # Per-connection fan-out was reserved by Ledger.sql().
    for name, projection in columns.items():
        relation = db.sql(f"""SELECT {projection},md5_number_lower(rid)%{buckets} AS bucket FROM {name}""")
        relation.write_parquet(str(root / name), compression="zstd", partition_by=["bucket"])
    output(db, root / "empty-marks.parquet", "SELECT * FROM marks WHERE false")
    import ray
    from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

    members = sorted((root / "selected").glob("bucket=*"))
    # The input connection retains one memory budget. Leave it idle during remote votes.
    # With a single memory slot, reuse that connection sequentially instead.
    width = min(len(members), log.settings["reducer_workers"] - 1,
                log.settings["ray_cpus"] - log.settings["gpu_workers"],
                int(ray.cluster_resources().get("CPU", 0)) - log.settings["gpu_workers"])
    worker = ray.remote(num_cpus=1, max_retries=0)(_remote_vote) if width > 0 else None

    def commit(part):
        bucket = int(part.name.split("=")[1])
        key = ["md5-low64-v1", inputs, protection, buckets, bucket]

        def compute(dst):
            output_path = dst / "votes.parquet"
            if worker is None:
                size = _partition_vote(root, part.name, tuple(columns), output_path, limit, protection, db)
            else:
                attempt = root / uuid.uuid4().hex
                handle = worker.remote(root, part.name, tuple(columns), attempt, log.owner, log.settings, protection)
                try:
                    size, node, elapsed = ray.get(handle, timeout=log.settings["partition_timeout_s"])
                except ray.exceptions.GetTimeoutError:
                    ray.cancel(handle, force=True)
                    raise
                if (root.parent / "_OWNER").read_text() != log.owner:
                    raise ContractError("Lost partition owner at handoff")
                path = attempt / "votes.parquet"
                if path.is_symlink() or path.resolve().parent != attempt.resolve():
                    raise ContractError("Untrusted remote partition output")
                with pq.ParquetFile(path) as votes:
                    if votes.metadata.num_rows != size:
                        raise ContractError("Remote partition count changed")
                path.rename(output_path)
                log.event("partition_ready", node=str(node), bucket=bucket, rows=size, elapsed_s=elapsed)
            return {"rows": size}

        result = log.build("decision_partition", key, compute)
        receipt = log.verify(result)
        return result / "votes.parquet", {"bucket": bucket, "partitions": buckets,
                                          "seal": receipt["seal"], **receipt["metadata"]}

    results = []
    if worker is None:
        results = [commit(part) for part in members]
    else:
        # CPU-only votes may run while other scopes are still consuming resident GPU actors.
        with ThreadPoolExecutor(width) as pool:
            remaining = iter(members)
            active = {pool.submit(commit, next(remaining)) for _ in range(width)}
            while active:
                done, active = wait(active, return_when=FIRST_COMPLETED)
                for future in done:
                    results.append(future.result())
                    part = next(remaining, None)
                    if part is not None:
                        active.add(pool.submit(commit, part))
    results.sort(key=lambda pair: pair[1]["bucket"])
    partitions = [p for p, _ in results]
    index = [row for _, row in results]
    log.event("candidate_execution", operator="vote", actual_backend="duckdb", rows=rows,
              partitions=len(results), dispatch="ray" if worker else "driver")
    if sum(row["rows"] for row in index) != rows:
        raise ContractError("Missing or overlapping Build L2 partitions")
    log.table(folder, "partition-index", pa.Table.from_pylist(index))
    view(db, "partition_votes", partitions)
    output(db, folder / "votes.parquet", "SELECT * FROM partition_votes")
    view(db, "votes", [folder / "votes.parquet"])
    # Only the scratch directory created above is expendable. Its committed receipts are elsewhere.
    import shutil

    shutil.rmtree(root)


def _resolve(log, db, scratch, destination):
    from curator_pretrain.streaming.narrow import distribute

    # After >=N steps each path ends at a terminal, a missing node, or a cycle.
    # Inspect only the cycle's own eligibility and minimum, never the incoming tail.
    count = db.execute("SELECT count(*) FROM votes").fetchone()[0]
    plan = getattr(log, "schedule_plan", None)
    local = plan is not None and plan.request.local_join and count <= log.settings["join_partition_rows"]
    log.event("reconcile_storage", rows=count, threshold=log.settings["join_partition_rows"],
              storage="duckdb_temp" if local else "parquet")
    if local:
        # DuckDB's configured memory and temporary spill bounds apply to these tables.
        log.event("p0_reconcile_local_temp", rows=count)
        db.execute("""CREATE TEMP TABLE p0_jump AS SELECT rid,CASE WHEN state='duplicate' THEN next_id ELSE rid END AS target,
        priority AS best,safe AND role='candidate' AS eligible,state='duplicate' AS moving FROM votes""")
        db.execute("CREATE TEMP VIEW jump AS SELECT * FROM p0_jump")
        for _ in range(max(0, count - 1).bit_length()):
            if db.execute("SELECT 1 FROM jump WHERE moving LIMIT 1").fetchone() is None:
                break
            db.execute("""CREATE TEMP TABLE p0_jump_next AS SELECT j.rid,k.target,least(j.best,k.best) AS best,
                 j.eligible AND k.eligible AS eligible,k.moving AS moving
                 FROM jump j LEFT JOIN jump k ON j.target=k.rid""")
            db.execute("DROP VIEW jump")
            db.execute("DROP TABLE p0_jump")
            db.execute("ALTER TABLE p0_jump_next RENAME TO p0_jump")
            db.execute("CREATE TEMP VIEW jump AS SELECT * FROM p0_jump")
        db.execute("CREATE TEMP VIEW tail AS SELECT * FROM p0_jump")
    else:
        path = scratch / (uuid.uuid4().hex + ".parquet")
        output(db, path, """SELECT rid,CASE WHEN state='duplicate' THEN next_id ELSE rid END AS target,
            priority AS best,safe AND role='candidate' AS eligible,state='duplicate' AS moving FROM votes""")
        for _ in range(max(0, count - 1).bit_length()):
            view(db, "jump", [path])
            if db.execute("SELECT 1 FROM jump WHERE moving LIMIT 1").fetchone() is None:
                break
            new = scratch / (uuid.uuid4().hex + ".parquet")
            if not distribute(log, db, count, "jump", "jump", "target", "rid", "jump", new):
                output(db, new, """SELECT j.rid,k.target,least(j.best,k.best) AS best,
                     j.eligible AND k.eligible AS eligible,k.moving AS moving
                     FROM jump j LEFT JOIN jump k ON j.target=k.rid""")
            path.unlink()
            path = new
        view(db, "tail", [path])
    output(db, destination, """WITH resolved AS (
        SELECT v.*,CASE WHEN v.state='keep' THEN v.rid
                  WHEN v.state<>'duplicate' THEN NULL
                  WHEN t.state='keep' THEN t.rid
                  WHEN t.state='duplicate' AND cycle.eligible THEN best.rid END AS terminal,
               CASE WHEN t.state='duplicate' AND cycle.eligible THEN
                        CASE WHEN best.rid=v.rid THEN 'representative_reselected' END
                    WHEN t.state='duplicate' THEN 'representative_cycle_pending_review'
                    WHEN v.state='duplicate' AND t.rid IS NULL THEN 'missing_representative'
                    WHEN v.state='duplicate' AND t.state<>'keep' THEN 'representative_unavailable' END AS note
        FROM votes v JOIN tail j USING(rid) LEFT JOIN votes t ON t.rid=j.target
        LEFT JOIN tail cycle ON cycle.rid=j.target LEFT JOIN votes best ON best.priority=cycle.best)
        SELECT r.*,s.version,s.source,s.snapshot,s.domain,s.block,s.pos,s.label_pin,s.label_mode,s.locator,
            CASE WHEN state='duplicate' AND terminal IS NULL THEN 'pending'
                 WHEN state='duplicate' AND terminal=rid THEN 'keep'
                 WHEN state='duplicate' THEN 'exclude' ELSE state END AS action
        FROM resolved r JOIN selected s USING(rid)""")
    if local:
        db.execute("DROP VIEW tail")
        db.execute("DROP VIEW jump")
        db.execute("DROP TABLE p0_jump")
    else:
        path.unlink()


def vote_scope(log, domain, scope, selection, exact, fuzzy, mark):
    """An ordinary domain and each of its inherited protections close independently."""
    protection = log.run.config["domain_routing"].get("exact_protection", "pending_review")
    inputs = [p.manifest_sha256 for p in (selection, exact, fuzzy, mark)]
    name = "+".join(scope)
    source = log.run.store.verify(selection)["metadata"]["proof"]["source"]
    evidence = log.run.store.verify(mark)["metadata"]
    if (evidence["material"] != "mark_partition" or evidence["proof"]["scope"] != name
            or evidence["proof"]["source"] != source):
        raise ContractError("Wrong source or scope for the partition vote")
    key = [domain, name, protection, inputs, source]
    def produce(folder):
        from curator_pretrain.streaming.material import routed_view
        with log.sql() as db:
            routed_view(log, db, "eligible", [selection], domain, "clean-survivors.parquet",
                        "rid,version,domain,source,priority,shard,logical_pos,block,pos,exempt,role")
            view(db, "all_exact", [directory(log.run, exact) / "exact.parquet"])
            # Both projections are source-clustered. Restrict scans before physical ID partitioning.
            view(db, "all_fuzzy", [directory(log.run, fuzzy) / "fuzzy.parquet"])
            db.execute("""CREATE TEMP TABLE exacts AS SELECT * FROM all_exact
                          SEMI JOIN eligible USING(rid,version) WHERE source=?""", [source])
            db.execute("CREATE TEMP TABLE fuzzy AS SELECT * FROM all_fuzzy WHERE source=?", [source])
            view(db, "marks", [directory(log.run, mark) / "mark.parquet"])
            bound = "AND e.protection=?" if protection == "union" else ""
            db.execute(f"""CREATE TEMP TABLE selected AS SELECT s.* FROM eligible s JOIN exacts e
                           USING(rid,version) WHERE s.domain=? {bound}""", [domain, name] if bound else [domain])
            if protection == "union":
                reject(db, """SELECT s.rid FROM selected s JOIN exacts e USING(rid,version)
                    ANTI JOIN marks m ON m.rid=s.rid AND m.version=s.version AND m.scope=e.protection""",
                    "Incomplete protection group")
            _vote_partitions(log, db, folder, protection, key)
            same(db, "votes", "selected", "rid")
            output(db, folder / "closed.parquet", """SELECT s.rid,s.version,s.source,s.block,s.pos,v.state,v.attrs
                   FROM votes v JOIN selected s USING(rid) WHERE v.role='candidate' AND v.state='keep'""")
            return dict(source=source, domain=domain, scope=name, rows=db.sql("SELECT count(*) FROM votes").fetchone()[0])
    return log.build("scope_vote", key, produce)


def reconcile(log, ranges, logical, exact, fuzzy, marks, votes, readers=None):
    protection = log.run.config["domain_routing"].get("exact_protection", "pending_review")
    def produce(folder):
        plan = getattr(log, "schedule_plan", None)
        threads = plan.sql_threads if plan else 1
        with log.sql(threads=threads) as db:
            late = getattr(log, "private_late_cpu", None)
            if late is not None:
                threads = late.reconcile(log, db)
            log.event("p0_reconcile_threads", threads=threads)

            def read(name, refs, path):
                view(db, name, [directory(log.run, ref) / path for ref in refs])
            read("raw_clean", ranges, "clean.parquet")
            read("selected", logical, "clean-survivors.parquet")
            read("selection", logical, "clean-selection.parquet")
            read("exacts", [exact], "exact.parquet")
            read("fuzzy", fuzzy, "fuzzy.parquet")
            read("marks", marks, "mark.parquet")
            same(db, "raw_clean", "selection")
            same(db, "raw_clean", "exacts")
            same(db, "selected", "fuzzy", "rid,version,domain")
            db.execute("CREATE VIEW ordinary AS SELECT * FROM marks WHERE NOT contains(scope,'+')")
            same(db, "(SELECT rid,version,domain AS scope FROM raw_clean)", "ordinary", "rid,version,scope")
            reject(db, "SELECT rid,scope FROM marks GROUP BY rid,scope HAVING count(*)<>1", "Repeated Mark")
            reject(db, """SELECT e.rid FROM exacts e ANTI JOIN selected s ON e.exact_rep=s.rid""",
                   "Global Exact elected an unavailable local duplicate")
            if protection == "union":
                same(db, "(SELECT rid,version,protection AS scope FROM exacts WHERE contains(protection,'+'))",
                     "(SELECT * FROM marks WHERE contains(scope,'+'))", "rid,version,scope")
            # A vote can predate the Mark aggregate. Require the exact partition receipt in
            # that aggregate's signed inputs. A same-shaped replacement is not sufficient.
            partitions = {}
            for ref in marks:
                doc = log.run.store.verify(ref)
                mark_proof = doc["metadata"]["proof"]
                pins = {p["manifest_sha256"] for p in doc["inputs"]}
                for source, sha in mark_proof["partitions"].items():
                    binding = source, mark_proof["scope"]
                    if binding in partitions or sha not in pins:
                        raise ContractError(f"Unbound or repeated Mark partition {binding}")
                    partitions[binding] = sha
            chosen = {log.run.store.verify(p)["metadata"]["proof"]["source"]: p.manifest_sha256 for p in logical}
            domains = {log.run.store.verify(p)["metadata"]["proof"]["domain"]: p.manifest_sha256 for p in fuzzy}
            if log.run.config.get("pipeline_mode"):
                if len(fuzzy)!=1 or "global" not in domains:
                    raise ContractError("Product requires one complete global candidate receipt")
                domains=dict.fromkeys(log.run.config["domain_hooks"],domains["global"])
            seen = set()
            for part in votes:
                record = log.verify(part)
                domain, scope, policy, inputs, source = record["key"]
                instance = source, domain, scope
                if (record["name"] != "scope_vote" or policy != protection or instance in seen
                        or domain not in scope.split("+") or inputs != [chosen[source], exact.manifest_sha256,
                            domains[domain], partitions[source, scope]]):
                    raise ContractError(f"Detached or mismatched scope vote {instance}")
                seen.add(instance)
            view(db, "votes", [part / "votes.parquet" for part in votes])
            if log.run.config.get("pipeline_mode"):
                from .verification import recheck
                recheck(log,db,readers,folder)
            output(db, folder / "votes.parquet", "SELECT * FROM votes")
            log.table(folder, "vote-index", pa.Table.from_pylist([
                {"source": item["metadata"]["source"], "domain": item["metadata"]["domain"],
                 "scope": item["metadata"]["scope"],
                 "rows": item["metadata"]["rows"], "seal": item["seal"]}
                for item in (log.verify(p) for p in votes)]))
            same(db, "votes", "selected", "rid")
            _resolve(log, db, log.temp, folder / "decisions.parquet")
            view(db, "resolved", [folder / "decisions.parquet"])
            same(db, "resolved", "selected")
            output(db, folder / "pending.parquet", "SELECT * FROM resolved WHERE action='pending'")
            reject(db, """SELECT r.rid FROM resolved r LEFT JOIN resolved t ON r.terminal=t.rid
                WHERE r.terminal IS NOT NULL AND (t.rid IS NULL OR t.action<>'keep')""", "Unsafe representative")
            output(db, folder / "locals.parquet", """SELECT r.*,s.local_rep FROM raw_clean r
                   JOIN selection s USING(rid,version) WHERE NOT s.selected""")
            return {role: {action: count for action,count in db.execute(
                "SELECT action,count(*) FROM resolved WHERE role=? GROUP BY action", [role]).fetchall()}
                for role in ("candidate", "reference")}

    parents = [*ranges, *logical, exact, *fuzzy, *marks]
    return material(log, "decisions", [protection, log.settings["join_partition_rows"],
                                      log.settings["join_max_partitions"]], parents, produce)
