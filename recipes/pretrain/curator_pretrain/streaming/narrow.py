# SPDX-License-Identifier: Apache-2.0
"""Partition large rank and representative joins. Only references and counts cross Ray."""
from __future__ import annotations

import shutil
import time
import uuid

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.streaming.material import output, view


def _reduce(root, token, options, left, right, operation, destination):
    import duckdb
    import ray
    from threadpoolctl import threadpool_limits

    marker = root.parent / "_OWNER"
    if marker.read_text() != token or destination.parent != root:
        raise ContractError("Stale narrow partition owner")
    started = time.monotonic()
    with threadpool_limits(limits=1), duckdb.connect(config={
        "threads": "1", "preserve_insertion_order": "false",
        "memory_limit": str(options["reducer_memory_bytes"]) + "B",
        "max_temp_directory_size": str(options["reducer_spill_bytes"]) + "B",
        "temp_directory": str(root / (destination.stem + "-sort")),
    }) as db:
        db.execute(f"SET partitioned_write_max_open_files={int(options['open_files'])}")
        view(db, "lhs", left)
        view(db, "rhs", right)
        if operation == "jump":
            # An absent target must stay in the result so final resolution can flag it.
            query = """SELECT j.rid,k.target,least(j.best,k.best) AS best,
                j.eligible AND k.eligible AS eligible,k.moving AS moving
                FROM lhs j LEFT JOIN rhs k ON j.target=k.rid"""
        else:
            interval, order = operation
            query = f"""SELECT l.*,CAST(i.prefix::HUGEINT+row_number() OVER (
                         PARTITION BY {interval} ORDER BY {order})-1 AS BIGINT) AS numeric_id
                         FROM lhs l JOIN rhs i USING({interval})"""
        output(db, destination, query)
        view(db, "emitted", [destination])
        n = db.execute("SELECT count(*) FROM emitted").fetchone()[0]
        if db.execute("SELECT count(*) FROM lhs").fetchone()[0] != n:
            raise ContractError("Lost or multiplied partition rows")
    if marker.read_text() != token:
        raise ContractError("Partition owner changed during reduction")
    return n, str(ray.get_runtime_context().get_node_id()), time.monotonic()-started


def distribute(log, db, count, left, right, left_key, right_key, operation, destination):
    """Return False for the bounded local path. Never schedule a task holding an idle GPU."""
    options = log.settings
    size = options["join_partition_rows"]
    bucket_count = min(options["join_max_partitions"], (count + size - 1) // size)
    if bucket_count < 2 or options["reducer_workers"] < 2:
        return False
    import ray

    width = min(options["reducer_workers"]-1,
                min(options["ray_cpus"], int(ray.cluster_resources().get("CPU", 0))) - options["gpu_workers"],
                max(1, options["open_files"] // 3))
    if width < 1:
        return False
    root = log.temp / uuid.uuid4().hex
    root.mkdir()
    for name, table, key in (("l", left, left_key), ("r", right, right_key)):
        # A null pointer represents a missing node, not an empty contribution.
        q = f"SELECT *,coalesce(hash({key}),0)%{bucket_count} AS bucket FROM {table}"
        with log.access("partition_scatter"):
            db.sql(q).write_parquet(str(root / name), compression="zstd", partition_by=["bucket"])
    empty = root / "empty.parquet"
    output(db, empty, f"SELECT * FROM {right} WHERE false")
    members = iter(sorted((root / "l").glob("bucket=*")))
    worker = ray.remote(num_cpus=1, max_retries=0)(_reduce)
    pending, paths, received = {}, [], 0
    try:
        while True:
            while len(pending) < width:
                part = next(members, None)
                if part is None:
                    break
                path = root / (part.name + ".parquet")
                lhs = sorted(part.glob("*.parquet"))
                rhs = sorted((root / "r" / part.name).glob("*.parquet")) or [empty]
                job = worker.remote(root, log.owner, options, lhs, rhs, operation, path)
                pending[job] = path
            if not pending:
                break
            start = time.monotonic()
            done, _ = ray.wait(list(pending), num_returns=1, timeout=options["partition_timeout_s"])
            if not done:
                raise ContractError("Narrow reduction exceeded partition_timeout_s")
            job, = done
            path = pending.pop(job)
            n, node, elapsed = ray.get(job)
            if (path.is_symlink() or path.resolve().parent != root.resolve()
                    or (log.temp / "_OWNER").read_text() != log.owner):
                raise ContractError("Partition path or producer changed")
            received += n
            paths.append(path)
            log.event("narrow_partition", node=node, rows=n, operation=str(operation),
                      partition=path.stem, elapsed_s=elapsed, wait_s=time.monotonic()-start,
                      written_bytes=path.stat().st_size)
    finally:
        for job in pending:
            ray.cancel(job, force=True)
    if received != count:
        raise ContractError("Narrow partition coverage changed")
    view(db, "completed_parts", paths)
    output(db, destination, "SELECT * FROM completed_parts")
    db.execute("DROP VIEW completed_parts")
    shutil.rmtree(root)
    return True
