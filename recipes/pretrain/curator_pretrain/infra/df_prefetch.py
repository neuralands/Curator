# SPDX-License-Identifier: Apache-2.0
"""Bounded speculative DF feature extraction; only the sealed sample can authorize counts."""

from __future__ import annotations

import asyncio
import os
import time
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.streaming.material import output, reject, view


def enabled(log):
    config = log.run.config
    return (
        os.environ.get("CURATOR_P0_DF_PREFETCH") == "1"
        and config.get("pipeline_mode") == "product"
        and config["evaluation"]["mode"] == "diagnostic"
        and config["automation"]["cache_mode"] == "off"
        and config.get("df_view", "D0") == "D0"
        and not log.run.resuming
        and log.settings["audit_mode"] != "off"
    )


class Budget:
    """A single job-wide allowance for extra work, independent of input corpus size."""

    def __init__(self, log):
        opts = log.settings
        self.rows = opts["max_rows"] * opts["ready_batches"] * 4
        self.input_bytes = min(opts["memory_bytes"] // 4, opts["spill_bytes"] // 8)
        self.output_bytes = min(opts["writer_bytes"] * 4, opts["spill_bytes"] // 16)
        self.group_bytes = opts["ready_bytes"] // max(2, opts["gpu_workers"])
        self.lock = Lock()

    def reserve(self, rows=0, input_bytes=0, output_bytes=0):
        with self.lock:
            if rows > self.rows or input_bytes > self.input_bytes or output_bytes > self.output_bytes:
                return False
            self.rows -= rows
            self.input_bytes -= input_bytes
            self.output_bytes -= output_bytes
            return True


async def collect(engine, sid, policy, bloom, base):
    """Start at the Bloom barrier and follow the ordered range handoff while baseline closes."""
    log = engine.log
    if not enabled(log) or base.done():
        return []
    (reader,) = await engine.dependency("df_prefetch_source:" + sid, engine.openings[sid])
    if hasattr(reader, "base"):
        return []
    budget = engine.df_prefetch_budget
    if budget is None:
        return []
    from curator_pretrain.streaming.evaluation import device_spec

    spec = await engine.call("df_prefetch", device_spec, log, policy, bloom)
    pieces = []
    offset = cursor = 0
    width = min(12, log.settings["ready_batches"], log.settings["open_files"] // 3)
    max_frames = log.settings["ready_batches"] * 128
    while not base.done() and cursor < max_frames:
        notice = engine.df_notices.setdefault(sid, asyncio.Event())
        parts = list(islice(engine.assigned[sid, "baseline"], cursor, min(max_frames, cursor + width)))
        if parts and (len(parts) >= width or sid in engine.df_input_closed):
            part, offset, limited = await engine.call(
                "df_prefetch", extract, log, engine.devices, reader, policy, bloom, parts, budget, offset, spec
            )
            cursor += len(parts)
            if part is not None:
                pieces.append(part)
            if limited:
                break
            continue
        signal = asyncio.create_task(notice.wait())
        try:
            await asyncio.wait((signal, base), return_when=asyncio.FIRST_COMPLETED)
        finally:
            if not signal.done():
                signal.cancel()
            await asyncio.gather(signal, return_exceptions=True)
    log.event("p0_df_prefetch_ready", source=sid, groups=len(pieces), rows=offset)
    return pieces


def extract(log, devices, source, policy, bloom, frames, budget, offset, spec):
    from curator_pretrain.streaming.evaluation import PAIR

    start = time.monotonic()
    first = offset
    requests, coverage, seals = [], [], []
    limited = False
    group_bytes = 0
    for part in frames:
        receipt = log.verify(part)
        rows = pq.ParquetFile(part / "baseline.parquet").read(
            columns=["rid", "version", "block", "pos"], use_threads=False
        )
        if len(rows) != receipt["metadata"]["baseline"]:
            raise ContractError("Early DF frame coverage differs from its range seal")
        if not len(rows):
            continue
        block = receipt["key"][2]
        if pc.any(pc.not_equal(rows["block"], block)).as_py():
            raise ContractError("Early DF frame contains a different content block")
        with source.cache.lock:
            resident = (block, 1) in source.cache.columns
        if not resident:
            log.count(p0_df_prefetch_cache_misses=1)
            continue
        entries = rows.to_pylist()
        docs = source.projected_rows(block, entries, side=1)
        if docs["text"].null_count or pc.any(pc.equal(docs["text"], "")).as_py():
            raise ContractError("Empty baseline DF document")
        charge = docs["text"].get_total_buffer_size()
        if group_bytes + charge > budget.group_bytes:
            # Other frames remain eligible for the authoritative DF pass.
            limited = True
            break
        if not budget.reserve(rows=len(rows), input_bytes=charge):
            limited = True
            break
        group_bytes += charge
        ordinals = pa.array(range(offset, offset + len(rows)), pa.int64())
        coverage.append(rows.append_column("early_ordinal", ordinals))
        work = pa.table({"text": docs["text"], "ordinal": ordinals})
        requests.append((work, block))
        seals.append(receipt["seal"])
        offset += len(rows)
    if not requests:
        return None, offset, limited

    def gpu_requests():
        for work, block in requests:
            yield work, {**spec, "_origin": [source.sid, block, "df-prefetch"]}, block

    with TemporaryDirectory(prefix="df-prefetch-", dir=log.temp) as scratch:
        scratch = Path(scratch)
        pairs_path = scratch / "pairs.parquet"
        covered_path = scratch / "coverage.parquet"
        pq.write_table(pa.concat_tables(coverage), covered_path, compression="zstd")
        valid = budget.reserve(output_bytes=covered_path.stat().st_size)
        pair_rows = 0
        with pq.ParquetWriter(pairs_path, PAIR, compression="zstd") as writer:
            for work, _, pairs in devices.map_batches("df", gpu_requests()):
                pairs = pairs.cast(PAIR)
                if (
                    pairs["ordinal"].null_count
                    or pc.any(pc.invert(pc.is_in(pairs["ordinal"], value_set=work["ordinal"]))).as_py()
                ):
                    raise ContractError("Early DF returned an unbound temporary ordinal")
                if valid and budget.reserve(output_bytes=pairs.nbytes + 4096):
                    writer.write_table(pairs)
                    pair_rows += len(pairs)
                else:
                    # Drain admitted requests; authoritative DF will compute this group.
                    valid = False
        if not valid:
            log.event("p0_df_prefetch_fallback", source=source.sid, reason="output_budget", rows=offset - first)
            return None, offset, True
        key = [source.sid, bloom.manifest_sha256, digest(policy), seals, first, offset]

        def produce(folder):
            pairs_path.rename(folder / "pairs.parquet")
            covered_path.rename(folder / "coverage.parquet")
            return {"rows": offset - first, "pairs": pair_rows, "input_bytes": group_bytes}

        result = log.build("df_prefetch", key, produce)
    log.event(
        "p0_df_prefetch",
        source=source.sid,
        rows=offset - first,
        pairs=pair_rows,
        input_bytes=group_bytes,
        elapsed_s=time.monotonic() - start,
    )
    return result, offset, limited


def remap(log, db, folder, source, policy, bloom, pieces):
    """Attach speculative features only to identical rows in the authoritative sample."""
    if not pieces:
        return 0, folder / "sample.parquet", None
    expected = 0
    for part in pieces:
        receipt = log.verify(part)
        key = receipt["key"]
        if (
            receipt["name"] != "df_prefetch"
            or key[:3] != [source.sid, bloom.manifest_sha256, digest(policy)]
            or key[4] != expected
            or key[5] - key[4] != receipt["metadata"]["rows"]
        ):
            raise ContractError("Incompatible early DF receipt")
        expected = key[5]
    view(db, "prefetched", [p / "coverage.parquet" for p in pieces])
    view(db, "prefetched_pairs", [p / "pairs.parquet" for p in pieces])
    reject(
        db,
        """SELECT rid FROM prefetched GROUP BY rid HAVING rid IS NULL OR count(*)<>1""",
        "Repeated early DF occurrence",
    )
    if db.sql(
        "SELECT count(*), count(DISTINCT early_ordinal), min(early_ordinal), max(early_ordinal) FROM prefetched"
    ).fetchone() != (expected, expected, 0, expected - 1):
        raise ContractError("Incomplete early DF ordinal range")
    reject(
        db,
        """SELECT p.ordinal FROM prefetched_pairs p ANTI JOIN prefetched c
                   ON p.ordinal=c.early_ordinal""",
        "Unbound early DF pair",
    )
    keys = "rid,version,block,pos"
    db.execute(
        f"CREATE TEMP VIEW sampled_early AS SELECT s.*,c.early_ordinal FROM sample s JOIN prefetched c USING({keys})"
    )
    covered = db.sql("SELECT count(*) FROM sampled_early").fetchone()[0]
    missing = folder / "missing-df.parquet"
    pairs = folder / "remapped-df.parquet"
    output(db, missing, f"SELECT s.* FROM sample s ANTI JOIN prefetched c USING({keys}) ORDER BY block,pos")
    output(
        db,
        pairs,
        """SELECT p.hash,s.ordinal FROM prefetched_pairs p JOIN sampled_early s
                          ON p.ordinal=s.early_ordinal""",
    )
    if covered + pq.read_metadata(missing).num_rows != db.sql("SELECT count(*) FROM sample").fetchone()[0]:
        raise ContractError("Early DF and remaining requests do not cover the authoritative sample")
    log.event(
        "p0_df_prefetch_reused",
        source=source.sid,
        prepared_rows=expected,
        reused_rows=covered,
        groups=len(pieces),
        remapped_pairs=pq.read_metadata(pairs).num_rows,
    )
    return covered, missing, pairs
