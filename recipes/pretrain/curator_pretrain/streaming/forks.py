# SPDX-License-Identifier: Apache-2.0
"""Independent key consumers of an immutable prepared range."""
from __future__ import annotations

import hashlib
from collections import Counter
from threading import Lock

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.stages.s01_normalize.exact_keys import KEY


def native(devices, table, origin):
    if not len(table):
        return []
    job = devices.submit("md5", table, {"_origin": origin})
    with devices.log.dependencies.blocking("gpu_completion", "md5", producers=["stream-gpu"]):
        response = job.result()
    for field in ("trace_record_id", "trace_content_hash"):
        if not response[field].equals(table[field]):
            raise ContractError("Exact changed the occurrence or content version")
    if response[KEY].null_count:
        raise ContractError("Native MD5 returned null")
    return response[KEY].to_pylist()


class Prefix:
    """Advance over contiguous counts only. Completion order never breaks a tie."""

    def __init__(self, log, source, scope):
        self.log, self.source, self.scope = log, source, scope
        self.lock, self.pending = Lock(), {}
        self.position = self.offset = 0
        self.receipts = {}
        self.seen_seals = set()

    def deliver(self, sequence, seal, count):
        with self.lock:
            if (type(sequence) is not int or type(count) is not int or not isinstance(seal, str) or not seal
                    or sequence < self.position or sequence in self.pending or count < 0 or count > 2**63
                    or seal in self.seen_seals):
                raise ContractError("Duplicate or invalid interval count")
            self.seen_seals.add(seal)
            self.pending[sequence] = (seal, count)
            self.log.event("range_count", scope=self.scope, source=self.source, ordinal=sequence,
                           seal=seal, count=count)
            while self.position in self.pending:
                proof, length = self.pending.pop(self.position)
                # Offsets are Python integers. Only materialized IDs must fit int64.
                if self.offset + length > 2**63:
                    raise ContractError("Signed interval overflow")
                self.receipts[proof] = (self.position, self.offset if length else None, length)
                self.log.event("range_ready", scope=self.scope, source=self.source, ordinal=self.position,
                               seal=proof, prefix=self.offset, count=length)
                self.position += 1
                self.offset += length

    def closed(self, size):
        if self.pending or self.position != size:
            raise ContractError("Missing prefix contribution")
        return self.offset


def key_range(src, part, devices, side, shared=None):
    """Borrow an already completed key only. No waiting on a different branch's Future."""
    log = src.log
    seal = log.verify(part)
    block = seal["key"][2]
    baseline = side == "baseline"
    algorithm = log.settings["df_key_algorithm"] if baseline else "nemo_md5"
    view=log.run.config.get("df_view","D0")
    if baseline and view=="D1":
        shared=None
    if baseline and src.layout["dedup_mode"] == "none":
        algorithm = "none"
    key = [seal["seal"], side, algorithm]

    def produce(dst):
        table = pq.ParquetFile(part / (side + ".parquet")).read(use_threads=False)
        ids = table["rid"].to_pylist()
        versions = table["version"].to_pylist()
        hashes = table["md5"].to_pylist()
        provenance = ["frozen" if h else "missing" for h in hashes]
        if algorithm == "none":
            hashes, provenance = [None] * len(table), ["disabled"] * len(table)
        elif len(table):
            with log.lock:
                early = log.prekeys.get((src.sid, block))
            if baseline and view=="D1":
                early=None
            if not baseline and early is not None:
                payload = early.result()
                if (not payload["trace_record_id"].equals(table["rid"])
                        or not payload["trace_content_hash"].equals(table["version"])):
                    raise ContractError("Early MD5 function received a different batch")
                hashes = payload["md5"].to_pylist()
                provenance = ["prepared"] * len(hashes)
            if baseline:
                clean = pq.ParquetFile(part / "clean.parquet").read(columns=["rid", "version"])
                current = dict(zip(clean["rid"].to_pylist(), clean["version"].to_pylist(), strict=True))
                available = {}
                reason = "not_ready"
                if algorithm != "nemo_md5":
                    reason = "incompatible"
                elif early is not None and early.done() and not early.cancelled() and not early.exception():
                    payload = early.result()
                    available = dict(zip(zip(payload["trace_record_id"].to_pylist(),
                                              payload["trace_content_hash"].to_pylist(), strict=True),
                                         payload["md5"].to_pylist(), strict=True))
                elif shared is not None and shared.done():
                    if shared.cancelled() or shared.exception() is not None:
                        reason = "failed"
                    else:
                        sibling = shared.result()
                        if log.verify(sibling)["key"] != [seal["seal"], "clean", "nemo_md5"]:
                            raise ContractError("Incompatible sibling key receipt")
                        result = pq.ParquetFile(sibling / "clean.parquet").read(columns=["rid", "version", "md5"])
                        available = {(r["rid"], r["version"]): r["md5"] for r in result.to_pylist()}
                for i, (rid, version) in enumerate(zip(ids, versions, strict=True)):
                    hashes[i] = available.get((rid, version))
                    provenance[i] = ("borrowed" if hashes[i] else "baseline_only" if rid not in current
                                     else "rewritten" if current[rid] != version else reason)
            missing = [i for i, h in enumerate(hashes) if not h]
            if missing:
                rows = src.project(block, int(baseline and view=="D0"))
                work = rows.take(pa.array(missing, pa.int64()))
                if (len(rows) != len(table) or not rows["trace_record_id"].equals(table["rid"])
                        or not rows["trace_content_hash"].equals(table["version"])):
                    raise ContractError("Recovered body did not match projected keys")
                if algorithm == "nemo_md5":
                    values = native(devices, work, [src.sid, block, side])
                else:
                    values = [hashlib.sha256(t.as_py().encode("utf-8")).hexdigest() for t in work["text"]]
                for i, value in zip(missing, values, strict=True):
                    hashes[i] = value
            if any(not h for h in hashes):
                raise ContractError("Unkeyed Exact input")
        keyed = table.set_column(table.schema.get_field_index("md5"), "md5", pa.array(hashes, pa.string()))
        log.table(dst, side, keyed)
        log.table(dst, "derivation", pa.table({"rid": table["rid"], "version": table["version"],
                  "algorithm": pa.repeat(algorithm, len(table)), "reason": pa.array(provenance, pa.string())}))
        if algorithm != "none":
            # Reduce identical keys inside this physical unit before the shuffle. Each member
            # remains in the projection for the global representative and domain union.
            order = pc.sort_indices(keyed, sort_keys=[(s, "ascending") for s in ("file_order","rg","row_idx","rid")])
            ordered = keyed.select(["rid", "version", "md5"]).take(order)
            groups = ordered.add_column(0, "position", pa.array(range(len(ordered)), pa.int64()))
            winners = groups.group_by("md5", use_threads=False).aggregate([("position", "min")])
            log.table(dst, "leaders", ordered.take(winners["position_min"]))
        counts = dict(Counter(provenance))
        log.event("keys_ready", scope=side, source=src.sid, block=block, algorithm=algorithm,
                  rows=len(table), reasons=counts)
        return dict(block=block, rows=len(table), reasons=counts, parent=seal["seal"])
    return log.build("keys", key, produce)


def declare_df(log, sources, fixed, references, policies):
    """Freeze the requested population and sampling semantics before scheduling a reader."""
    config = log.run.config
    contracts = config["resolved_domain_plan"]["source_l1"]
    candidates = {}
    for source in sources:
        sid = source["source_id"]
        baseline = contracts.get(sid, {}).get("df_baseline_sha256")
        if sid in candidates or not baseline:
            raise ContractError(f"Ambiguous or unbound baseline for {sid}")
        candidates[sid] = dict(
            raw=fixed[sid].to_dict() if sid in fixed else None,
            binding=digest(source["resolved_l0_labels"]), files=digest(source["files"]),
            reader=digest(source["reader"]), df_baseline_sha256=baseline,
            normalize=contracts[sid]["contract"]["normalize"],
        )
    declaration = dict(
        df_view=config.get("df_view","D0"),candidates=candidates, references=[ref.to_dict() for ref in references],
        order=["shard", "version", "rid"], algorithm=log.settings["df_key_algorithm"],
        features=policies, catalog=config["eval_catalog_sha256"],
        eval_mode=config["evaluation"]["mode"],
        frozen={k: v["sha256"] for k, v in config["frozen_policy_files"].items()
                if k.startswith("seal:") or k.startswith("eval")},
    )
    log.event("df_sample_plan", plan_id=digest(declaration), plan=declaration)
    return declaration


def plan_df(log, readers, policies, declaration):
    population = {}
    for sid, src in sorted(readers.items()):
        population[sid] = dict(raw=src.ref.to_dict(), layout=src.layout, priority=src.priority,
                               baseline=src.base.to_dict() if hasattr(src, "base") else None,
                               profile=digest(src.profile) if hasattr(src, "profile") else None)
    candidates = {sid: src for sid, src in readers.items() if not hasattr(src, "base")}
    references = {digest(src.ref.to_dict()) for src in readers.values() if hasattr(src, "base")}
    if (declaration["candidates"].keys() != candidates.keys()
            or references != {digest(r) for r in declaration["references"]}):
        raise ContractError("DF population differs from the frozen source declaration")
    for sid, src in candidates.items():
        pinned = declaration["candidates"][sid]
        if ((pinned["raw"] is not None and pinned["raw"] != src.ref.to_dict())
                or pinned["binding"] != digest(src.raw["upstream_binding"])
                or pinned["files"] != digest(src.source["files"])
                or pinned["reader"] != digest(src.source["reader"])
                or pinned["normalize"]["dedup_mode"] != src.layout["dedup_mode"]):
            raise ContractError(f"DF input or local Exact policy changed for {sid}")
    plan = dict(declaration=digest(declaration), population=population,
                rules={k: v["common_features"] for k,v in policies.items()})
    log.event("df_population_bound", plan_id=digest(plan), plan=plan)
    return digest(plan)
