# SPDX-License-Identifier: Apache-2.0
"""Build L2 once. Newly selected content has no intermediate corpus artifact."""
from __future__ import annotations

import json
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest, level_requirements
from curator_pretrain.core.release_policy import require_approved_release
from curator_pretrain.registry.file_inheritance import WAITING
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.streaming.contract import VERSION, V2, ZERO
from curator_pretrain.streaming.material import directory, groups, material, reject, same, view
from curator_pretrain.streaming.source import encode

if TYPE_CHECKING:
    from collections.abc import Iterator


class Writer:
    """One snapshot owner. Key by source as schemas may differ. Charge queued and buffered bytes."""
    def __init__(self, snapshot, log, *, size_of=None):
        self.snapshot = snapshot
        self.size_of = size_of or (lambda row: len(encode(row)))
        self.log = log
        settings = log.settings
        self.cap = settings["writer_bytes"]
        self.target = min(settings["writer_target_bytes"], self.cap)
        self.executor = ThreadPoolExecutor(1, thread_name_prefix="l2-parquet")
        self.pending, self.buffer, self.bytes = deque(), defaultdict(list), defaultdict(int)
        self.total = 0

    def write(self, channel, source, row):
        k = channel, source
        size = self.size_of(row)
        while self.total and self.total + size > self.cap:
            if not self.pending:
                self.flush(max(self.bytes, key=self.bytes.get))
            task, n = self.pending.popleft()
            import time

            waiting = time.monotonic()
            task.result()
            self.log.count(writer_wait_s=time.monotonic() - waiting)
            self.total -= n
        self.buffer[k].append(row)
        self.total += size
        self.bytes[k] += size
        if self.bytes[k] >= self.target:
            self.flush(k)

    def flush(self, k):
        batch, n = self.buffer.pop(k), self.bytes.pop(k)
        def persist():
            with self.log.access("snapshot_write", reserve=n):
                self.snapshot.write_rows(k[0], batch)
            self.log.count(snapshot_batches=1, snapshot_logical_bytes=n)

        self.pending.append((self.executor.submit(persist), n))

    def close(self):
        try:
            for k in list(self.buffer):
                self.flush(k)
            for task, _ in self.pending:
                task.result()
        finally:
            self.executor.shutdown(wait=True)


def _accepted(row, reason):
    row["level"] = "L2"
    for column in WAITING:
        row.pop(column, None)
    row.update(trace_clean_keep=True, trace_selection_reason=reason, trace_decision_status="keep")


def stage_closed(log, reader, part, parent, inventory):
    """Only unconditional terminals can be staged before cross-partition pointer jumping."""
    import uuid
    from curator_pretrain.core.artifacts import table_from_rows
    from curator_pretrain.infra.sealed_files import write_parquet_digest

    root = log.temp / uuid.uuid4().hex
    root.mkdir()
    packets = []
    cap = min(log.settings["writer_target_bytes"], log.settings["writer_bytes"])
    pending, buffered = [], 0

    def flush():
        nonlocal buffered
        if not pending:
            return
        path = root / f"keepers-{len(packets)}.parquet"
        with log.access("l2_staging", reserve=buffered):
            sha = write_parquet_digest(path, table_from_rows(pending))
        packets.append((path, sha, len(pending)))
        log.event("l2_partition_staged", source=reader.sid, parent=parent.artifact_id,
                  rows=len(pending), bytes=path.stat().st_size, seal=sha)
        pending.clear()
        buffered = 0

    log.verify(part)
    with log.sql() as db:
        view(db, "early", [part / "closed.parquet"])
        view(db, "keys", [directory(log.run, inventory) / "clean.parquet"])
        query = """SELECT e.*,k.md5 FROM early e JOIN keys k USING(rid,version,source,block,pos)
                   ORDER BY block,pos"""
        for block, batch in groups(db, query, log.settings["max_rows"]):
            clean, _ = reader.recover(block)
            for item in batch:
                row = dict(clean[item["pos"]])
                if (row["trace_record_id"], content_id(row["text"]), row["trace_source_id"]) != (
                        item["rid"], item["version"], reader.sid):
                    raise ContractError("Closed partition no longer matches its source")
                row.update(trace_native_exact_md5=item["md5"], trace_md5_content_hash=item["version"],
                           trace_logical_parent=parent.artifact_id)
                _accepted(row, next(iter(json.loads(item["attrs"]).get("trace_decision_reasons", [])), "kept"))
                size = len(encode(row))
                if pending and (buffered + size > cap or len(pending) >= log.settings["max_rows"]):
                    flush()
                pending.append(row)
                buffered += size
        flush()
    return packets


def _append_row(writer, refs, parent, row, action, reason, attrs, adopted=False):
    rid, source = row["trace_record_id"], row["trace_source_id"]
    reference = refs[source]
    edge = dict(output_record_id=rid, input_record_id=rid, input_artifact_id=reference.artifact_id,
                input_manifest_sha256=reference.manifest_sha256, trace_source_locator=row["trace_source_locator"],
                logical_parent=parent[source].artifact_id, relation="normalized_from")
    edge.update(trace_source_id=source, input_snapshot_id=row["trace_source_snapshot_id"],
                logical_manifest_sha256=parent[source].manifest_sha256)
    writer.write("lineage", source, edge)
    writer.write("decisions", source, dict(trace_record_id=rid, trace_content_hash=row.get("trace_content_hash"),
                 trace_source_id=source, action=action, reason_code=reason, evidence=encode(attrs).decode()))
    row["trace_logical_parent"] = parent[source].artifact_id
    if action == "keep":
        if not adopted:
            _accepted(row, reason)
            writer.write("data", source, row)
    else:
        row.update(trace_clean_keep=False, trace_selection_reason=reason, trace_decision_status=action)
        writer.write("rejected", source, row)


def _emit_block(block, entries, readers, append):
    clean = None
    for entry in entries:
        if entry["adopted"]:
            row = dict(trace_record_id=entry["rid"], trace_source_id=entry["source"],
                       trace_content_hash=entry["version"], trace_source_snapshot_id=entry["snapshot"],
                       trace_source_locator=entry["locator"])
        else:
            if clean is None:
                clean, _ = readers[entry["source"]].recover(block)
            row = clean[entry["pos"]]
            if (entry["rid"], entry["version"]) != (row["trace_record_id"], content_id(row["text"])):
                raise ContractError("Build L2 received stale content")
            row.update(trace_native_exact_md5=entry["md5"], trace_md5_content_hash=entry["version"])
        attrs = json.loads(entry["attrs"] or "{}")
        attrs["trace_resolved_representative"] = entry["terminal"]
        reason = entry["note"] or next(iter(attrs.get("trace_decision_reasons", [])), "kept")
        append(row, entry["action"], reason, attrs, entry["adopted"])


_FINAL_QUERY = """WITH final AS (SELECT rid,source,version,block,pos,action,attrs,note,terminal
     FROM decided WHERE role='candidate'
     UNION ALL SELECT rid,source,version,block,pos,'exclude',NULL,'source_exact',local_rep
     FROM local_excluded WHERE role='candidate')
     SELECT f.*, k.md5,k.locator,k.snapshot,a.rid IS NOT NULL AS adopted FROM final f
     JOIN raw_keys k USING(rid,version,source,block,pos) LEFT JOIN early_data a USING(rid,version)
     ORDER BY f.block,f.pos"""


def _write(log, snapshot, readers, ranges, logical, decisions, staged):
    base = directory(log.run, decisions)
    parent = {log.run.store.verify(ref)["metadata"]["proof"]["source"]: ref for ref in logical}
    writer = Writer(snapshot, log)

    refs = {source: reader.ref for source, reader in readers.items()}

    def append(row, action, reason, attrs, adopted=False):
        _append_row(writer, refs, parent, row, action, reason, attrs, adopted)

    try:
        with log.sql() as db:
            view(db, "decided", [base / "decisions.parquet"])
            view(db, "local_excluded", [base / "locals.parquet"])
            view(db, "raw_keys", [directory(log.run, ref) / "clean.parquet" for ref in ranges])
            if staged and all(path.exists() for path, _, _ in staged):
                files = [snapshot.adopt_stream_shard(log.temp, path, sha, count) for path,sha,count in staged]
                view(db, "adopted", files)
                db.execute("""CREATE VIEW early_data AS SELECT trace_record_id AS rid,
                    trace_content_hash AS version FROM adopted""")
                reject(db, """SELECT * FROM early_data ANTI JOIN
                    (SELECT * FROM decided WHERE action='keep' AND role='candidate') d USING(rid,version)""",
                    "Premature keep was not confirmed")
            else:
                db.execute("CREATE VIEW early_data AS SELECT rid,version FROM decided WHERE false")
            query = _FINAL_QUERY
            for block, entries in groups(db, query, log.settings["max_rows"]):
                _emit_block(block, entries, readers, append)
        for ref in ranges:
            with pq.ParquetFile(directory(log.run, ref) / "rejected.parquet") as file:
                for batch in log.run.store.iter_batches(file):
                    for rejection in batch.to_pylist():
                        append(json.loads(rejection["payload"]), "exclude", rejection["reason"], {})
    finally:
        writer.close()
    if "data" not in snapshot.counts:
        snapshot.write_rows("data", [])
    for channel, field in (("lineage", "output_record_id"), ("decisions", "trace_record_id")):
        if channel not in snapshot.counts:
            with snapshot._partition_output(channel) as (_, writer):
                pq.write_table(pa.table({field: pa.array([], pa.string())}), writer)
            snapshot.counts[channel] = 0


def publish(log, readers, ranges, logical, exact, fuzzy, marks, decisions, frozen, staged):
    run = log.run
    if run.config.get("pipeline_mode")=="test":
        raise ContractError("Domain Test cannot invoke Product publication")
    io_proof = log.trace.proof()
    summary = run.store.verify(decisions)["metadata"]["proof"]
    selections = [ArtifactRef(**run.store.verify(ref)["metadata"]["proof"]["selection"]) for ref in logical]
    selection_inputs = [ArtifactRef(**run.store.verify(ref)["inputs"][0]) for ref in selections]
    parents = list(dict.fromkeys([decisions, *logical, *selections, *ranges, *selection_inputs, exact, *fuzzy, *marks,
                                  *(reader.ref for reader in readers.values())]))
    if run.config["evaluation"]["mode"] != "release" or any(s.get("pending") for s in summary.values()):
        def record(folder):
            log.table(folder, "summary", pa.Table.from_pylist([
                {"role": role, "decision": action, "count": count}
                for role, actions in summary.items() for action, count in actions.items()
            ], schema=pa.schema([("role", pa.string()), ("decision", pa.string()), ("count", pa.int64())])))
            return dict(summary=summary, physical_l1=io_proof, metrics=dict(log.counters))
        diagnostic = material(log, "diagnostic", summary, parents, record)
        return dict(diagnostic_only=True, status="pending", diagnostic=diagnostic.to_dict(), counts=summary,
                    physical_l1=io_proof, metrics=dict(log.counters))

    if log.settings["contract"] == V2:
        require_approved_release(run.config)

    seals = {k: v["manifest_sha256"] for k, v in frozen.items()}
    parameters = dict(contract=log.settings["contract"], evidence=decisions.to_dict(), eval_seals=seals,
                      logical=[ref.to_dict() for ref in logical], physical_l1=io_proof)

    def emit(snapshot):
        _write(log, snapshot, readers, ranges, logical, decisions, staged)
        return dict(level="L2", **level_requirements("L2"), representation="text", logical_contract=log.settings["contract"], df_view=run.config.get("df_view","D0"),
                    execution_mode="nemo_streaming", primary_domain_contract="single-v2",
                    physical_l1=io_proof, logical_sources=parameters["logical"], eval_seals=seals,
                    evaluation_manifest_sha256=digest(seals), dedup_comparison_pool_artifact_id=exact.artifact_id,
                    dedup_result_artifact_id=decisions.artifact_id, dedup_evidence_artifact_id=decisions.artifact_id,
                    decontamination_evidence_artifact_id=decisions.artifact_id,
                    mark_artifacts=[r.to_dict() for r in marks], metrics=dict(log.counters),
                    diagnostic_only=False, eligible_for_training=False)
    ref = run._execute("stream:publish", parameters, tuple(parents), emit)
    log.event("version_committed", ref=ref.to_dict(), physical_l1=io_proof)
    return dict(status="completed", l2=ref.to_dict(), diagnostic_only=False, counts=summary,
                physical_l1=io_proof, metrics=dict(log.counters))


def validate(snapshot, metadata):
    """Reopen committed inputs and prove both membership and row identity, including on cache registration."""
    app, store = snapshot.application, snapshot.store
    config = store.run_info(app.pipeline_run_id)["config"]
    contract = config.get("streaming", {}).get("contract")
    if contract == V2:
        require_approved_release(config)
        if metadata.get("df_view") != config["df_view"]:
            raise ContractError("Mismatched DF policy")
    if (app.operation != "stream:publish" or app.parameters["contract"] != contract
            or metadata.get("logical_contract")!=contract or contract not in {V2,VERSION} or metadata["level"] != "L2"
            or config["evaluation"]["mode"] != "release" or metadata["physical_l1"] != ZERO
            or metadata["logical_sources"] != app.parameters["logical"] or metadata["diagnostic_only"]):
        raise ContractError("Wrong publication boundary for logical L1")
    _validate_payload(snapshot, metadata, config)


def _decode_original(value):
    # Keep the same JSON value contract; the legacy parser handles extensions.
    try:
        import msgspec
        return msgspec.json.decode(value)
    except (ImportError, ValueError):
        return json.loads(value)


def _validate_body_shard(path, store, sources, raw, logical):
    from curator_pretrain.registry.l0_annotations import annotation, cached_store

    def annotated(records: pa.RecordBatch) -> Iterator[tuple[str, dict, dict, object]]:
        from itertools import groupby

        for source, group in groupby(records.to_pylist(), lambda row: row["trace_source_id"]):
            provider = cached_store(sources[source]["resolved_l0_labels"])
            items = ((json.loads(row["trace_source_locator"]), row, None) for row in group)
            for location, row, _ in provider.join_records(sources[source], raw[source], items):
                yield source, location, row, provider

    with pq.ParquetFile(path) as parquet:
        from curator_pretrain.core.sublabel_contract import LABEL_FIELDS
        required={"trace_record_id","trace_source_id","trace_source_snapshot_id","trace_source_locator","trace_logical_parent","trace_content_hash","id","text","primary_domain","processing_domain","source_payload_json","data_types","language",*LABEL_FIELDS}
        columns=[name for name in parquet.schema_arrow.names if name in required or name.startswith("trace_l0_")]
        for batch in store.iter_batches(parquet, columns=columns, batch_size=64):
            for source, locator, row, provider in annotated(batch):
                expected = annotation(sources[source], raw[source], locator, store=provider,
                                      original=_decode_original(row["source_payload_json"]))
                if (row["trace_record_id"] != digest({"snapshot": raw[source]["source_snapshot_id"], "locator": locator})
                        or row["trace_source_snapshot_id"] != raw[source]["source_snapshot_id"]
                        or row["trace_logical_parent"] != logical[source]
                        or row["trace_content_hash"] != content_id(row["text"])
                        or row["id"] != row["trace_content_hash"]
                        or row["primary_domain"] != [row["processing_domain"]]
                        or any(row.get(k) != v for k, v in expected.items())):
                    raise ContractError(f"Broken identity or inherited labels at {source}/{locator}")


def _validate_payload(snapshot, metadata, config, *, expected_mark_status="sealed", body_audit=None):
    """Content, dependency and label audit after the caller checks publication authority."""
    import duckdb

    from curator_pretrain.registry.domain_eval import resolve
    from curator_pretrain.registry.l0_annotations import annotation, cached_store

    app, store = snapshot.application, snapshot.store
    contract = config.get("streaming", {}).get("contract")
    parents = {ref.artifact_id: ref for ref in app.inputs}
    docs = {key: store.verify(ref) for key, ref in parents.items()}
    def evidence(item, kind):
        ref = ArtifactRef(**item)
        if parents.get(ref.artifact_id) != ref or docs[ref.artifact_id]["metadata"].get("material") != kind:
            raise ContractError(f"Missing sealed {kind} parent")
        return store.root / ref.relative_path / "df-assets"

    folder = evidence(app.parameters["evidence"], "decisions")
    proof = docs[app.parameters["evidence"]["artifact_id"]]
    voted = {ArtifactRef(**item) for item in proof["inputs"]}
    required = {parents[key] for key, doc in docs.items() if doc["metadata"].get("material") in {
        "ranges", "source_selection", "global_exact", ("global_fuzzy" if contract==V2 else "domain_fuzzy"), "mark"
    }}
    if (voted != required or len(voted) != len(proof["inputs"])
            or {p for p in voted if docs[p.artifact_id]["metadata"]["material"] == "mark"}
               != {ArtifactRef(**m) for m in metadata["mark_artifacts"]}
            or {p.artifact_id for p in voted if docs[p.artifact_id]["metadata"]["material"] == "global_exact"}
               != {metadata["dedup_comparison_pool_artifact_id"]}
            or any(metadata[name] != app.parameters["evidence"]["artifact_id"] for name in (
                "dedup_evidence_artifact_id", "dedup_result_artifact_id", "decontamination_evidence_artifact_id"))
            or any(v.get("pending") for v in proof["metadata"]["proof"].values())):
        raise ContractError("Unresolved decisions or incomplete parents")
    # Validate transitive inputs before publication as well as on the independent fresh audit.
    checked = set()
    pending = list(parents.values())
    while pending:
        parent = pending.pop()
        if parent in checked:
            continue
        checked.add(parent)
        doc = docs[parent.artifact_id] if parents.get(parent.artifact_id) == parent else store.verify(parent)
        if doc["metadata"].get("artifact_kind") == "stream_evidence" or doc["metadata"].get("logical_contract"):
            pending.extend(ArtifactRef(**item) for item in doc["inputs"])
    logical = {}
    for item in metadata["logical_sources"]:
        evidence(item, "logical_source")
        info = docs[item["artifact_id"]]["metadata"]["proof"]
        if info["view"] != "clean" or info["source"] in logical:
            raise ContractError("Ambiguous logical source")
        evidence(info["selection"], "source_selection")
        chosen = docs[info["selection"]["artifact_id"]]
        if (chosen["metadata"]["proof"] != {k: v for k, v in info.items() if k != "selection"}
                or docs[item["artifact_id"]]["inputs"] != [info["selection"]]
                or info["selection"] not in proof["inputs"]):
            raise ContractError("Logical source is detached from the voted selection")
        if len(chosen["inputs"]) != 1:
            raise ContractError("Source selection needs exactly one range inventory")
        inventory = chosen["inputs"][0]
        if contract==V2 or info["layout"]["dedup_mode"] == "none":
            evidence(inventory, "probe_ranges")
            counterpart = [doc for doc in docs.values() if doc["metadata"].get("material") == "ranges"
                           and doc["metadata"]["proof"]["source"] == info["source"]]
            if (len(counterpart) != 1 or counterpart[0]["metadata"]["proof"]["range_seals"]
                    != docs[inventory["artifact_id"]]["metadata"]["proof"]["range_seals"]):
                raise ContractError("Unkeyed source selection and Global Exact cover different inputs")
            if contract == V2:
                counts = counterpart[0]["metadata"]["proof"]
                if (info.get("membership") != "cleaned_occurrences_v2"
                        or info.get("occurrence_inventory") != inventory
                        or info.get("coverage") != {k: counts[k] for k in ("raw","clean","rejected","errors")}
                        or info["effective"] != counts["clean"] or counts["errors"]):
                    raise ContractError("Logical and keyed inventories disagree on occurrence coverage")
        else:
            evidence(inventory, "ranges")
        source_inputs = docs[inventory["artifact_id"]]["inputs"]
        if (not source_inputs or source_inputs[0] != info["raw"]
                or parents.get(info["raw"]["artifact_id"]) != ArtifactRef(**info["raw"])
                or docs[inventory["artifact_id"]]["metadata"]["proof"]["source"] != info["source"]):
            raise ContractError("Logical source lost its raw reference or range binding")
        logical[info["source"]] = item["artifact_id"]
    if set(logical) != {m["metadata"]["proof"]["source"] for m in docs.values()
                        if m["metadata"].get("material") == "ranges"}:
        raise ContractError("Logical source coverage differs from raw source ranges")
    sources = {s["source_id"]: s for s in config["sources"]}
    inventories = {m["metadata"]["proof"]["source"]: m for m in docs.values()
                   if m["metadata"].get("material") == "ranges"}
    routes = {sid: set(sources[sid]["annotation_routes"] if docs[doc["inputs"][0]["artifact_id"]]["metadata"]["level"] == "L0"
                       else doc["metadata"]["proof"]["routes"])
              for sid, doc in inventories.items()}
    seals = {}
    for item in metadata["mark_artifacts"]:
        evidence(item, "mark")
        mark = docs[item["artifact_id"]]["metadata"]["proof"]
        scope = mark["scope"]
        mark_inputs = docs[item["artifact_id"]]["inputs"]
        domains = tuple(scope.split("+"))
        expected = {sid for sid, active in routes.items() if active.intersection(domains)}
        if not expected or mark["partitions"].keys() != expected or mark["source_df"].keys() != logical.keys():
            raise ContractError("Mark does not cover the routed partitions or frozen DF population")
        n = 3 + len(logical)
        prefix = mark_inputs[:n]
        if (len(mark_inputs) != n + len(expected)
                or prefix[3:] != [mark["source_df"][sid] for sid in sorted(logical)]):
            raise ContractError("Mark has a different DF binding or partition count")
        index, bloom, common = (store.verify(ArtifactRef(**pin)) for pin in prefix[:3])
        if (index["metadata"]["material"] != "index" or bloom["metadata"]["material"] != "bloom"
                or common["metadata"]["material"] != "global_df" or bloom["inputs"] != prefix[:1]
                or common["inputs"] != [prefix[1], *prefix[3:]]):
            raise ContractError("Mark parents do not form a single sealed DF bundle")
        seen = set()
        for pin in mark_inputs[n:]:
            part = store.verify(ArtifactRef(**pin))
            detail = part["metadata"]["proof"]
            sid = detail["source"]
            if (part["metadata"]["material"] != "mark_partition" or sid in seen
                    or mark["partitions"].get(sid) != pin["manifest_sha256"]
                    or part["inputs"][:n] != prefix
                    or any(detail[k] != mark[k] for k in ("scope", "status", "eval_sha256", "source_df"))):
                raise ContractError("Mark partition detached from its source or scope")
            seen.add(sid)
            tail = part["inputs"][n:]
            if len(tail) != 2 + int(len(domains) > 1) or (
                    len(domains) > 1 and tail[-1] != parents[metadata["dedup_comparison_pool_artifact_id"]].to_dict()):
                raise ContractError("Wrong cross-domain protection parent")
            projected, probes = (store.verify(ArtifactRef(**p)) for p in tail[:2])
            if (projected["metadata"]["material"] != "probe_ranges" or probes["metadata"]["material"] != "probes"
                    or probes["inputs"] != tail[:1] or projected["inputs"] != inventories[sid]["inputs"]
                    or projected["metadata"]["proof"]["source"] != sid
                    or projected["metadata"]["proof"]["range_seals"] != inventories[sid]["metadata"]["proof"]["range_seals"]):
                raise ContractError("Mark and Global Exact refer to different clean intervals")
        union = resolve(config, domains)
        if scope in seals or mark["status"] != expected_mark_status or union["status"] != expected_mark_status or mark["eval_sha256"] != union["manifest_sha256"]:
            raise ContractError("Changed, duplicated or partial protected scope")
        seals[scope] = mark["eval_sha256"]
    if (not seals or not set().union(*routes.values()) <= seals.keys() or seals != app.parameters["eval_seals"] or seals != metadata["eval_seals"]
            or digest(seals) != metadata["evaluation_manifest_sha256"]):
        raise ContractError("Incomplete sealed Eval union")
    raw = {v["metadata"]["source_id"]: v["metadata"] for v in docs.values() if v["metadata"].get("level") == "L0"}
    if not raw or not set(raw) <= sources.keys() or not set(raw) <= logical.keys():
        raise ContractError("Release does not cover the configured raw population")
    candidate_sources = {doc["metadata"]["proof"]["source"] for doc in docs.values()
                         if doc["metadata"].get("material") == "ranges"
                         and docs[doc["inputs"][0]["artifact_id"]]["metadata"]["level"] == "L0"}
    if set(raw) != candidate_sources:
        raise ContractError("One or more direct L0 parents have no candidate receipt")
    if body_audit is None:
        def annotated(records: pa.RecordBatch) -> Iterator[tuple[str, dict, dict, object]]:
            from itertools import groupby

            for source, group in groupby(records.to_pylist(), lambda row: row["trace_source_id"]):
                provider = cached_store(sources[source]["resolved_l0_labels"])
                items = ((json.loads(row["trace_source_locator"]), row, None) for row in group)
                for location, row, _ in provider.join_records(sources[source], raw[source], items):
                    yield source, location, row, provider

        for path in (snapshot.work / "data").glob("*.parquet"):
            with pq.ParquetFile(path) as parquet:
                for batch in store.iter_batches(parquet):
                    for source, locator, row, provider in annotated(batch):
                        expected = annotation(sources[source], raw[source], locator, store=provider,
                                              original=json.loads(row["source_payload_json"]))
                        if (row["trace_record_id"] != digest({"snapshot": raw[source]["source_snapshot_id"], "locator": locator})
                                or row["trace_source_snapshot_id"] != raw[source]["source_snapshot_id"]
                                or row["trace_logical_parent"] != logical[source]
                                or row["trace_content_hash"] != content_id(row["text"])
                                or row["id"] != row["trace_content_hash"]
                                or row["primary_domain"] != [row["processing_domain"]]
                                or any(row.get(k) != v for k, v in expected.items())):
                            raise ContractError(f"Broken identity or inherited labels at {source}/{locator}")
    else:
        body_audit(snapshot, sources, raw, logical)
    opt = config["streaming"]
    with duckdb.connect(config={"threads":"1" if body_audit is None else "6","memory_limit":str(opt["reducer_memory_bytes"])+"B",
                                "temp_directory":str(snapshot.work.parent / ("audit-" + snapshot.attempt_id)),
                                "max_temp_directory_size":str(opt["reducer_spill_bytes"])+"B"}) as db:
        view(db, "accepted", list((snapshot.work / "data").glob("*.parquet")))
        view(db, "resolved", [folder / "decisions.parquet"])
        if contract == V2:
            def inputs(kind, name):
                return [store.root / parents[i].relative_path / ("df-assets/" + name + ".parquet")
                        for i, doc in docs.items() if doc["metadata"].get("material") == kind]

            view(db, "reject_index", inputs("probe_ranges", "reject-index"))
            view(db, "logical_members", inputs("source_selection", "clean-survivors"))
            view(db, "keyed_members", inputs("ranges", "clean"))
            same(db, "logical_members", "keyed_members", "rid,version,domain,source,locator,label_pin")
            same(db, "logical_members", "resolved", "rid,version,domain,source,locator,label_pin")
        view(db, "local_removed", [folder / "locals.parquet"])
        view(db, "early", [store.root / parents[i].relative_path / "df-assets/rejected.parquet"
                          for i, m in docs.items() if m["metadata"].get("material") == "ranges"])
        if contract == V2:
            same(db, "reject_index", "early", "rid,reason")
        same(db, "(SELECT trace_record_id rid,trace_content_hash AS version FROM accepted)",
             "(SELECT * FROM resolved WHERE role='candidate' AND action='keep')")
        db.execute("""CREATE VIEW expected AS SELECT rid FROM resolved WHERE role='candidate'
                     UNION ALL SELECT rid FROM local_removed WHERE role='candidate' UNION ALL SELECT rid FROM early""")
        reject(db, "SELECT rid FROM expected GROUP BY rid HAVING count(*)<>1", "Raw ID repeated")
        for channel, field in (("lineage", "output_record_id"), ("decisions", "trace_record_id")):
            view(db, channel, list((snapshot.work / channel).glob("*.parquet")))
            same(db, "expected", f"(SELECT {field} AS rid FROM {channel})", "rid")
        removed = list((snapshot.work / "rejected").glob("*.parquet"))
        if removed:
            view(db, "removed", removed)
            same(db, "(SELECT trace_record_id AS rid FROM removed)",
                 "(SELECT rid FROM expected EXCEPT SELECT trace_record_id FROM accepted)", "rid")
        elif snapshot.counts["data"] != db.execute("SELECT count(*) FROM expected").fetchone()[0]:
            raise ContractError("Missing exclusion evidence")

        origins = [
            {"sid": v["metadata"]["source_id"], "artifact": key, "pin": parents[key].manifest_sha256,
             "logical": logical[v["metadata"]["source_id"]], "snapshot_id": v["metadata"]["source_snapshot_id"],
             "logical_pin": parents[logical[v["metadata"]["source_id"]]].manifest_sha256}
            for key, v in docs.items() if v["metadata"].get("level") == "L0"
        ]
        db.register("origins", pa.Table.from_pylist(origins))
        if not snapshot.counts["decisions"]:
            return
        view(db, "keys", [store.root / parents[i].relative_path / "df-assets/clean.parquet"
                          for i, m in docs.items() if m["metadata"].get("material") == "ranges"])
        same(db, """(SELECT trace_record_id rid,action FROM decisions)""",
             """(SELECT rid,action FROM resolved WHERE role='candidate'
                 UNION ALL SELECT rid,'exclude' FROM local_removed WHERE role='candidate'
                 UNION ALL SELECT rid,'exclude' FROM early)""", "rid,action")
        for channel in ("accepted", "removed"):
            if not snapshot.counts.get("data" if channel == "accepted" else "rejected"):
                continue
            reject(db, f"""SELECT d.trace_record_id FROM {channel} d
                JOIN lineage l ON l.output_record_id=d.trace_record_id
                JOIN decisions a USING(trace_record_id)
                LEFT JOIN origins o ON o.sid=d.trace_source_id
                WHERE o.sid IS NULL OR l.input_record_id IS DISTINCT FROM d.trace_record_id
                OR l.input_artifact_id IS DISTINCT FROM o.artifact
                OR l.input_manifest_sha256 IS DISTINCT FROM o.pin
                OR l.logical_parent IS DISTINCT FROM o.logical
                OR l.logical_manifest_sha256 IS DISTINCT FROM o.logical_pin
                OR l.trace_source_id IS DISTINCT FROM o.sid
                OR l.input_snapshot_id IS DISTINCT FROM o.snapshot_id
                OR d.trace_logical_parent IS DISTINCT FROM o.logical
                OR d.trace_source_snapshot_id IS DISTINCT FROM o.snapshot_id
                OR l.trace_source_locator IS DISTINCT FROM d.trace_source_locator
                OR a.trace_source_id IS DISTINCT FROM o.sid
                OR a.action IS DISTINCT FROM d.trace_decision_status
                OR d.trace_clean_keep IS DISTINCT FROM (a.action='keep')
                OR a.reason_code IS DISTINCT FROM d.trace_selection_reason
                OR l.relation IS DISTINCT FROM 'normalized_from'""", "Broken lineage or decision")
            if channel == "accepted":
                reject(db, """SELECT k.rid FROM accepted d JOIN keys k ON d.trace_record_id=k.rid
                    WHERE d.trace_md5_content_hash IS DISTINCT FROM k.version
                    OR d.trace_native_exact_md5 IS DISTINCT FROM k.md5
                    OR d.trace_source_locator IS DISTINCT FROM k.locator
                    OR d.processing_domain IS DISTINCT FROM k.domain""", "Stale Exact or domain binding")
