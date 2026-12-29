# SPDX-License-Identifier: Apache-2.0
"""Parallel Product Parquet readers with ordered handoff and bounded IPC."""

from __future__ import annotations

import asyncio
import atexit
import hashlib
import json
import multiprocessing as mp
import os
import threading
import time
import traceback
from collections import OrderedDict
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.infra.product_diagnostic.frame_json import FrameJSON
from curator_pretrain.streaming.source import C1, KEYS, Source, _probe, _probe_key, encode, text_table

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from curator_pretrain.infra.feed_waves import Waves
    from curator_pretrain.streaming.graph import Engine

_WORKERS: OrderedDict[str, Source] = OrderedDict()
_REJECTED_SCHEMA = pa.schema(
    [
        ("rid", pa.string()),
        ("reason", pa.string()),
        ("payload", pa.large_string()),
    ]
)
_DOMAIN_SCHEMA = pa.schema([("domain", pa.string())])


def _close_worker_readers() -> None:
    for reader in _WORKERS.values():
        reader.stack.close()
    _WORKERS.clear()


def _worker_init() -> None:
    os.environ["CUDA_VISIBLE_DEVICES"] = ""
    from threadpoolctl import threadpool_limits

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    threadpool_limits(1)
    atexit.register(_close_worker_readers)


def _pack_table(table: pa.Table | None) -> bytes | None:
    if table is None:
        return None
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _unpack_table(data: bytes | None) -> pa.Table | None:
    if data is None:
        return None
    return pa.ipc.open_stream(data).read_all()


def _row_size(row: dict, policy: dict, codec: FrameJSON | None) -> int:
    size = codec.size(row) if codec is not None else len(json.dumps(row, ensure_ascii=True, default=str))
    if size > policy["max_record_bytes"]:
        msg = "Decoded Parquet record exceeds reader.max_record_bytes; no partial L1 is published"
        raise ContractError(msg)
    return size


def _envelope_json_bytes(locator: dict, row_json_len: int, issue=None) -> int:
    """Exact byte length of json.dumps((locator, row, issue), ensure_ascii=True, default=str).encode('utf-8')."""
    loc_len = len(json.dumps(locator, ensure_ascii=True, default=str))
    issue_len = 4 if issue is None else len(json.dumps(issue, ensure_ascii=True, default=str))
    # Format is "[" + loc + ", " + row + ", " + issue + "]" -> 6 structural ASCII bytes.
    return loc_len + row_json_len + issue_len + 6


def _get_worker_reader(spec: dict) -> Source:
    from curator_pretrain.stages.s01_normalize.native_stages import SourceNormalizationReader

    sid = spec["options"]["source"]["source_id"]
    if sid not in _WORKERS:
        if len(_WORKERS) >= 2:
            _, old = _WORKERS.popitem(last=False)
            old.stack.close()
        reader = Source.__new__(Source)
        reader.options = spec["options"]
        reader.source, reader.raw = reader.options["source"], reader.options["provenance"]
        reader.sid = sid
        reader.profile = spec["profile"]
        reader.layout = spec["layout"]
        reader.priority = spec["priority"]
        reader.reader = SourceNormalizationReader(**reader.options)
        reader.tasks, reader.eof, reader.local = {}, {}, threading.local()
        reader.stack = ExitStack()
        reader.log = SimpleNamespace(
            run=SimpleNamespace(
                config=spec["config"],
                max_records=reader.options["maximum_records"],
                resuming=False,
            ),
            settings=spec["settings"],
        )
        _WORKERS[sid] = reader
    reader = _WORKERS[sid]
    _WORKERS.move_to_end(sid)
    return reader


def _iter_sized_parquet_frames(
    reader: Source, task, batch_rows: int, decoded_limit: int, *, codec: FrameJSON | None = None
):
    """Stream exact raw_batches() frames from a Parquet task with single-pass JSON measurement.

    Yields (start, rows, measured_bytes).
    """
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout
    from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
    from curator_pretrain.stages.s01_normalize.source_readers import ParquetRecordBudget, reject_eval_reference

    if len(task.data) != 1:
        msg = "The provenance adapter reads one complete raw file without column projection"
        raise ContractError(msg)
    path = Path(task.data[0]).resolve(strict=True)
    if raw_layout(path) != ("parquet", None):
        msg = f"Direct worker reader requires uncompressed Parquet: {path}"
        raise ContractError(msg)

    norm_reader = reader.reader
    if not hasattr(norm_reader, "_source_file_index"):
        root = Path(norm_reader.raw_root).resolve(strict=True)
        norm_reader._source_file_index = {
            raw_file_path(root, item, norm_reader.provenance): item for item in norm_reader.provenance["files"]
        }
    inventory = norm_reader._source_file_index
    if path not in inventory:
        msg = "Reader task is outside the sealed raw source inventory"
        raise ContractError(msg)
    item = inventory[path]

    non_doc = False
    if norm_reader.source.get("resolved_l0_labels"):
        from curator_pretrain.registry.l0_annotations import cached_store, file_identity, is_non_document

        identity = file_identity(norm_reader.source, norm_reader.provenance, item)
        cached_store(norm_reader.source["resolved_l0_labels"]).require_file(identity)
        if is_non_document(norm_reader.source, identity["relative_name"], identity["raw_sha256"]):
            non_doc = True

    row_groups = task._metadata.get("project_raw_row_groups")
    start = 0
    if not non_doc:
        policy = norm_reader.source["reader"]
        budget = ParquetRecordBudget(policy, enforce_file_budget=not norm_reader.stream_file)
        batch, size = [], 0
        with pq.ParquetFile(path) as parquet:
            reject_eval_reference(parquet)
            groups = range(parquet.num_row_groups) if row_groups is None else row_groups
            expected_rows = sum(parquet.metadata.row_group(i).num_rows for i in groups)
            for group in groups:
                # Only the base-10 row index changes within a group. Keep the exact stdlib
                # escaping, separators, field order and byte accounting for the envelope.
                index = 0
                overhead = None
                for arrow_batch in ParquetReaderStage.iter_file_batches(
                    parquet,
                    batch_size=budget.batch_rows(norm_reader.batch_rows),
                    row_groups=[group],
                    use_threads=norm_reader.arrow_use_threads,
                ):
                    for row in arrow_batch.to_pylist():
                        row_len = _row_size(row, policy, codec)
                        budget.decoded_bytes += row_len
                        if budget.enforce_file_budget and budget.decoded_bytes > policy["max_decoded_bytes"]:
                            msg = "Expanded Parquet record payloads exceed reader.max_decoded_bytes; no partial L1 is published"
                            raise ContractError(msg)
                        locator = {
                            "file_order": item["file_order"],
                            "file": item["name"],
                            "row_group": group,
                            "row_index": index,
                        }
                        index += 1
                        if codec is not None:
                            if overhead is None:
                                overhead = _envelope_json_bytes(locator, 0) - 1  # index starts at 0
                            measured = overhead + row_len + len(str(locator["row_index"]))
                        else:
                            measured = _envelope_json_bytes(locator, row_len, None)
                        if measured > decoded_limit:
                            msg = "A raw record exceeds the batch byte budget; repair its source contract or resources"
                            raise ContractError(msg)
                        if batch and (len(batch) >= batch_rows or size + measured > decoded_limit):
                            yield start, batch, size
                            start += len(batch)
                            batch, size = [], 0
                        batch.append((locator, row, None))
                        size += measured
                        if len(batch) >= batch_rows or size >= decoded_limit:
                            yield start, batch, size
                            start += len(batch)
                            batch, size = [], 0
            if batch:
                yield start, batch, size
                start += len(batch)
        if start != expected_rows:
            msg = f"Unexpected Parquet EOF in {path}/{task._metadata.get('project_output_order')}"
            raise ContractError(msg)
        norm_reader._raw_statistics = {
            "file_order": item["file_order"],
            "decoded_payload_bytes": budget.decoded_bytes,
        }

    if start == 0:
        yield 0, [], 0
    return start


def _same_text_rows(clean: list[dict], baseline: list[dict]) -> bool:
    if len(clean) != len(baseline):
        return False
    for left, right in zip(clean, baseline, strict=True):
        if (
            left["trace_record_id"] != right["trace_record_id"]
            or left["id"] != right["id"]
            or left["text"] != right["text"]
        ):
            return False
    return True


def _build_frame_packet(
    reader: Source,
    spec: dict,
    span: tuple[str, int, int],
    original: list,
    measured_bytes: int,
    *,
    spill_body: bool,
    codec: FrameJSON | None = None,
) -> dict:
    from .projections import field_names, verification_fields

    if original:
        clean, baseline, rejected = reader.transform(span, original, frame_json=codec)
        if len(clean) + len(rejected) != len(original) or len(original) != span[2]:
            msg = "CPU worker changed occurrence coverage"
            raise ValueError(msg)
    else:
        clean, baseline, rejected = [], [], []

    hits, reused = codec.release() if codec is not None else (0, 0)
    clean_pin = baseline_pin = None
    clean_table = None
    if spill_body:
        payload = encode([clean, baseline])
        encoded_cache_bytes = len(payload)
        block = hashlib.sha256(payload).hexdigest()
        cached_payload = payload if clean or baseline else None
    else:
        from curator_pretrain.infra.frame_digest import measure_body

        if spec.get("storage") is not None:
            from .body_cache import capture

            encoded_cache_bytes, block, clean_pin, baseline_pin, clean_table = capture(
                clean, baseline, spec["storage"]
            )
        else:
            encoded_cache_bytes, block = measure_body(clean, baseline)
        cached_payload = None
    rejected_sha256 = hashlib.sha256(encode(rejected)).hexdigest()

    if clean_table is not None and clean:
        import pyarrow.compute as pc

        lengths = pc.binary_length(clean_table["text"])
        utf8_bytes = pc.sum(lengths).as_py()
        max_record_utf8_bytes = pc.max(lengths).as_py()
    else:
        lengths = [len(row["text"].encode("utf-8")) for row in clean]
        utf8_bytes = sum(lengths)
        max_record_utf8_bytes = max(lengths, default=0)
    domains = sorted({r["processing_domain"] for r in clean})
    errors = sum(row["normalization_outcome"] == "error" for row in rejected)

    if clean_table is not None and clean:
        clean_text = pa.table(
            {
                "trace_record_id": clean_table["trace_record_id"].cast(pa.string()),
                "text": clean_table["text"].cast(pa.large_string()),
                "trace_content_hash": clean_table["id"].cast(pa.string()),
            }
        )
    else:
        clean_text = text_table(clean) if clean else None
    same_baseline = bool(clean) and _same_text_rows(clean, baseline)
    baseline_text = None if (not baseline or same_baseline) else text_table(baseline)

    fields = None
    if clean and spec.get("field_bytes"):
        names = field_names(spec["config"]["domain_hooks"])
        try:
            fields = verification_fields(clean, names, max_bytes=spec["field_bytes"], native=codec is not None)
        except (ValueError, TypeError):
            fields = None

    probe_domains = (
        pa.table(
            {
                "domain": clean_table["processing_domain"].cast(pa.string())
                if clean_table is not None
                else pa.array([r["processing_domain"] for r in clean], pa.string())
            },
            schema=_DOMAIN_SCHEMA,
        )
        if clean
        else None
    )

    df_view = spec["config"].get("df_view", "D0")
    clean_keys = pa.Table.from_pylist([reader.record(row, None, block, i) for i, row in enumerate(clean)], schema=KEYS)
    if df_view in ("D1", "D2"):
        baseline_keys = None
        baseline_count = len(clean)
    else:
        baseline_keys = pa.Table.from_pylist(
            [reader.record(row, None, block, i) for i, row in enumerate(baseline)], schema=KEYS
        )
        baseline_count = len(baseline)

    rejected_table = pa.table(
        {
            "rid": pa.array([r["trace_record_id"] for r in rejected], pa.string()),
            "reason": pa.array([r["reason_code"] for r in rejected], pa.string()),
            "payload": pa.array([encode(r).decode() for r in rejected], pa.large_string()),
        },
        schema=_REJECTED_SCHEMA,
    )

    compact = spec.get("native_batches", False) and bool(clean)
    if compact:
        from curator_pretrain.infra.feed_columns import pack_text

        clean_text = pack_text(clean_keys, clean_text, probe_domains)
        probe_domains = None
    blobs = {
        "clean_text": _pack_table(clean_text),
        "baseline_text": _pack_table(baseline_text),
        "fields": _pack_table(fields),
        "probe_domains": _pack_table(probe_domains),
        "clean_keys": _pack_table(clean_keys),
        "baseline_keys": _pack_table(baseline_keys),
        "rejected": _pack_table(rejected_table),
    }
    ipc_bytes = sum(len(b) for b in blobs.values() if b is not None)

    return {
        "span": span,
        "block": block,
        "literal_hits": hits,
        "literal_bytes": reused,
        "compact_text": compact,
        "clean_pin": clean_pin,
        "baseline_pin": baseline_pin,
        "rejected_sha256": rejected_sha256,
        "encoded_cache_bytes": encoded_cache_bytes,
        "measured_bytes": measured_bytes,
        "raw_rows": len(clean) + len(rejected),
        "clean_rows": len(clean),
        "baseline_rows": baseline_count,
        "rejected_rows": len(rejected),
        "utf8_bytes": utf8_bytes,
        "max_record_utf8_bytes": max_record_utf8_bytes,
        "domains": domains,
        "errors": errors,
        "same_baseline": same_baseline,
        "body_payload": cached_payload,
        "baseline_input_rows": len(baseline),
        "blobs": blobs,
        "ipc_bytes": ipc_bytes,
    }


def _frames(task_key, task, spec, spill_body):
    reader = _get_worker_reader(spec)
    reader.tasks = {task_key: task}
    limit = min(spec["settings"]["ready_bytes"], spec["config"]["execution"]["batch_decoded_bytes"])
    codec = FrameJSON(limit) if spec.get("native_batches", False) else None
    gen = _iter_sized_parquet_frames(reader, task, spec["options"]["batch_rows"], limit, codec=codec)
    try:
        while True:
            t0 = time.monotonic()
            try:
                start, rows, measured = next(gen)
            except StopIteration as end:
                return end.value
            t1 = time.monotonic()
            packet = _build_frame_packet(
                reader, spec, (task_key, start, len(rows)), rows, measured, spill_body=spill_body, codec=codec
            )
            packet["worker_decode_s"] = t1 - t0
            packet["worker_transform_s"] = time.monotonic() - t1
            del rows
            size = packet["ipc_bytes"] + len(packet["body_payload"] or b"")
            if size > spec["ipc_limit"]:
                msg = f"Direct feed packet exceeds reserved transport bytes: {size}"
                raise ContractError(msg)
            yield packet
            del packet
    finally:
        gen.close()


def _serve(pipe):
    frames = None
    try:
        _worker_init()
        while True:
            command = pipe.recv()
            if command == "stop":
                break
            if command != "next":
                if frames is not None:
                    msg = "unfinished feed task"
                    raise RuntimeError(msg)
                frames = _frames(*command)
            try:
                packet = next(frames)
            except StopIteration as end:
                frames = None
                pipe.send(("eof", end.value))
            else:
                pipe.send(("frame", packet))
                del packet
    except (EOFError, BrokenPipeError):
        pass
    except BaseException:
        pipe.send(("error", traceback.format_exc()))
    finally:
        if frames is not None:
            frames.close()
        _close_worker_readers()
        pipe.close()


def _probe_from_columns(log, devices, key, sid, text_tbl: pa.Table, domain_tbl: pa.Table, policies: dict):
    """Column-backed equivalent of source._probe() without requiring BodyCache.recover()."""
    import pyarrow.compute as pc

    from curator_pretrain.infra.feed_columns import domain_groups

    by_domain = domain_groups(domain_tbl)
    scopes = {domain: policies[domain] for domain in by_domain}
    single_domain = len(by_domain) == 1

    def write(folder):
        def requests():
            for domain, indices in sorted(by_domain.items()):
                sub = text_tbl if single_domain else text_tbl.take(indices)
                yield (
                    sub,
                    {
                        "domain": domain,
                        "policy": policies[domain],
                        "scratch": str(log.temp / "cuda"),
                        "_origin": [sid, key[2], domain],
                    },
                    domain,
                )

        columns = []
        for table, domain, result in devices.map_batches("c1", requests()):
            possible = result["possible"]
            if possible.null_count or not result["trace_record_id"].equals(table["trace_record_id"]):
                msg = "C1 changed occurrence order or returned a missing bit"
                raise ContractError(msg)
            columns.append(
                pa.Table.from_arrays(
                    [
                        table["trace_record_id"],
                        table["trace_content_hash"],
                        possible,
                        pa.repeat(domain, len(table)),
                    ],
                    schema=C1,
                )
            )
        flags = pa.concat_tables(columns) if columns else C1.empty_table()
        log.table(folder, "c1", flags, row_groups=[len(col) for col in columns])
        return {"rows": len(flags), "possible": int(pc.sum(flags["possible"]).as_py() or 0)}

    return log.build("c1", _probe_key(log, key, digest(scopes)), write)


def _queue_column_probe(
    reader: Source, devices, key, block: str, text_tbl: pa.Table, domain_tbl: pa.Table, policies: dict
):
    """Preserve probe_slots semantics while avoiding BodyCache.recover() on probe_references."""
    log = reader.log
    admitted = log.probe_slots.acquire(blocking=False)
    try:
        if not admitted:

            def from_columns():
                cache = reader.cache
                with cache.lock:
                    cached_text = cache.columns.get((block, 0))
                    cached_domains = cache.columns.get((block, 3))
                    if cached_text is not None and cached_domains is not None:
                        cache.columns.move_to_end((block, 0))
                        cache.columns.move_to_end((block, 3))
                if cached_text is not None and cached_domains is not None:
                    log.count(p0_probe_column_hits=1)
                    return _probe_from_columns(log, devices, key, reader.sid, cached_text, cached_domains, policies)
                return _probe(log, devices, key, reader.recover(block)[0], policies)

            future = log.probe_writer.submit(from_columns)
            log.count(probe_references=1)
        else:
            future = log.probe_writer.submit(
                _probe_from_columns, log, devices, key, reader.sid, text_tbl, domain_tbl, policies
            )
    except BaseException:
        if admitted:
            log.probe_slots.release()
        raise
    if admitted:
        future.add_done_callback(lambda _: log.probe_slots.release())
    with log.lock:
        log.probe_futures.setdefault(reader.sid, []).append(future)
        log.block_probes[reader.sid, block] = future


def _stage_prepared(reader: Source, packet: dict, devices, policies: dict):
    """Driver-side equivalent of Source.stage() consuming a worker-prepared Arrow IPC packet."""
    span = packet["span"]
    block = packet["block"]
    blobs = packet["blobs"]
    clean_text = _unpack_table(blobs["clean_text"])
    baseline_text = _unpack_table(blobs["baseline_text"])
    fields = _unpack_table(blobs["fields"])
    probe_domains = _unpack_table(blobs["probe_domains"])
    clean_keys = _unpack_table(blobs["clean_keys"])
    baseline_keys = _unpack_table(blobs["baseline_keys"])
    rejected_table = _unpack_table(blobs["rejected"])
    blobs.clear()

    log = reader.log
    if packet["compact_text"]:
        from curator_pretrain.infra.feed_columns import restore_text

        clean_text, probe_domains = restore_text(clean_keys, clean_text)
        log.count(feed_native_frames=1, feed_native_rows=packet["clean_rows"])
    if packet["same_baseline"]:
        baseline_text = clean_text
    log.count(
        body_utf8_bytes=packet["utf8_bytes"],
        encoded_cache_bytes=packet["encoded_cache_bytes"],
        source_input_rows=packet["raw_rows"],
        source_clean_rows=packet["clean_rows"],
        p0_feed_literal_hits=packet.get("literal_hits", 0),
        p0_feed_literal_bytes=packet.get("literal_bytes", 0),
        p0_feed_frames=1,
        p0_feed_rows=packet["raw_rows"],
        p0_feed_ipc_bytes=packet["ipc_bytes"],
        p0_feed_shared_baseline_frames=int(packet["same_baseline"]),
        p0_feed_worker_decode_s=packet["worker_decode_s"],
        p0_feed_worker_transform_s=packet["worker_transform_s"],
    )

    reader.frames[block] = span
    if getattr(reader, "shared_bodies", None) is not None:
        reader.shared_bodies.bind(reader.sid, block, packet["clean_pin"], packet["baseline_pin"])
        if packet["clean_rows"] and not packet["clean_pin"]:
            log.count(shared_body_uncached_frames=1)
    if packet.get("clean_pin") is not None:
        pin = packet["clean_pin"]
        if pin["block"] != block or pin["rows"] != packet["clean_rows"]:
            msg = "Clean cache receipt is detached from frame"
            raise ValueError(msg)
        with log.lock:
            if not hasattr(log, "l2_clean_pins"):
                log.l2_clean_pins = {}
            if log.l2_clean_pins.setdefault(block, pin) != pin:
                msg = "Conflicting clean cache receipts"
                raise ValueError(msg)
    if clean_text is not None:
        reader.cache.remember((block, 0), clean_text)
    if baseline_text is not None:
        reader.cache.remember((block, 1), baseline_text)
    if fields is not None:
        from .projections import remember_fields

        remember_fields(reader, block, fields)
        log.count(
            p0_field_prefill_frames=1,
            p0_field_prefill_rows=len(fields),
            p0_field_prefill_bytes=fields.get_total_buffer_size(),
        )
    if probe_domains is not None:
        reader.cache.remember((block, 3), probe_domains)

    if packet["body_payload"] is not None:
        reader.cache.put(block, packet.pop("body_payload"))
    elif packet["clean_rows"] or packet["baseline_rows"]:
        log.count(p0_feed_unretained_payload_bytes=packet["encoded_cache_bytes"])

    key = [reader.ref.to_dict(), list(span), block, packet["rejected_sha256"]]
    log.event(
        "baseline_batch_ready",
        source=reader.sid,
        span=span,
        rows=packet["baseline_input_rows"],
        content_block=block,
        restored=False,
    )
    log.event(
        "clean_batch_ready",
        source=reader.sid,
        span=span,
        rows=packet["clean_rows"],
        content_block=block,
        file=str(reader.tasks[span[0]].data[0]) if hasattr(reader, "tasks") else span[1],
        utf8_bytes=packet["utf8_bytes"],
        max_record_utf8_bytes=packet["max_record_utf8_bytes"],
        cached_payload_bytes=packet["encoded_cache_bytes"],
    )

    if packet["clean_rows"]:
        if policies:
            _queue_column_probe(reader, devices, key, block, clean_text, probe_domains, policies)
        pauses = log.run.config.get("diagnostic_pauses", {})
        if not {"md5", "md5:" + reader.sid}.intersection(pauses) and not hasattr(reader, "base"):
            from curator_pretrain.streaming.forks import native

            def early_keys():
                table = reader.project(block)
                hashes = native(devices, table, [reader.sid, block, "clean"])
                log.event("md5_ready", source=reader.sid, block=block, rows=len(hashes))
                return table.select(["trace_record_id", "trace_content_hash"]).append_column(
                    "md5", pa.array(hashes, pa.string())
                )

            with log.lock:
                if (reader.sid, block) in log.prekeys:
                    msg = "Repeated prepared occurrence batch"
                    raise ContractError(msg)
                log.prekeys[reader.sid, block] = log.key_writer.submit(early_keys)
        log.event(
            "range_dispatched",
            source=reader.sid,
            block=block,
            span=span,
            consumers=["c1", "md5"],
            historical=hasattr(reader, "base"),
        )

    domains = packet["domains"]
    df_view = log.run.config.get("df_view", "D0")
    probe_policy = digest({d: policies[d] for d in domains}) if policies else None

    def write(folder):
        log.table(folder, "clean", clean_keys)
        if len(domains) > 1:
            from curator_pretrain.infra.feed_columns import domain_groups

            offsets = list(domain_groups(clean_keys).values())
            positions = pa.concat_arrays(offsets)
            log.table(
                folder,
                "routes",
                clean_keys.select(["rid", "version", "domain", "source", "block", "pos"]).take(positions),
                row_groups=[len(group) for group in offsets],
            )
        if df_view in ("D1", "D2"):
            bkeys = pq.read_table(folder / "clean.parquet", use_threads=False)
        else:
            bkeys = baseline_keys
        log.table(folder, "baseline", bkeys)
        log.table(folder, "rejected", rejected_table)
        return {
            "raw": packet["raw_rows"],
            "clean": packet["clean_rows"],
            "baseline": packet["baseline_rows"],
            "rejected": packet["rejected_rows"],
            "max_record_utf8_bytes": packet["max_record_utf8_bytes"],
            "domains": domains,
            "probe_policy": probe_policy,
            "errors": packet["errors"],
        }

    part = log.build("range", key, write)
    reader.range_blocks[part] = block
    reader.range_domains[part] = tuple(domains)
    return part


class _FeedActor:
    """One pull request owns one frame. EOF and worker failure are distinct replies."""

    def __init__(self, ctx, index, timeout):
        self.pipe, child = ctx.Pipe()
        self.timeout = timeout
        self.proc = ctx.Process(target=_serve, args=(child,), name=f"p0-feed-{index}", daemon=True)
        try:
            self.proc.start()
        finally:
            child.close()

    def pull(self, command):
        try:
            self.pipe.send(command)
            if not self.pipe.poll(self.timeout):
                msg = f"{self.proc.name} did not return a frame"
                raise TimeoutError(msg)
            kind, value = self.pipe.recv()
        except (EOFError, OSError) as exc:
            msg = f"{self.proc.name} lost, exit={self.proc.exitcode}"
            raise RuntimeError(msg) from exc
        if kind == "error":
            raise RuntimeError(value)
        return kind, value


class _FeedPool:
    def __init__(self, workers, timeout):
        self.actors = []
        self.available = asyncio.Queue()
        self.lease = asyncio.Lock()
        self.failed = False
        try:
            for i in range(workers):
                actor = _FeedActor(mp.get_context("spawn"), i, timeout)
                self.actors.append(actor)
                self.available.put_nowait(actor)
        except BaseException:
            self.close()
            raise

    async def acquire(self) -> _FeedActor:
        # asyncio.Queue alone permits later tasks to overtake a waiting frontier.
        async with self.lease:
            return await self.available.get()

    def abort(self):
        if self.failed:
            return
        self.failed = True
        # Product drains sibling source tasks after failure. Wake any source
        # queued for a lease, including a source which registers after the loss.
        loop = asyncio.get_running_loop()
        available = self.available

        class FailedLease:
            def pull(self, command):
                loop.call_soon_threadsafe(available.put_nowait, self)
                msg = "shared feed worker pool failed"
                raise RuntimeError(msg)

        available.put_nowait(FailedLease())
        for actor in self.actors:
            if actor.proc.is_alive():
                actor.proc.terminate()

    def close(self):
        for actor in self.actors:
            try:
                actor.pipe.send("stop")
            except (EOFError, OSError):
                pass
        deadline = time.monotonic() + 3
        for actor in self.actors:
            actor.proc.join(max(0, deadline - time.monotonic()))
            if actor.proc.is_alive():
                actor.proc.kill()
                actor.proc.join(2)
            actor.pipe.close()
            actor.proc.close()
        self.actors.clear()


@asynccontextmanager
async def _frame_credit(engine, reserve):
    async with engine.credits:
        await engine.credits.wait_for(
            lambda: engine.live_count < engine.opts["ready_batches"]
            and engine.live_bytes + reserve <= engine.opts["ready_bytes"]
        )
        engine.live_count += 1
        engine.live_bytes += reserve
    try:
        yield
    finally:
        async with engine.credits:
            engine.live_count -= 1
            engine.live_bytes -= reserve
            engine.credits.notify_all()


def _admit(engine, packet):
    count = packet["span"][2]
    if count != packet["raw_rows"] or count < 0 or engine.raw_count + count > engine.pipeline.max_records:
        msg = "Declared candidate record admission quota exceeded"
        raise ContractError(msg)
    engine.raw_count += count


def _all_parquet_tasks(reader: Source) -> bool:
    from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout

    if not reader.tasks:
        return False
    for task in reader.tasks.values():
        if len(task.data) != 1 or raw_layout(Path(task.data[0])) != ("parquet", None):
            return False
    return True


async def _read_direct(
    self: Engine, reader: Source, pool: _FeedPool, spec: dict, tasks: Iterable[tuple], sequence: int, gate: Waves
) -> list[Path]:
    loop = asyncio.get_running_loop()
    sid = reader.sid
    # Each task owns a reader process until verified EOF. A later task can stage
    # at most one prefetch window of receipts ahead of the ordered source frontier.
    tasks = iter(enumerate(tasks))
    frontier = 0
    changed = asyncio.Condition()
    parts = []
    checkpoints = []
    reserve = min(self.opts["ready_bytes"], spec["config"]["execution"]["batch_decoded_bytes"])
    depth = self.opts["prefetch_depth"]
    staged = {}
    closed = {}
    active = set()

    async def flush():
        nonlocal frontier, sequence
        async with changed:
            while frontier in staged:
                ready = staged[frontier]
                for part, charge in ready:
                    await gate.dispatch(self, reader, sequence, part, charge)
                    parts.append(part)
                    sequence += 1
                ready.clear()
                if frontier not in closed:
                    break
                key, count, file_parts = closed.pop(frontier)
                reader.eof[key] = count
                checkpoint = self.schedule(self.call("commit", reader.checkpoint, key, file_parts))
                checkpoints.append(checkpoint)
                gate.checkpoint(checkpoint)
                del staged[frontier]
                frontier += 1
            changed.notify_all()

    async def process(index, key, task):
        actor = await pool.acquire()
        self.log.count(read_tasks=1, planned_read_bytes=int(task._metadata.get("task_weight") or 0))
        command = (key, task, spec, False)
        staged[index] = []
        file_parts = []
        while True:
            async with changed:
                await changed.wait_for(lambda: index == frontier or len(staged[index]) < depth)
            async with _frame_credit(self, reserve):
                pull_started = time.monotonic()
                kind, packet = await loop.run_in_executor(None, actor.pull, command)
                pull_elapsed = time.monotonic() - pull_started
                command = "next"
                if kind == "eof":
                    closed[index] = (key, packet, file_parts)
                    await flush()
                    break
                _admit(self, packet)
                self.log.count(
                    p0_feed_pull_wall_s=pull_elapsed,
                    p0_feed_ipc_control_s=max(
                        0.0, pull_elapsed - packet["worker_decode_s"] - packet["worker_transform_s"]
                    ),
                )
                self.log.count(read_packages=1, input_ranges=1, p0_feed_raw_envelope_bytes=packet["measured_bytes"])
                part = await self.call("transform", _stage_prepared, reader, packet, self.devices, self.policies)
                charge = packet["measured_bytes"]
                del packet
            staged[index].append((part, charge))
            file_parts.append(part)
            await flush()
        pool.available.put_nowait(actor)

    try:
        # Refilling by frontier also bounds zero-row / short-file lookahead.
        exhausted = False
        launched = 0
        while active or not exhausted:
            # Permit a later task to refill a free actor while an earlier
            # task is finishing, without enlarging the per-task frame window.
            task_window = min(self.opts["prefetch_depth"], 2 * len(pool.actors))
            while not exhausted and launched < frontier + task_window and len(active) < len(pool.actors):
                item = next(tasks, None)
                if item is None:
                    exhausted = True
                else:
                    index, (key, task) = item
                    active.add(asyncio.create_task(process(index, key, task)))
                    launched += 1
            if active:
                done, pending = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
                for future in done:
                    future.result()
                active = pending
        if frontier != launched or staged or closed:
            msg = f"Direct feed closed before ordered EOF for {sid}"
            raise ContractError(msg)
        self.checkpoints.extend(checkpoints)
        return parts
    except BaseException:
        pool.abort()
        raise
    finally:
        for future in active:
            future.cancel()
        if active:
            await asyncio.gather(*active, return_exceptions=True)


class FeedSession:
    """One pool, one body budget and one ordered wave plan per Product run."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine
        self.log = engine.log
        self.plan = self.log.schedule_plan
        self.remaining = set()
        self.pool = None
        self.bodies = None
        self.field_cache = None
        self.waves = None

    def start(self, sources: Iterable[dict]) -> None:
        from curator_pretrain.infra.feed_waves import Waves

        from .body_cache import SharedBodies, Storage

        self.remaining = {s["source_id"] for s in sources}
        if not self.remaining:
            return
        self.waves = Waves(self.remaining, self.log)
        engine = self.engine
        opts = engine.opts
        self.log.global_fuzzy_headroom -= self.plan.feed_reserved_bytes + self.plan.projection_reserved_bytes
        if self.plan.cache_bytes:
            self.log.body_root = self.log.temp / "shared-body"
            self.log.body_root.mkdir(mode=0o700)
            reserve = opts["free_reserve_bytes"] + opts["reducer_workers"] * opts["reducer_spill_bytes"]
            self.bodies = SharedBodies(self.log, Storage(self.log.body_root, self.plan.cache_bytes, reserve))
            engine.cache.column_limit = opts["memory_bytes"] - min(1 << 30, opts["memory_bytes"] // 4)
        if self.plan.field_cache_bytes:
            from .projections import FieldCache, field_names

            self.field_cache = FieldCache(
                self.plan.field_cache_bytes, field_names(self.log.run.config["domain_hooks"])
            )
        self.log.event(
            "p0_feed_pool",
            workers=self.plan.feed_workers,
            reserved_bytes=self.plan.feed_reserved_bytes,
            cache_bytes=self.plan.cache_bytes,
            field_cache_bytes=self.plan.field_cache_bytes,
        )
        self.pool = _FeedPool(self.plan.feed_workers, opts["stall_timeout_s"])
        engine.stack.callback(self.pool.close)

    def abort(self, error: BaseException) -> None:
        self.waves.abort(error)
        if self.pool is not None:
            self.pool.abort()

    def done(self, sid: str) -> None:
        self.remaining.remove(sid)
        if self.remaining or self.pool is None:
            return
        self.pool.close()
        self.pool = None
        self.log.p0_feed_drained = True
        self.log.global_fuzzy_headroom += self.plan.feed_reserved_bytes
        self.log.event("p0_feed_worker_memory_released", bytes=self.plan.feed_reserved_bytes)
        store = self.log.run.store
        late = getattr(store, "stream_raw_late_verifier", None)
        if late is not None:
            store.stream_raw_verifier = late
        pool = getattr(self.log.run, "private_material_pool", None)
        if pool is not None:
            pool.expand(self.log)

    async def read(self, reader: Source, native: Callable) -> list[Path]:
        from curator_pretrain.infra.feed_waves import describe_tasks

        engine = self.engine
        weights = await engine.call("reader", describe_tasks, reader.tasks) if _all_parquet_tasks(reader) else None
        pieces = await self.waves.register(reader.sid, weights)
        if pieces is None:
            return await native(reader)
        reader.shared_bodies = self.bodies
        reader.verification_fields = self.field_cache
        decoded = min(engine.opts["ready_bytes"], engine.pipeline.config["execution"]["batch_decoded_bytes"])
        spec = {
            "options": reader.options,
            "profile": reader.profile,
            "layout": reader.layout,
            "priority": reader.priority,
            "settings": reader.log.settings,
            "field_bytes": min(4 << 20, decoded // 16),
            "ipc_limit": 3 * decoded,
            "storage": self.bodies.storage if self.bodies else None,
            "native_batches": self.plan.request.native_batches,
            "config": {
                k: reader.log.run.config[k]
                for k in ("pipeline_mode", "domain_hooks", "test_domain", "df_view", "execution")
                if k in reader.log.run.config
            },
        }
        from itertools import islice

        tasks = iter(reader.tasks.items())
        parts = []
        for wave, count in pieces:
            await self.waves.enter(wave)
            parts.extend(
                await _read_direct(engine, reader, self.pool, spec, islice(tasks, count), len(parts), self.waves)
            )
            self.waves.finish(reader.sid)
        if next(tasks, None) is not None:
            msg = "Feed wave plan did not cover all source tasks"
            raise ContractError(msg)
        if not self.waves.active:
            await self.waves.drained()
        return parts
