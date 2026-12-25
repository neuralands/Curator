# SPDX-License-Identifier: Apache-2.0
"""Round-1 Product CPU feed candidate: worker direct Parquet read, exact JSON length reuse,
local encode/block-digest, lean Arrow IPC handoff, column-backed C1 probes, and on-demand BodyCache spill.

Strictly restricted to fresh Product diagnostic runs on the pinned control tree.
"""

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
from functools import wraps
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.orchestration.product.plan import Product
from curator_pretrain.streaming.graph import Engine
from curator_pretrain.streaming.ledger import BodyCache
from curator_pretrain.streaming.source import C1, KEYS, Source, _probe, _probe_key, encode, text_table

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


def _measure_row_json(row: dict, policy: dict) -> tuple[str, int]:
    """Exact equivalent of check_record_budget(), returning the serialized JSON string for reuse."""
    encoded = json.dumps(row, ensure_ascii=True, default=str)
    # ensure_ascii=True produces pure ASCII, so len(encoded) == len(encoded.encode("utf-8")).
    size = len(encoded)
    if size > policy["max_record_bytes"]:
        raise ContractError("Decoded Parquet record exceeds reader.max_record_bytes; no partial L1 is published")
    return encoded, size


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


def _iter_sized_parquet_frames(reader: Source, task, batch_rows: int, decoded_limit: int):
    """Stream exact raw_batches() frames from a Parquet task with single-pass JSON measurement.

    Yields (start, rows, measured_bytes).
    """
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout
    from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
    from curator_pretrain.stages.s01_normalize.source_readers import ParquetRecordBudget, reject_eval_reference

    if len(task.data) != 1:
        raise ContractError("The provenance adapter reads one complete raw file without column projection")
    path = Path(task.data[0]).resolve(strict=True)
    if raw_layout(path) != ("parquet", None):
        raise ContractError(f"Direct worker reader requires uncompressed Parquet: {path}")

    norm_reader = reader.reader
    if not hasattr(norm_reader, "_source_file_index"):
        root = Path(norm_reader.raw_root).resolve(strict=True)
        norm_reader._source_file_index = {
            raw_file_path(root, item, norm_reader.provenance): item for item in norm_reader.provenance["files"]
        }
    inventory = norm_reader._source_file_index
    if path not in inventory:
        raise ContractError("Reader task is outside the sealed raw source inventory")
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
                index = 0
                for arrow_batch in ParquetReaderStage.iter_file_batches(
                    parquet,
                    batch_size=budget.batch_rows(norm_reader.batch_rows),
                    row_groups=[group],
                    use_threads=norm_reader.arrow_use_threads,
                ):
                    for row in arrow_batch.to_pylist():
                        _, row_len = _measure_row_json(row, policy)
                        budget.decoded_bytes += row_len
                        if budget.enforce_file_budget and budget.decoded_bytes > policy["max_decoded_bytes"]:
                            raise ContractError(
                                "Expanded Parquet record payloads exceed reader.max_decoded_bytes; no partial L1 is published"
                            )
                        locator = {
                            "file_order": item["file_order"],
                            "file": item["name"],
                            "row_group": group,
                            "row_index": index,
                        }
                        index += 1
                        measured = _envelope_json_bytes(locator, row_len, None)
                        if measured > decoded_limit:
                            raise ContractError(
                                "A raw record exceeds the batch byte budget; repair its source contract or resources"
                            )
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
            raise ContractError(f"Unexpected Parquet EOF in {path}/{task._metadata.get('project_output_order')}")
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
) -> dict:
    from .projections import field_names, verification_fields

    if original:
        clean, baseline, rejected = reader.transform(span, original)
        if len(clean) + len(rejected) != len(original) or len(original) != span[2]:
            raise ValueError("CPU worker changed occurrence coverage")
    else:
        clean, baseline, rejected = [], [], []

    clean_pin = None
    clean_table = None
    if spill_body:
        payload = encode([clean, baseline])
        encoded_cache_bytes = len(payload)
        block = hashlib.sha256(payload).hexdigest()
        cached_payload = payload if clean or baseline else None
    else:
        from curator_pretrain.infra.frame_digest import measure_body

        if os.environ.get("CURATOR_F_L2_BODY_DIR"):
            from .body_cache import capture

            encoded_cache_bytes, block, clean_pin, clean_table = capture(clean, baseline, return_table=True)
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
            fields = verification_fields(clean, names, max_bytes=spec["field_bytes"])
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
        "clean_pin": clean_pin,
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
    gen = _iter_sized_parquet_frames(reader, task, spec["options"]["batch_rows"], limit)
    try:
        while True:
            t0 = time.monotonic()
            try:
                start, rows, measured = next(gen)
            except StopIteration as end:
                return end.value
            t1 = time.monotonic()
            packet = _build_frame_packet(
                reader, spec, (task_key, start, len(rows)), rows, measured, spill_body=spill_body
            )
            packet["worker_decode_s"] = t1 - t0
            packet["worker_transform_s"] = time.monotonic() - t1
            del rows
            size = packet["ipc_bytes"] + len(packet["body_payload"] or b"")
            if size > spec["ipc_limit"]:
                raise ContractError(f"Direct feed packet exceeds reserved transport bytes: {size}")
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
                    raise RuntimeError("unfinished feed task")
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

    domain_values = domain_tbl["domain"].to_pylist()
    by_domain: dict[str, list[int]] = {}
    for i, domain in enumerate(domain_values):
        by_domain.setdefault(domain, []).append(i)
    scopes = {domain: policies[domain] for domain in by_domain}
    single_domain = len(by_domain) == 1

    def write(folder):
        def requests():
            for domain, indices in sorted(by_domain.items()):
                sub = text_tbl if single_domain else text_tbl.take(pa.array(indices, pa.int64()))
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
                raise ContractError("C1 changed occurrence order or returned a missing bit")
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
    baseline_text = clean_text if packet["same_baseline"] else _unpack_table(blobs["baseline_text"])
    fields = _unpack_table(blobs["fields"])
    probe_domains = _unpack_table(blobs["probe_domains"])
    clean_keys = _unpack_table(blobs["clean_keys"])
    baseline_keys = _unpack_table(blobs["baseline_keys"])
    rejected_table = _unpack_table(blobs["rejected"])
    blobs.clear()

    log = reader.log
    log.count(
        body_utf8_bytes=packet["utf8_bytes"],
        encoded_cache_bytes=packet["encoded_cache_bytes"],
        source_input_rows=packet["raw_rows"],
        source_clean_rows=packet["clean_rows"],
        p0_feed_frames=1,
        p0_feed_rows=packet["raw_rows"],
        p0_feed_ipc_bytes=packet["ipc_bytes"],
        p0_feed_shared_baseline_frames=int(packet["same_baseline"]),
        p0_feed_worker_decode_s=packet["worker_decode_s"],
        p0_feed_worker_transform_s=packet["worker_transform_s"],
    )

    reader.frames[block] = span
    if packet.get("clean_pin") is not None:
        pin = packet["clean_pin"]
        if pin["block"] != block or pin["rows"] != packet["clean_rows"]:
            raise ValueError("Clean cache receipt is detached from frame")
        with log.lock:
            if not hasattr(log, "l2_clean_pins"):
                log.l2_clean_pins = {}
            if log.l2_clean_pins.setdefault(block, pin) != pin:
                raise ValueError("Conflicting clean cache receipts")
    if clean_text is not None:
        reader.cache.remember((block, 0), clean_text)
    if baseline_text is not None:
        reader.cache.remember((block, 1), baseline_text)
    if fields is not None:
        reader.cache.remember((block, 2), fields)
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
                    raise ContractError("Repeated prepared occurrence batch")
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
            by_domain: dict[str, list[int]] = {}
            for position, domain in enumerate(clean_keys["domain"].to_pylist()):
                by_domain.setdefault(domain, []).append(position)
            offsets = [by_domain[d] for d in sorted(by_domain)]
            positions = pa.array([pos for group in offsets for pos in group], pa.int64())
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
        return dict(
            raw=packet["raw_rows"],
            clean=packet["clean_rows"],
            baseline=packet["baseline_rows"],
            rejected=packet["rejected_rows"],
            max_record_utf8_bytes=packet["max_record_utf8_bytes"],
            domains=domains,
            probe_policy=probe_policy,
            errors=packet["errors"],
        )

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
                raise TimeoutError(f"{self.proc.name} did not return a frame")
            kind, value = self.pipe.recv()
        except (EOFError, OSError) as exc:
            raise RuntimeError(f"{self.proc.name} lost, exit={self.proc.exitcode}") from exc
        if kind == "error":
            raise RuntimeError(value)
        return kind, value


class _FeedPool:
    def __init__(self, workers, timeout):
        self.actors = []
        self.available = asyncio.Queue()
        try:
            for i in range(workers):
                actor = _FeedActor(mp.get_context("spawn"), i, timeout)
                self.actors.append(actor)
                self.available.put_nowait(actor)
        except BaseException:
            self.close()
            raise

    def abort(self):
        # Product drains sibling source tasks after failure. Wake any source
        # queued for a lease, including a source which registers after the loss.
        loop = asyncio.get_running_loop()
        available = self.available

        class FailedLease:
            def pull(self, command):
                loop.call_soon_threadsafe(available.put_nowait, self)
                raise RuntimeError("shared feed worker pool failed")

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
        raise ContractError("Declared candidate record admission quota exceeded")
    engine.raw_count += count


def _all_parquet_tasks(reader: Source) -> bool:
    from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout

    if not reader.tasks:
        return False
    for task in reader.tasks.values():
        if len(task.data) != 1 or raw_layout(Path(task.data[0])) != ("parquet", None):
            return False
    return True


async def _read_direct(self, reader, pool, spec, spill_body_cache):
    loop = asyncio.get_running_loop()
    sid = reader.sid
    # Each task owns a reader process until verified EOF. A later task can stage
    # at most one prefetch window of receipts ahead of the ordered source frontier.
    tasks = iter(enumerate(reader.tasks.items()))
    frontier = 0
    sequence = 0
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
                for part in ready:
                    self.dispatch_range(reader, sequence, part)
                    parts.append(part)
                    sequence += 1
                ready.clear()
                if frontier not in closed:
                    break
                key, count, file_parts = closed.pop(frontier)
                reader.eof[key] = count
                checkpoints.append(self.schedule(self.call("commit", reader.checkpoint, key, file_parts)))
                del staged[frontier]
                frontier += 1
            changed.notify_all()

    async def process(index, key, task):
        actor = await pool.available.get()
        self.log.count(read_tasks=1, planned_read_bytes=int(task._metadata.get("task_weight") or 0))
        command = (key, task, spec, spill_body_cache)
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
                del packet
                staged[index].append(part)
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
            raise ContractError(f"Direct feed closed before ordered EOF for {sid}")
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


def install(*, spill_body_cache: bool | None = None):
    """Install Round-1 direct CPU feed candidate for fresh Product diagnostic runs."""
    if spill_body_cache is None:
        spill_body_cache = os.environ.get("CURATOR_F_SPILL_BODY", "0") == "1"

    state = SimpleNamespace(pool=None, remaining=set(), field_bytes=0, spill_body_cache=spill_body_cache)
    original_cache_init = BodyCache.__init__
    original_init = Product.__init__
    original_prepare = Product.prepare
    original_read = Engine.read

    def close():
        if state.pool is not None:
            state.pool.close()
            state.pool = None

    @wraps(original_cache_init)
    def cache_init(self, log):
        original_cache_init(self, log)
        if (
            log.run.config.get("pipeline_mode") == "product"
            and log.run.config["evaluation"]["mode"] == "diagnostic"
            and not log.run.resuming
        ):
            # When 101 GB encoded JSON payloads are not cached in RAM, dedicate nearly all
            # memory_bytes to Arrow projections (leaving bounded headroom for any rare replay).
            reserve = min(1 << 30, log.settings["memory_bytes"] // 4)
            self.column_limit = max(self.column_limit, log.settings["memory_bytes"] - reserve)
            log.event(
                "p0_feed_projection_cache",
                limit=self.column_limit,
                body_limit=log.settings["memory_bytes"] - self.column_limit,
                spill_body_cache=spill_body_cache,
            )

    @wraps(original_init)
    def init(self, *args, **kw):
        original_init(self, *args, **kw)
        if self.pipeline.resuming or self.pipeline.config["evaluation"]["mode"] != "diagnostic":
            raise ValueError("Feed candidate is restricted to fresh diagnostics")
        cpus = min(len(os.sched_getaffinity(0)), self.opts["ray_cpus"])
        default_workers = min(3, self.opts["transform_workers"], cpus // 3)
        req = os.environ.get("CURATOR_F_WORKERS")
        workers = int(req) if req else default_workers
        # Reserve cores for GPU service and coordinator/verification work.
        # The existing host budget and active frame credits still apply.
        reserve = 1 if os.environ.get("CURATOR_F_FEED_DENSE") == "1" else 2
        available_feed = (
            max(1, cpus - max(1, self.opts["gpu_workers"]))
            if os.environ.get("CURATOR_F_FEED_DENSE") == "1"
            else max(1, cpus - max(reserve + 1, self.opts["gpu_workers"] + reserve))
        )
        workers = min(
            workers,
            self.opts["transform_workers"],
            available_feed,
            self.opts["open_files"],
            self.opts["prefetch_depth"],
            self.opts["ready_batches"],
        )
        decoded = self.pipeline.config["execution"]["batch_decoded_bytes"]
        # Reserve process overhead, single-frame working buffers, and prefilled field projections.
        state.field_bytes = min(4 << 20, decoded // 16)
        state.worker_reserved = workers * ((1 << 30) + 12 * decoded + (128 << 20))
        extra = state.worker_reserved + 3 * self.opts["ready_batches"] * state.field_bytes
        if workers < 2 or extra > self.log.global_fuzzy_headroom:
            raise ValueError("insufficient reserved CPU or memory for the requested diagnostic")
        self.log.global_fuzzy_headroom -= extra
        state.remaining = {s["source_id"] for s in self.pipeline.config["sources"]}
        state.ipc_limit = 3 * decoded
        state.pool = _FeedPool(workers, self.opts["stall_timeout_s"])
        self.stack.callback(close)
        self.log.event(
            "p0_feed_pool",
            workers=workers,
            max_inflight=workers,
            ipc_limit_per_worker=state.ipc_limit,
            reserved_bytes=extra,
            spill_body_cache=spill_body_cache,
            field_bytes=state.field_bytes,
        )

    @wraps(original_prepare)
    async def prepare(self, sid):
        try:
            return await original_prepare(self, sid)
        finally:
            state.remaining.discard(sid)
            if not state.remaining:
                if state.pool is not None:
                    close()
                    self.log.p0_feed_drained = True
                    from concurrent.futures import ThreadPoolExecutor

                    self.log.p0_range_checks = self.stack.enter_context(
                        ThreadPoolExecutor(max_workers=8, thread_name_prefix="late-range-check")
                    )
                    self.log.global_fuzzy_headroom += state.worker_reserved
                    self.log.event("p0_feed_worker_memory_released", bytes=state.worker_reserved)
                    from .material_labels import feed_drained

                    feed_drained(self.log)
                store = self.log.run.store
                late = getattr(store, "stream_raw_late_verifier", None)
                if late is not None:
                    store.stream_raw_verifier = late
                    self.log.event("p0_feed_drained_raw_audit_expanded")

    @wraps(original_read)
    async def direct_read(self, reader: Source):
        if state.pool is None or reader.sid not in state.remaining or not _all_parquet_tasks(reader):
            return await original_read(self, reader)

        pool = state.pool
        spec = dict(
            options=reader.options,
            profile=reader.profile,
            layout=reader.layout,
            priority=reader.priority,
            settings=reader.log.settings,
            field_bytes=state.field_bytes,
            ipc_limit=state.ipc_limit,
            config={
                k: reader.log.run.config[k]
                for k in ("pipeline_mode", "domain_hooks", "test_domain", "df_view", "execution")
                if k in reader.log.run.config
            },
        )
        return await _read_direct(self, reader, pool, spec, spill_body_cache)

    BodyCache.__init__ = cache_init
    Product.__init__ = init
    Product.prepare = prepare
    Engine.read = direct_read
