# SPDX-License-Identifier: Apache-2.0
"""One L0 reader, native preparation and two bounded text views. No L1 text writer."""
from __future__ import annotations

import hashlib
import json
from contextlib import ExitStack
from dataclasses import dataclass
from itertools import islice
from threading import local
from typing import TYPE_CHECKING, Self

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.core.normalization import content_partition, normalization_layout
from curator_pretrain.infra.fragments import FragmentContext
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.registry.source_recipes import source_binding, validate_source_scope
from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
from curator_pretrain.stages.s01_normalize.source_adapter import normalize_records
from curator_pretrain.stages.s01_normalize.source_preparation import PreparedSourceRecord, source_cohort

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from pathlib import Path

    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.streaming.device import DeviceQueue

KEYS = pa.schema([
    ("rid", pa.string()), ("version", pa.string()), ("source", pa.string()), ("domain", pa.string()),
    ("snapshot", pa.string()), ("file_order", pa.int64()), ("rg", pa.int64()), ("row_idx", pa.int64()),
    ("locator", pa.string()), ("shard", pa.int64()), ("md5", pa.string()), ("exempt", pa.bool_()),
    ("block", pa.string()), ("pos", pa.int64()), ("priority", pa.int64()), ("role", pa.string()),
    ("label_pin", pa.string()), ("label_mode", pa.string()), ("recipe", pa.string()),
])
C1 = pa.schema([("rid", pa.string()), ("version", pa.string()), ("possible", pa.bool_()), ("domain", pa.string())])


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str).encode()


def text_table(rows):
    return pa.table({
        "trace_record_id": pa.array([r["trace_record_id"] for r in rows], pa.string()),
        "text": pa.array([r["text"] for r in rows], pa.large_string()),
        "trace_content_hash": pa.array([r["id"] for r in rows], pa.string()),
    })


@dataclass(frozen=True)
class RangeStats:
    clean: int
    baseline: int
    rejected: int
    domains: list[str]
    utf8_bytes: int
    maximum: int
    payload_bytes: int
    errors: int

    @classmethod
    def measure(cls, clean: list, baseline: list, rejected: list, payload_bytes: int) -> Self:
        lengths = [len(row["text"].encode("utf-8")) for row in clean]
        return cls(len(clean), len(baseline), len(rejected),
                   sorted({r["processing_domain"] for r in clean}), sum(lengths),
                   max(lengths, default=0), payload_bytes,
                   sum(row["normalization_outcome"] == "error" for row in rejected))


@dataclass(frozen=True)
class ProbeRows:
    """Expose only the row fields consumed by the existing C1 request builder."""

    sid: str
    text: pa.Table
    domains: pa.Array

    def __iter__(self) -> Iterator[dict]:
        for row, domain in zip(self.text.to_pylist(), self.domains.to_pylist(), strict=True):
            yield {
                "processing_domain": domain,
                "trace_source_id": self.sid,
                "trace_record_id": row["trace_record_id"],
                "text": row["text"],
                "id": row["trace_content_hash"],
            }


@dataclass(frozen=True)
class RangeContent:
    key: list
    clean: Iterable[dict] | None
    stats: RangeStats
    keys_for: Callable[[str], pa.Table]
    rejected_table: Callable[[], pa.Table]


class Source:
    def __init__(self, log, source, ref, cache, *, frozen=None):
        from curator_pretrain.stages.s01_normalize.native_stages import SourceNormalizationReader

        self.log, self.source, self.ref, self.cache = log, source, ref, cache
        self.sid = source["source_id"]
        config = frozen or log.run.config
        self.profile = source_profile(config, self.sid)
        self.raw = log.run.store.verify(ref)["metadata"]
        if self.raw.get("role", "training") != "training" or not self.raw.get("upstream_binding"):
            raise ContractError("Unsealed or evaluation input cannot enter the logical training graph")
        validate_source_scope(source, self.raw["files"])
        self.layout = normalization_layout(self.raw, self.profile)
        priority = log.run.config["dedup"].get("source_priority", [])
        self.priority = priority.index(self.sid) if self.sid in priority else len(priority)
        root = log.run.store.root / ref.relative_path
        self.options = dict(
            source=source, provenance=self.raw, raw_root=str(root),
            context=FragmentContext(log.temp, log.plan, log.temp.name, ref.artifact_id),
            maximum_records=log.run.max_records, profile=self.profile, defer_preparation=True, stream_file=True,
            batch_rows=min(log.settings["max_rows"], log.run.config["execution"].get("parquet_batch_rows", 1024)),
            arrow_use_threads=log.run.config["execution"].get("arrow_use_threads", False),
        )
        self.reader = SourceNormalizationReader(**self.options)
        files = {str(raw_file_path(root, item, self.raw)): ref.artifact_id for item in self.raw["files"]}
        if frozen is not None:
            from copy import copy

            adapter = copy(log.run)
            adapter.config = frozen
        else:
            adapter = log.run
        planned = adapter._raw_tasks(files)
        self.tasks = {str(t._metadata["project_output_order"]): t for t in planned}
        if len(self.tasks) != len(planned):
            raise ContractError("Duplicate logical task partition")
        self.frames, self.local, self.eof = {}, local(), {}
        self.range_blocks, self.range_domains = {}, {}
        self.restored = {}
        self.stack = ExitStack()

    def transforms(self):
        from nemo_curator.backends.base import BaseStageAdapter

        from curator_pretrain.registry.extensions import resolve_extensions
        from curator_pretrain.shared.paths import RECIPE_DIR
        from curator_pretrain.stages.s01_normalize.native_stages import FinalizeSourceNormalization

        if hasattr(self.local, "stages"):
            return self.local.stages
        routes = {}
        for domain, recipe in self.source["record_recipes"].items():
            bindings = resolve_extensions({"extensions": recipe["extensions"]}, RECIPE_DIR,
                whitespace_cap=self.profile["policy"]["normalize"]["max_whitespace_run_chars"])
            routes[domain] = (
                [s for b in (*bindings["cleaner"], *bindings["after_clean"]) for s in b.build()],
                [s for b in bindings["rules"] for s in b.build()],
            )
        prepare = source_binding(self.source).build()
        finish = FinalizeSourceNormalization(self.reader, route_stages=routes)
        for stage in [*prepare, finish]:
            stage.setup_on_node()
            stage.setup()
            self.stack.callback(stage.teardown)
        self.local.stages = [BaseStageAdapter(s) for s in prepare], finish
        return self.local.stages

    def task_identity(self, name):
        task = self.tasks[name]
        return [self.ref.to_dict(), self.sid, name, str(task.data[0]),
                list(task._metadata.get("project_raw_row_groups") or [])]

    def checkpoint(self, name, parts):
        """A task checkpoint is only an index. Every referenced range is revalidated on resume."""
        entries = []
        for path in parts:
            receipt = self.log.verify(path)
            origin, (task, start, count), _, _ = receipt["key"]
            if origin != self.ref.to_dict() or task != name or count != receipt["metadata"]["raw"]:
                raise ContractError("Wrong source, task or count in recovery receipt")
            entries.append((start, count, path.name, receipt["seal"]))
        end = 0
        for start, count, _, _ in sorted(entries):
            if start != end or count < 0 or (not count and len(entries) != 1):
                raise ContractError("Unsealed gap or repeated interval")
            end += count
        if not entries or self.eof.get(name) != end:
            raise ContractError("Task checkpoint does not reach the observed EOF")
        info = {"intervals": [list(v) for v in sorted(entries)], "eof": end}
        result = self.log.build("task_inventory", self.task_identity(name), lambda _: info)
        if self.log.verify(result)["metadata"] != info:
            raise ContractError("Recovery index conflicts with the source inventory")

    def restore(self, name):
        if not self.log.run.resuming:
            return False
        inventory = self.log.path("task_inventory", self.task_identity(name))
        if not inventory.exists():
            return False
        restored = {}
        try:
            metadata = self.log.verify(inventory)["metadata"]
            end = 0
            for start, count, component, identity in metadata["intervals"]:
                if len(component) != 64 or any(c not in "0123456789abcdef" for c in component):
                    raise ContractError("Invalid recovery component")
                path = self.log.root / "range" / component
                receipt = self.log.verify(path)
                source, span, block, _ = receipt["key"]
                if (start != end or count < 0 or start in restored or receipt["name"] != "range"
                        or receipt["seal"] != identity or source != self.ref.to_dict()
                        or span != [name, start, count] or receipt["metadata"]["raw"] != count):
                    raise ContractError("Stale source interval")
                end += count
                restored[start] = path, receipt
            if not restored or metadata["eof"] != end:
                raise ContractError("Incomplete restore interval")
        except (ContractError, ValueError, KeyError, TypeError, OSError) as exc:
            from uuid import uuid4

            with self.log.commit:
                self.log.run.coordinator_guard()
                if inventory.exists():
                    inventory.rename(self.log.root / ("stale-task-" + uuid4().hex))
            self.log.event("task_replay", source=self.sid, task=name, detail=str(exc))
            return False
        self.eof[name] = end
        self.restored[name] = restored
        self.log.count(reused_tasks=1, reused_raw_rows=end)
        return True

    def package_size(self, span: tuple, rows: list | None, target: int) -> int:
        size = len(encode(rows)) if rows else 0
        if size > target:
            msg = f"Read package too large: {self.sid}/{span}, {size} bytes"
            raise ContractError(msg)
        return size

    def packages(self):
        """Amortize small compatible reads without merging the provenance of their records."""
        from pathlib import Path
        from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout

        cfg = self.log.run.config["execution"]
        target = min(cfg["batch_decoded_bytes"], self.log.settings["ready_bytes"])
        window = min(cfg["task_window"], self.log.settings["max_requests"])
        current, total, layout = [], 0, None
        for span, rows in self.batches():
            task = self.tasks[span[0]]
            kind = raw_layout(Path(task.data[0]))
            size = self.package_size(span, rows, target)
            if current and (kind != layout or total + size > target or current[-1][0][0] == span[0]):
                yield current, total
                current, total = [], 0
            current.append((span, rows))
            total += size
            layout = kind
            if (len(current) >= window or total >= target // 2
                    or (task._metadata.get("task_weight") or 0) >= cfg["raw_task_bytes"]):
                yield current, total
                current, total = [], 0
        if current:
            yield current, total

    def batches(self):
        for key, task in self.tasks.items():
            if self.restore(key):
                for _, receipt in self.restored[key].values():
                    yield tuple(receipt["key"][1]), None
                continue
            self.log.count(read_tasks=1, planned_read_bytes=int(task._metadata.get("task_weight") or 0))
            yield from self.task_frames(key, task, self.log.access)

    def task_frames(self, key: str, task: FileGroupTask, access: Callable) -> Iterator[tuple]:
        from curator_pretrain.stages.s01_normalize.streaming import raw_batches

        start = 0
        records = self.reader.record_iterator(task)
        batches = raw_batches(records, self.options["batch_rows"],
                              min(self.log.settings["ready_bytes"],
                                  self.log.run.config["execution"]["batch_decoded_bytes"]))
        while True:
            with access("raw_decode"):
                original = next(batches, None)
            if original is None:
                break
            yield (key, start, len(original)), original
            start += len(original)
        import pyarrow.parquet as pq
        from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout
        from curator_pretrain.registry.l0_annotations import is_non_document
        from pathlib import Path

        path = Path(task.data[0])
        if raw_layout(path) == ("parquet", None):
            entry = self.reader._source_file_index[path.resolve()]
            if not is_non_document(self.source, entry.get("relative_name") or entry["name"], entry["sha256"]):
                with pq.ParquetFile(path) as file:
                    groups = task._metadata.get("project_raw_row_groups", range(file.num_row_groups))
                    expected = sum(file.metadata.row_group(i).num_rows for i in groups)
                if start != expected:
                    raise ContractError(f"Unexpected Parquet EOF in {path}/{key}")
        self.eof[key] = start
        if not start:
            yield (key, 0, 0), []

    def transform(self, span, original):
        import pandas as pd
        from nemo_curator.tasks import DocumentBatch

        stages, finish = self.transforms()
        frame = DocumentBatch(dataset_name=self.sid, data=pd.DataFrame([
            dict(trace_raw_locator=loc, trace_raw_payload=raw, trace_raw_issue=issue)
            for loc, raw, issue in original
        ]))
        expected = source_cohort(iter(original))
        stages[0]._post_process_task_ids([self.tasks[span[0]]], [frame], output_index_offset=span[1])
        for stage in stages:
            (frame,) = stage.process_batch([frame])
        prepared = [(r.trace_raw_locator, r.trace_source_prepared, r.trace_raw_issue)
                    for r in frame.to_pandas().itertuples(index=False)]
        if (any(not isinstance(v, PreparedSourceRecord) or (err and v.issue != err) for _, v, err in prepared)
                or source_cohort((loc, v.original, err) for loc, v, err in prepared) != expected):
            raise ContractError("Source preparation changed raw occurrence membership or order")
        baseline = []
        config=self.log.run.config
        transform=finish._transform
        if config.get("domain_hooks"):
            from functools import partial
            from curator_pretrain.registry.domain_hooks import process
            transform=partial(process,transform=transform,specs=config["domain_hooks"])
        clean, rejected = normalize_records(iter(prepared), self.source, self.raw, self.log.run.max_records,
            profile=self.profile, policy=self.profile["policy"]["normalize"], transform=transform,
            selected_domain=config.get("test_domain"),
            baseline=baseline if config.get("pipeline_mode")!="test" and config.get("df_view","D0")=="D0" else None)
        if len(clean) + len(rejected) != span[2]:
            raise ContractError(f"Raw range lost rows: {span}")
        return clean, baseline, rejected

    def recover(self, key):
        def replay():
            from curator_pretrain.stages.s01_normalize.native_stages import SourceNormalizationReader

            span = self.frames[key]
            name, start, size = span
            records = SourceNormalizationReader(**self.options).record_iterator(self.tasks[name])
            with self.log.access("raw_replay"):
                original = list(islice(records, start, start + size))
            if len(original) != size:
                raise ContractError(f"Short source replay for {self.sid}/{name} at {start}")
            clean, baseline, _ = self.transform(span, original)
            return encode([clean, baseline])

        return self.cache.get(key, replay)

    def project(self, block, side=0):
        return self.cache.projection((block, side), lambda: text_table(self.recover(block)[side]))

    def projected_rows(self, block, entries, side=0):
        import pyarrow.compute as pc

        table = self.project(block, side).take(pa.array([r["pos"] for r in entries], pa.int64()))
        for name, field in (("trace_record_id", "rid"), ("trace_content_hash", "version")):
            if not pc.all(pc.equal(table[name], pa.array([r[field] for r in entries], pa.string()))).as_py():
                raise ContractError(f"Wrong occurrence or version at {self.sid}/{block}")
        return table

    def record(self, row, md5, key, pos):
        loc = json.loads(row["trace_source_locator"])
        return dict(rid=row["trace_record_id"], version=row["id"], source=self.sid,
            domain=row["processing_domain"], snapshot=self.raw["source_snapshot_id"],
            file_order=loc["file_order"], rg=loc.get("row_group", 0), row_idx=loc["row_index"],
            locator=row["trace_source_locator"], shard=content_partition(row["id"], self.layout["partitions"]),
            md5=md5, exempt=row.get("trace_keep_fuzzy_duplicates", False), block=key, pos=pos,
            priority=self.priority, role="candidate", label_mode=row.get("trace_l0_scope"),
            label_pin=row.get("trace_l0_file_receipt") or row.get("trace_l0_certificate_sha256"),
            recipe=row.get("trace_domain_recipe_sha256"))

    def stage(self, span, original, devices, policies):
        if original is None:
            part, receipt = self.restored[span[0]][span[1]]
            key = receipt["key"]
            self.frames[key[2]] = span
            self.range_blocks[part] = key[2]
            self.range_domains[part] = tuple(receipt["metadata"]["domains"])
            for side in ("baseline", "clean"):
                self.log.event(side + "_batch_ready", source=self.sid, span=span, restored=True,
                               rows=receipt["metadata"][side], content_block=key[2],
                               **({"max_record_utf8_bytes": receipt["metadata"]["max_record_utf8_bytes"]}
                                  if side == "clean" else {}))
            if receipt["metadata"]["clean"] and policies:
                scope = receipt["metadata"]["probe_policy"]
                def restored_probe():
                    ready = self.log.path("c1", _probe_key(self.log, key, scope))
                    if ready.exists():
                        try:
                            self.log.verify(ready)
                            return ready
                        except (ValueError, KeyError, ContractError, OSError):
                            pass
                    return _probe(self.log, devices, key, self.recover(key[2])[0], policies)
                self.queue_probe(restored_probe, block=key[2])
            return part
        clean, baseline, rejected = self.transform(span, original) if original else ([], [], [])
        payload = encode([clean, baseline])
        stats = RangeStats.measure(clean, baseline, rejected, len(payload))
        block = hashlib.sha256(payload).hexdigest()
        self.frames[block] = span
        if clean or baseline:
            self.cache.put(block, payload)
            if clean:
                self.cache.remember((block, 0), text_table(clean))
            if baseline:
                self.cache.remember((block, 1), text_table(baseline))
        key = [self.ref.to_dict(), list(span), block, hashlib.sha256(encode(rejected)).hexdigest()]
        content = RangeContent(
            key, clean, stats,
            lambda name: self.range_keys(name, clean if name == "clean" else baseline, block),
            lambda: self.rejection_table(rejected),
        )
        return self.publish_range(content, devices, policies)

    def range_keys(self, name: str, rows: list, block: str) -> pa.Table:
        from curator_pretrain.stages.s01_normalize.exact_keys import KEY

        def projected():
            for i, row in enumerate(rows):
                retained = None
                if name == "clean" and hasattr(self, "base") and row.get("trace_md5_content_hash") == row["id"]:
                    value = row.get(KEY)
                    if isinstance(value, str) and len(value) == 32 and all(c in "0123456789abcdef" for c in value):
                        retained = value
                yield self.record(row, retained, block, i)
        return pa.Table.from_pylist(list(projected()), schema=KEYS)

    @staticmethod
    def rejection_table(rejected: list) -> pa.Table:
        return pa.table({
            "rid": pa.array([r["trace_record_id"] for r in rejected], pa.string()),
            "reason": pa.array([r["reason_code"] for r in rejected], pa.string()),
            "payload": pa.array([encode(r).decode() for r in rejected], pa.large_string()),
        })

    def dispatch_ready(self, content: RangeContent, devices: DeviceQueue, policies: dict) -> None:
        key, stats = content.key, content.stats
        span, block = tuple(key[1]), key[2]
        self.log.count(body_utf8_bytes=stats.utf8_bytes, encoded_cache_bytes=stats.payload_bytes,
                       source_input_rows=span[-1], source_clean_rows=stats.clean)
        # C1 has its own failure and publication boundary. Neither Exact consumes its future.
        self.log.event("baseline_batch_ready", source=self.sid, span=span, rows=stats.baseline,
                       content_block=block, restored=False)
        self.log.event("clean_batch_ready", source=self.sid, span=span, rows=stats.clean, content_block=block,
                       file=str(self.tasks[span[0]].data[0]) if hasattr(self, "tasks") else span[1],
                       utf8_bytes=stats.utf8_bytes, max_record_utf8_bytes=stats.maximum,
                       cached_payload_bytes=stats.payload_bytes)
        if stats.clean:
            if policies:
                self.queue_probe(_probe, self.log, devices, key, content.clean, policies, replay_key=block)
            pauses=self.log.run.config.get("diagnostic_pauses",{})
            if not {"md5","md5:"+self.sid}.intersection(pauses) and not hasattr(self, "base"):
                from curator_pretrain.streaming.forks import native

                def early_keys():
                    table = self.project(block)
                    hashes = native(devices, table, [self.sid, block, "clean"])
                    self.log.event("md5_ready", source=self.sid, block=block, rows=len(hashes))
                    return table.select(["trace_record_id", "trace_content_hash"]).append_column(
                        "md5", pa.array(hashes, pa.string()))

                with self.log.lock:
                    if (self.sid, block) in self.log.prekeys:
                        raise ContractError("Repeated prepared occurrence batch")
                    # The queue holds a recoverable block, never a closure over the raw package.
                    self.log.prekeys[self.sid, block] = self.log.key_writer.submit(early_keys)
            self.log.event("range_dispatched", source=self.sid, block=block, span=span,
                           consumers=["c1", "md5"], historical=hasattr(self, "base"))

    def publish_range(self, content: RangeContent, devices: DeviceQueue, policies: dict) -> Path:
        """One publication path for in-process rows and IPC projections, including empty frames."""
        self.dispatch_ready(content, devices, policies)
        key, stats = content.key, content.stats

        def write(folder):
            import pyarrow.parquet as pq
            for name in ("clean", "baseline"):
                keys = content.keys_for(name)
                if name=="baseline" and self.log.run.config.get("df_view") in ("D1","D2"):
                    keys=pq.read_table(folder/"clean.parquet",use_threads=False)
                self.log.table(folder, name, keys)
                if name == "clean":
                    by_domain = {}
                    for position, domain in enumerate(keys["domain"].to_pylist()):
                        by_domain.setdefault(domain, []).append(position)
                    if len(by_domain) > 1:
                        # Keep raw order for Exact. Multiple consumers can read a single domain's
                        # narrow offsets from the same sidecar without scanning the other domains.
                        offsets = [by_domain[d] for d in sorted(by_domain)]
                        positions = pa.array([pos for group in offsets for pos in group], pa.int64())
                        self.log.table(folder, "routes", keys.select(
                            ["rid", "version", "domain", "source", "block", "pos"]).take(positions),
                            row_groups=[len(group) for group in offsets])
            self.log.table(folder, "rejected", content.rejected_table())
            shared = self.log.run.config.get("df_view") in ("D1", "D2")
            return dict(raw=stats.clean + stats.rejected, clean=stats.clean,
                        baseline=stats.clean if shared else stats.baseline, rejected=stats.rejected,
                        max_record_utf8_bytes=stats.maximum,
                        domains=stats.domains,
                        probe_policy=digest({domain: policies[domain] for domain in stats.domains}) if policies else None,
                        errors=stats.errors)

        part = self.log.build("range", key, write)
        self.range_blocks[part] = key[2]
        self.range_domains[part] = tuple(stats.domains)
        return part

    def queue_probe(self, callback, *args, replay_key=None, block=None):
        # Do not stall A/B on C1. Under pressure queue a recoverable reference instead of retaining bodies.
        admitted = self.log.probe_slots.acquire(blocking=False)
        try:
            if not admitted and replay_key is not None:
                log, devices, key, rows, policies = args
                use_columns = isinstance(rows, ProbeRows)
                def from_cache():
                    if use_columns:
                        pair = self.cache.lookup_columns((replay_key, 0), (replay_key, "domains"))
                        if pair is not None:
                            log.count(product_probe_column_hits=1)
                            return _probe(log, devices, key, ProbeRows(self.sid, *pair), policies)
                    return _probe(log, devices, key, self.recover(replay_key)[0], policies)
                future = self.log.probe_writer.submit(from_cache)
                self.log.count(probe_references=1)
            else:
                future = self.log.probe_writer.submit(callback, *args)
        except BaseException:
            if admitted:
                self.log.probe_slots.release()
            raise
        if admitted:
            future.add_done_callback(lambda _: self.log.probe_slots.release())
        with self.log.lock:
            self.log.probe_futures.setdefault(self.sid, []).append(future)
            self.log.block_probes[self.sid, block or replay_key] = future


def _probe_key(log, key, policy):
    # Bind the interpretation of 'possible' on restart. V1 receipts sometimes
    # incorporated a live Bloom. They cannot prove a V2 feature-only negative.
    return [key, policy, "feature-only-v2"] if log.run.config.get("pipeline_mode") else [key, policy]


def _probe(log, devices, key, clean, policies):
    domains = {}
    for row in clean:
        domains.setdefault(row["processing_domain"], []).append(row)
    scopes = {domain: policies[domain] for domain in domains}

    def write(folder):
        import pyarrow.compute as pc

        def requests():
            for domain, group in sorted(domains.items()):
                yield text_table(group), {
                    "domain": domain, "policy": policies[domain], "scratch": str(log.temp / "cuda"),
                    "_origin": [group[0]["trace_source_id"], key[2], domain],
                }, domain

        columns = []
        for table, domain, result in devices.map_batches("c1", requests()):
            possible = result["possible"]
            if possible.null_count or not result["trace_record_id"].equals(table["trace_record_id"]):
                raise ContractError("C1 changed occurrence order or returned a missing bit")
            columns.append(pa.Table.from_arrays([
                table["trace_record_id"], table["trace_content_hash"], possible, pa.repeat(domain, len(table)),
            ], schema=C1))
        flags = pa.concat_tables(columns) if columns else C1.empty_table()
        log.table(folder, "c1", flags, row_groups=[len(col) for col in columns])
        return {"rows": len(flags), "possible": int(pc.sum(flags["possible"]).as_py() or 0)}

    return log.build("c1", _probe_key(log, key, digest(scopes)), write)


def seal_probes(log, sid, ranges, parts):
    from curator_pretrain.streaming.material import directory, material, output, route_proof, same, view

    parts = sorted(parts)
    seals = [log.verify(p) for p in parts]

    def produce(folder):
        with log.sql() as db:
            if parts:
                view(db, "probes", [part / "c1.parquet" for part in parts])
                output(db, folder / "c1.parquet", "SELECT * FROM probes")
            else:
                log.table(folder, "c1", pa.Table.from_pylist([], schema=C1))
            view(db, "clean", [directory(log.run, ranges) / "clean.parquet"])
            view(db, "result", [folder / "c1.parquet"])
            same(db, "clean", "result", "rid,version,domain")
            routes = route_proof(db, "result", folder, "c1.parquet", "rid,version,domain,possible")
        return {"source": sid, "routes": routes, "rows": sum(s["metadata"]["rows"] for s in seals)}

    return material(log, "probes", [sid, [s["seal"] for s in seals]], [ranges], produce)
