# SPDX-License-Identifier: Apache-2.0
"""Task-local CPU preparation and narrow Arrow IPC for the Product driver."""

from __future__ import annotations

import hashlib
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass
from threading import local
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pyarrow as pa

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.product_projection import field_table
from curator_pretrain.streaming.source import ProbeRows, RangeContent, RangeStats, Source, encode, text_table

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.streaming.device import DeviceQueue


def _pack(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


@dataclass(frozen=True)
class Packet:
    span: tuple[str, int, int]
    block: str
    rejected_hash: str
    stats: RangeStats
    tables: dict[str, bytes]
    shared: bool

    @property
    def size(self) -> int:
        return sum(map(len, self.tables.values()))

    def publish(self, reader: Source, devices: DeviceQueue, policies: dict) -> Path:
        stats = self.stats
        block = self.block
        if self.span[2] != stats.clean + stats.rejected:
            msg = "Product worker changed occurrence coverage"
            raise ContractError(msg)
        tables = {name: pa.ipc.open_stream(data).read_all() for name, data in self.tables.items()}
        for name, count in (("clean", stats.clean), ("baseline", stats.baseline), ("rejected", stats.rejected)):
            if len(tables[name]) != count:
                msg = f"Wrong Product IPC row count for {name}"
                raise ContractError(msg)
        cache = reader.cache
        reader.frames[block] = self.span
        probe = None
        if stats.clean:
            text = tables["text"]
            if len(text) != stats.clean or ("fields" in tables and len(tables["fields"]) != stats.clean):
                msg = "Product worker returned incomplete clean columns"
                raise ContractError(msg)
            # A separate buffer prevents the probe cache from pinning the entire key table.
            domains = tables["clean"]["domain"].combine_chunks()
            probe = ProbeRows(reader.sid, text, domains)
            cache.remember((block, 0), text)
            cache.remember((block, "domains"), domains)
            if "fields" in tables:
                cache.remember((block, "verification", cache.verification_fields), tables["fields"])
        if stats.baseline:
            baseline = tables["text" if self.shared else "baseline_text"]
            if len(baseline) != stats.baseline:
                msg = "Product worker returned incomplete baseline columns"
                raise ContractError(msg)
            cache.remember((block, 1), baseline)
        reader.log.count(
            product_feed_frames=1,
            product_feed_ipc_bytes=self.size,
            product_feed_shared_baseline=int(self.shared),
            product_feed_unretained_bytes=stats.payload_bytes,
        )
        key = [reader.ref.to_dict(), list(self.span), block, self.rejected_hash]
        content = RangeContent(key, probe, stats, tables.__getitem__, lambda: tables["rejected"])
        return reader.publish_range(content, devices, policies)


def prepare_frame(
    reader: Source, span: tuple[str, int, int], original: list, names: tuple[str, ...], field_bytes: int
) -> Packet:
    clean, baseline, rejected = reader.transform(span, original) if original else ([], [], [])
    payload = encode([clean, baseline])
    block = hashlib.sha256(payload).hexdigest()
    stats = RangeStats.measure(clean, baseline, rejected, len(payload))
    del payload
    tables = {
        "clean": _pack(reader.range_keys("clean", clean, block)),
        "baseline": _pack(reader.range_keys("baseline", baseline, block)),
        "rejected": _pack(reader.rejection_table(rejected)),
    }
    shared = (
        bool(clean)
        and len(clean) == len(baseline)
        and all(
            left["trace_record_id"] == right["trace_record_id"]
            and left["id"] == right["id"]
            and left["text"] == right["text"]
            for left, right in zip(clean, baseline, strict=True)
        )
    )
    if clean:
        tables["text"] = _pack(text_table(clean))
        fields = field_table(clean, names, field_bytes)
        if fields is not None:
            tables["fields"] = _pack(fields)
    if baseline and not shared:
        tables["baseline_text"] = _pack(text_table(baseline))
    return Packet(span, block, hashlib.sha256(encode(rejected)).hexdigest(), stats, tables, shared)


class _TaskReader(Source):
    """Only the task-local subset of Source. The driver owns the ledger, seals and device queue."""

    def __init__(self, spec: dict, key: str, task: FileGroupTask, stack: ExitStack) -> None:
        from curator_pretrain.stages.s01_normalize.native_stages import SourceNormalizationReader

        self.options = spec["options"]
        self.source = self.options["source"]
        self.sid = self.source["source_id"]
        self.profile = self.options["profile"]
        self.raw = self.options["provenance"]
        self.layout = spec["layout"]
        self.priority = spec["priority"]
        self.reader = SourceNormalizationReader(**self.options)
        self.stack = stack
        self.local = local()
        self.tasks = {key: task}
        self.eof = {}
        self.log = SimpleNamespace(
            run=SimpleNamespace(config=spec["config"], max_records=self.options["maximum_records"]),
            settings=spec["settings"],
        )


def frames(key: str, task: FileGroupTask, spec: dict) -> Generator[Packet, None, int]:
    """Reuse the raw reader, L0 checks, batch boundaries and EOF check. One file credit per worker."""
    with ExitStack() as stack:
        reader = _TaskReader(spec, key, task, stack)
        source = reader.task_frames(key, task, nullcontext)
        stack.callback(source.close)
        for span, rows in source:
            reader.package_size(span, rows, spec["reserve"])
            packet = prepare_frame(reader, span, rows, spec["names"], spec["field_bytes"])
            if packet.size > spec["ipc_limit"]:
                msg = "Product projection exceeds reserved IPC bytes"
                raise ContractError(msg)
            yield packet
            del packet
        return reader.eof[key]
