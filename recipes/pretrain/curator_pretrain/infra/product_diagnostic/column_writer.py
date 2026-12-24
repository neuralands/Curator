# SPDX-License-Identifier: Apache-2.0
"""Columnar private L2 writer keeping native decision/lineage construction and content checks."""

from collections import OrderedDict, defaultdict
from functools import partial
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import RECORD_COLUMN_TYPES, table_from_rows, validate_tracing_columns
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.sealed_files import DigestWriter
from curator_pretrain.registry.file_inheritance import WAITING
from curator_pretrain.streaming import publication

NARROW = [
    "trace_record_id",
    "trace_source_id",
    "trace_source_locator",
    "trace_source_snapshot_id",
    "trace_content_hash",
    "level",
]
UPDATED = [
    "trace_native_exact_md5",
    "trace_md5_content_hash",
    "trace_logical_parent",
    "trace_clean_keep",
    "trace_selection_reason",
    "trace_decision_status",
    "level",
]


class ColumnWriter:
    def __init__(self, snapshot, settings, adopted=None):
        self.snapshot = snapshot
        self.cap = settings["writer_bytes"]
        self.target = min(self.cap, settings["writer_target_bytes"])
        self.tables = defaultdict(list)
        self.sizes = defaultdict(int)
        self.total = 0
        self.files = OrderedDict()
        self.adopted = adopted
        self.max_open = max(1, min(8, settings["open_files"] // max(1, settings.get("transform_workers", 11))))
        self.file_target = 128 << 20
        self.file_rows = 1_000_000

    def write(self, channel, source, table):
        key = channel, source
        size = table.get_total_buffer_size()
        while self.total and self.total + size > self.cap:
            self.flush(max(self.sizes, key=self.sizes.get))
        self.tables[key].append(table)
        self.sizes[key] += size
        self.total += size
        if self.sizes[key] >= self.target:
            self.flush(key)

    def flush(self, key):
        tables = self.tables.pop(key)
        size = self.sizes.pop(key)
        self.total -= size
        # Native table_from_rows unions missing keys as null; Arrow default promotion does the same.
        try:
            table = pa.concat_tables(tables, promote_options="default")
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            # Same native row conversion for heterogeneous optional field types.
            table = table_from_rows([row for part in tables for row in part.to_pylist()])
        channel = key[0]
        if channel == "data":
            validate_tracing_columns(table)
        current = self.files.get(key)
        if current is not None and set(current["schema"].names) == set(table.schema.names):
            # Column order is physical layout. Keep the first compatible schema's
            # order so independently decoded source frames can share a shard.
            table = table.select(current["schema"].names)
        if current is not None and (
            not current["schema"].equals(table.schema, check_metadata=True)
            or current["sink"].tell() >= self.file_target
            or current["rows"] + table.num_rows > self.file_rows
        ):
            self.finish_file(key)
            current = None
        if current is None:
            if len(self.files) >= self.max_open:
                self.finish_file(next(iter(self.files)))
            # Private coordinator only: reserve part numbers on open so distinct
            # source streams in this channel can stay open concurrently.
            folder = self.snapshot.work / channel
            folder.mkdir(exist_ok=True)
            index = self.snapshot._next_parts.get(channel, 0)
            path = folder / f"part-{index:06d}.parquet"
            stream = path.open("xb")
            self.snapshot._next_parts[channel] = index + 1
            sink = DigestWriter(stream)
            try:
                dictionary = [
                    name
                    for name in table.schema.names
                    if name not in {"text", "source_payload_json", "trace_l0_labels_json", "trace_source_locator"}
                ]
                parquet = pq.ParquetWriter(
                    sink, table.schema, compression="zstd", compression_level=1, use_dictionary=dictionary
                )
            except BaseException:
                stream.close()
                path.unlink(missing_ok=True)
                raise
            current = {
                "schema": table.schema,
                "stream": stream,
                "path": path,
                "sink": sink,
                "writer": parquet,
                "rows": 0,
            }
            self.files[key] = current
        else:
            self.files.move_to_end(key)
        try:
            current["writer"].write_table(table)
            current["rows"] += table.num_rows
        except BaseException:
            self.files.pop(key)
            try:
                current["writer"].close()
            finally:
                current["stream"].close()
                current["path"].unlink(missing_ok=True)
            raise
        if current["sink"].tell() >= self.file_target or current["rows"] >= self.file_rows:
            self.finish_file(key)

    def finish_file(self, key):
        current = self.files.pop(key)
        path = current["path"]
        try:
            current["writer"].close()
            current["sink"].flush()
        except BaseException:
            current["stream"].close()
            path.unlink(missing_ok=True)
            raise
        current["stream"].close()
        channel = key[0]
        self.snapshot._written_digests[path] = (path.stat(), current["sink"].hasher.hexdigest())
        self.snapshot.counts[channel] = self.snapshot.counts.get(channel, 0) + current["rows"]
        if self.adopted is not None:
            self.adopted([path])

    def close(self):
        try:
            for key in list(self.tables):
                self.flush(key)
        finally:
            for key in list(self.files):
                self.finish_file(key)


class Capture:
    def __init__(self, evidence):
        self.evidence = evidence
        self.rows = defaultdict(list)

    def write(self, channel, source, row):
        if channel in ("data", "rejected"):
            self.rows[channel].append(row)
        else:
            self.evidence.write(channel, source, row)


def emit_block(block, entries, table, refs, parents, evidence, body):
    import struct

    narrow = table.select(NARROW).to_pylist()
    sid = entries[0]["source"]
    if any(e["source"] != sid or e["adopted"] for e in entries):
        raise ContractError("Unexpected mixed or adopted Arrow frame")

    # The repository content_id calls .encode("utf-8"). Supply exactly those
    # original Arrow bytes while retaining the native decision construction.
    class Utf8:
        def __init__(self, value):
            self.value = value

        def encode(self, encoding):
            if encoding != "utf-8":
                raise ContractError("Unexpected content hash encoding")
            return self.value

    index = 0
    for chunk in table["text"].chunks:
        if chunk.null_count:
            raise ContractError("Null cached text")
        width = 8 if pa.types.is_large_string(chunk.type) else 4
        if not (pa.types.is_string(chunk.type) or pa.types.is_large_string(chunk.type)):
            raise ContractError("Unexpected cached text type")
        _, offsets, data = chunk.buffers()
        fmt = "<q" if width == 8 else "<i"
        buf = memoryview(data)
        for i in range(chunk.offset, chunk.offset + len(chunk)):
            left = struct.unpack_from(fmt, offsets, i * width)[0]
            right = struct.unpack_from(fmt, offsets, (i + 1) * width)[0]
            narrow[index]["text"] = Utf8(buf[left:right])
            index += 1
    if index != len(narrow):
        raise ContractError("Cached text coverage changed")
    readers = {sid: SimpleNamespace(recover=lambda _block: (narrow, None))}
    capture = Capture(evidence)
    append = partial(publication._append_row, capture, refs, parents)
    publication._emit_block(block, entries, readers, append)
    positions = {entry["rid"]: entry["pos"] for entry in entries}
    if sum(map(len, capture.rows.values())) != len(entries) or len(positions) != len(entries):
        raise ContractError("Arrow L2 frame coverage changed")
    for channel, rows in capture.rows.items():
        indices = [positions[r["trace_record_id"]] for r in rows]
        if indices and all(pos == indices[0] + offset for offset, pos in enumerate(indices)):
            result = table.slice(indices[0], len(indices))
        else:
            result = table.take(pa.array(indices, type=pa.int64()))
        if channel == "data":
            result = result.drop([k for k in WAITING if k in result.column_names])
        for col in UPDATED:
            # Native builder preserves level on rejected rows (narrow carries it).
            arr = pa.array([r.get(col) for r in rows], type=RECORD_COLUMN_TYPES.get(col))
            idx = result.schema.get_field_index(col)
            result = result.append_column(col, arr) if idx < 0 else result.set_column(idx, col, arr)
        body.write(channel, sid, result)
