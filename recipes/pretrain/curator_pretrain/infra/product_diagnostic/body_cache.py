# SPDX-License-Identifier: Apache-2.0
"""Private bounded cache of the canonical clean view, bound to the full sealed block by its feed receipt."""

import fcntl
import hashlib
import json
import os
import struct
import tempfile
from pathlib import Path

import zstandard as zstd

CAP = 16 << 30
MAX_FRAME = 768 << 20


def _capture_json(clean, baseline):
    from curator_pretrain.infra.frame_digest import measure_body

    root = Path(os.environ["CURATOR_F_L2_BODY_DIR"])
    fd, name = tempfile.mkstemp(dir=root, suffix=".part")
    temp = Path(name)
    hasher = hashlib.sha256()
    length = 0
    buffer = bytearray()
    try:
        with os.fdopen(fd, "w+b") as f:
            f.write(b"\0" * 8)
            with zstd.ZstdCompressor(level=1).stream_writer(f, closefd=False) as writer:

                def put(data):
                    nonlocal length
                    hasher.update(data)
                    length += len(data)
                    if len(data) >= 1 << 20:
                        if buffer:
                            writer.write(buffer)
                            buffer.clear()
                        writer.write(data)
                    else:
                        buffer.extend(data)
                        if len(buffer) >= 1 << 20:
                            writer.write(buffer)
                            buffer.clear()

                size, block = measure_body(clean, baseline, clean_sink=put)
                if buffer:
                    writer.write(buffer)
            f.seek(0)
            f.write(struct.pack(">Q", length))
        compressed = temp.stat().st_size
        stored = False
        with (root / "quota").open("a+b") as quota:
            fcntl.flock(quota, fcntl.LOCK_EX)
            quota.seek(0)
            usage = int(quota.read() or b"0")
            target = root / (block + ".zst")
            if target.exists():
                stored = True
            elif length <= MAX_FRAME and compressed + usage <= CAP:
                temp.rename(target)
                quota.seek(0)
                quota.truncate()
                quota.write(str(usage + compressed).encode())
                quota.flush()
                stored = True
        pin = (
            dict(block=block, clean_sha256=hasher.hexdigest(), clean_bytes=length, rows=len(clean), format="json")
            if stored
            else None
        )
        return size, block, pin
    finally:
        temp.unlink(missing_ok=True)


def _read_json(root, block, pin):
    from curator_pretrain.core.contracts import ContractError

    path = root / (block + ".zst")
    with path.open("rb") as stream:
        (size,) = struct.unpack(">Q", stream.read(8))
        if size > MAX_FRAME or size != pin["clean_bytes"] or pin["block"] != block:
            raise ContractError("Clean cache frame receipt mismatch")
        with zstd.ZstdDecompressor().stream_reader(stream) as reader:
            body = reader.read(size + 1)
    if len(body) != size or hashlib.sha256(body).hexdigest() != pin["clean_sha256"]:
        raise ContractError("Clean cache frame no longer matches its authenticated feed receipt")
    try:
        import msgspec

        rows = msgspec.json.decode(body)
    except (ImportError, ValueError):
        rows = json.loads(body)
    if not isinstance(rows, list) or len(rows) != pin["rows"]:
        raise ContractError("Clean cache row coverage mismatch")
    return rows


def _json_compatible(value):
    if value is None or type(value) in (str, int, bool, float):
        return True
    if isinstance(value, (tuple, list)):
        return all(_json_compatible(x) for x in value)
    if isinstance(value, dict):
        return all(type(k) is str and _json_compatible(v) for k, v in value.items())
    return False


def capture(clean, baseline, *, return_table=False):
    import pyarrow as pa

    from curator_pretrain.core.artifacts import table_from_rows
    from curator_pretrain.infra.frame_digest import measure_body
    from curator_pretrain.infra.sealed_files import DigestWriter

    def fallback():
        result = _capture_json(clean, baseline)
        return (*result, None) if return_table else result

    from curator_pretrain.streaming.source import encode

    canonical = (
        clean
        if all(_json_compatible(row) for row in clean)
        else [row if _json_compatible(row) else json.loads(encode(row)) for row in clean]
    )
    try:
        table = table_from_rows(canonical)
    except (pa.ArrowException, TypeError, ValueError, OverflowError):
        return fallback()
    if table.get_total_buffer_size() > MAX_FRAME:
        return fallback()
    size, block = measure_body(clean, baseline)
    root = Path(os.environ["CURATOR_F_L2_BODY_DIR"])
    fd, name = tempfile.mkstemp(dir=root, suffix=".part")
    temp = Path(name)
    os.close(fd)
    try:
        with temp.open("wb") as stream:
            sink = DigestWriter(stream)
            with pa.ipc.new_file(sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd")) as w:
                w.write_table(table)
            sink.flush()
            if sink.position != stream.tell():
                raise RuntimeError("Arrow cache digest length changed")
            sha = sink.hasher.hexdigest()
        compressed = temp.stat().st_size
        stored = False
        with (root / "quota").open("a+b") as quota:
            fcntl.flock(quota, fcntl.LOCK_EX)
            quota.seek(0)
            usage = int(quota.read() or b"0")
            target = root / (block + ".arrow")
            if target.exists():
                stored = True
            elif compressed + usage <= CAP:
                temp.rename(target)
                quota.seek(0)
                quota.truncate()
                quota.write(str(usage + compressed).encode())
                quota.flush()
                stored = True
        pin = (
            dict(
                block=block,
                clean_sha256=sha,
                clean_bytes=table.get_total_buffer_size(),
                cache_bytes=compressed,
                rows=table.num_rows,
                format="arrow",
            )
            if stored
            else None
        )
        return (size, block, pin, table) if return_table else (size, block, pin)
    finally:
        temp.unlink(missing_ok=True)


def cache_path(root, block, pin):
    return root / (block + (".arrow" if pin.get("format") == "arrow" else ".zst"))


def read_table(root, block, pin):
    import pyarrow as pa

    from curator_pretrain.core.artifacts import file_sha256
    from curator_pretrain.core.contracts import ContractError

    path = cache_path(root, block, pin)
    if (
        pin["block"] != block
        or pin["format"] != "arrow"
        or path.stat().st_size != pin["cache_bytes"]
        or file_sha256(path) != pin["clean_sha256"]
    ):
        raise ContractError("Arrow cache receipt mismatch")
    with pa.memory_map(str(path), "r") as f:
        table = pa.ipc.open_file(f).read_all()
    if table.num_rows != pin["rows"] or table.get_total_buffer_size() > MAX_FRAME:
        raise ContractError("Arrow cache frame row or byte mismatch")
    return table


def read_clean(root, block, pin):
    if pin.get("format") == "arrow":
        return read_table(root, block, pin).to_pylist()
    return _read_json(root, block, pin)


def install():
    # Global still uses the original Source.recover for any full two-view replay.
    # Clean-only cache is consumed solely by the verified L2 writer.
    return None
