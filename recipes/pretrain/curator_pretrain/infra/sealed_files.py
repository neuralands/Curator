# SPDX-License-Identifier: Apache-2.0
"""Bounded, coordinator-local SHA-256 proofs for immutable payloads."""

from __future__ import annotations

import hashlib
import os
import stat
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    from pathlib import Path


def _identity(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_mtime_ns


class SealedFileChecks:
    """Share a completed digest only while the same regular file has the same version."""

    def __init__(self, max_entries: int = 32768):
        self.max_entries = max_entries
        self._digests: OrderedDict[tuple[Path, tuple[int, ...]], str] = OrderedDict()
        self._lock = threading.Lock()
        self._pending: dict[tuple[Path, tuple[int, ...]], Future[str]] = {}
        self.coalesced_bytes = 0
        self.observer = None

    def checksum(self, path: Path, *, fresh: bool) -> tuple[str, bool, int]:
        observer = self.observer
        if observer is None:
            return self._checksum(path, fresh)[:3]
        started = time.monotonic()
        try:
            digest, reused, size, action, version = self._checksum(path, fresh)
        except BaseException as exc:
            observer(path=str(path), action="failed", fresh=fresh, elapsed_s=time.monotonic()-started,
                     error=type(exc).__name__)
            raise
        observer(path=str(path), action=action, fresh=fresh, version=version, sha256=digest,
                 elapsed_s=time.monotonic()-started, bytes=size, hashed_bytes=0 if reused else size)
        return digest, reused, size

    def _checksum(self, path, fresh):
        current = path.stat()
        key = _identity(current)
        entry = (path, key)
        # A whole-second ctime can cover many different in-place writes on shared storage.
        # On those files verify bytes again, even if the inode, size and mtime still match.
        cacheable = (
            stat.S_ISREG(current.st_mode)
            and current.st_ino > 0
            and current.st_ctime_ns > 0
            and current.st_ctime_ns % 1_000_000_000 != 0
        )
        if cacheable and not fresh:
            with self._lock:
                digest = self._digests.get(entry)
                if digest is not None:
                    self._digests.move_to_end(entry)
                    return digest, True, current.st_size, "cached", key
                pending = self._pending.get(entry)
                owner = pending is None
                if owner:
                    pending = self._pending[entry] = Future()
            if not owner:
                digest = pending.result()
                if _identity(path.stat()) != key:
                    raise ContractError(f"Sealed file changed while waiting: {path}")
                with self._lock:
                    self.coalesced_bytes += current.st_size
                return digest, True, current.st_size, "coalesced", key
        else:
            pending = None
        try:
            digest = self._read(path, key)
            if cacheable:
                with self._lock:
                    self._digests[entry] = digest
                    self._digests.move_to_end(entry)
                    if len(self._digests) > self.max_entries:
                        self._digests.popitem(last=False)
            if pending is not None:
                pending.set_result(digest)
            return digest, False, current.st_size, "hashed" if cacheable else "unreliable_version", key
        except BaseException as error:
            if pending is not None:
                pending.set_exception(error)
            raise
        finally:
            if pending is not None:
                with self._lock:
                    self._pending.pop(entry, None)

    @staticmethod
    def _read(path: Path, key: tuple[int, ...]) -> str:
        with path.open("rb") as stream:
            opened = _identity(os.fstat(stream.fileno()))
            if opened != key:
                msg = f"Sealed file changed before hashing: {path}"
                raise ContractError(msg)
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if _identity(os.fstat(stream.fileno())) != key or _identity(path.stat()) != key:
                msg = f"Sealed file changed while hashing: {path}"
                raise ContractError(msg)
        return digest


def seal_version(folder: Path) -> str | None:
    """Fingerprint membership and local identities around a producer audit. Never proof of bytes alone."""
    signature = hashlib.sha256()
    for path in sorted(folder.rglob("*")):
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            continue
        if not stat.S_ISREG(info.st_mode) or not info.st_ino or not info.st_ctime_ns % 1_000_000_000:
            return None
        signature.update(repr((str(path.relative_to(folder)), _identity(info))).encode())
    return signature.hexdigest()


class DigestWriter:
    """Digest only bytes accepted by an append-only Parquet sink, including its footer."""
    mode = "wb"

    def __init__(self, sink):
        self.sink = sink
        self.hasher = hashlib.sha256()
        self.position = 0

    @property
    def closed(self):
        return self.sink.closed

    def tell(self):
        return self.position

    def writable(self):
        return True

    def flush(self):
        self.sink.flush()

    def write(self, data):
        if self.sink.tell() != self.position:
            raise ContractError("Cannot hash a rewritten stream incrementally")
        n = self.sink.write(data)
        if n != memoryview(data).nbytes:
            raise OSError("Short sequential Parquet write")
        self.hasher.update(data)
        self.position += n
        return n


def write_parquet_digest(path, table, *, row_groups=None):
    import pyarrow.parquet as pq

    with path.open("xb") as stream:
        writer = DigestWriter(stream)
        if row_groups is None:
            pq.write_table(table, writer, compression="zstd")
        else:
            offset = 0
            with pq.ParquetWriter(writer, table.schema, compression="zstd") as output:
                for count in row_groups:
                    if count <= 0 or offset + count > len(table):
                        raise ContractError("Invalid Parquet row group boundary")
                    output.write_table(table.slice(offset, count), row_group_size=count)
                    offset += count
            if offset != len(table):
                raise ContractError("Missing Parquet row group contribution")
        writer.flush()
        os.fsync(stream.fileno())
        if writer.position != os.fstat(stream.fileno()).st_size:
            raise ContractError("Parquet output length changed")
        return writer.hasher.hexdigest()
