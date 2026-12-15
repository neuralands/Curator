# SPDX-License-Identifier: Apache-2.0
"""Bounded, coordinator-local SHA-256 proofs for immutable payloads."""

from __future__ import annotations

import hashlib
import os
import stat
import threading
from collections import OrderedDict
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

    def checksum(self, path: Path, *, fresh: bool) -> tuple[str, bool, int]:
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
                    return digest, True, current.st_size
        with path.open("rb") as stream:
            opened = _identity(os.fstat(stream.fileno()))
            if opened != key:
                msg = f"Sealed file changed before hashing: {path}"
                raise ContractError(msg)
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
            if _identity(os.fstat(stream.fileno())) != key or _identity(path.stat()) != key:
                msg = f"Sealed file changed while hashing: {path}"
                raise ContractError(msg)
        if cacheable:
            with self._lock:
                self._digests[entry] = digest
                self._digests.move_to_end(entry)
                if len(self._digests) > self.max_entries:
                    self._digests.popitem(last=False)
        return digest, False, current.st_size
