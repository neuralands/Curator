# SPDX-License-Identifier: Apache-2.0
"""Bounded local receipt reuse with full version checks and unchanged fresh audits."""

import os
import stat
import threading
from collections import OrderedDict
from contextlib import AbstractContextManager
from copy import deepcopy
from pathlib import Path

from curator_pretrain.infra.sealed_files import _identity
from curator_pretrain.streaming.ledger import Ledger


def signature(folder):
    """Only flat regular local files with reliable ctime qualify."""
    info = folder.lstat()
    if not stat.S_ISDIR(info.st_mode) or not info.st_ino or not info.st_ctime_ns % 1_000_000_000:
        return None
    members = []
    total = 0
    with os.scandir(folder) as entries:
        for entry in entries:
            current = entry.stat(follow_symlinks=False)
            if (
                not stat.S_ISREG(current.st_mode)
                or not current.st_ino
                or not current.st_ctime_ns % 1_000_000_000
                or len(members) >= 32
            ):
                return None
            if entry.name == "_SUCCESS":
                if current.st_size > 8192:
                    return None
            else:
                total += current.st_size
            members.append((entry.name, _identity(current), current.st_mode))
    if not any(member[0] == "_SUCCESS" for member in members):
        return None
    return (_identity(info), tuple(sorted(members)), total)


class PrivateLedger(Ledger):
    def __init__(self, pipeline: object, identity: list) -> None:
        super().__init__(pipeline, identity)
        self._receipt_cache_enabled = (
            self.root.resolve().is_relative_to((pipeline.private_export.work / "tracking" / "runs").resolve())
            and pipeline.config.get("pipeline_mode") == "product"
            and pipeline.config["evaluation"]["mode"] == "diagnostic"
            and pipeline.config["automation"]["cache_mode"] == "off"
            and not pipeline.resuming
        )
        self._receipt_versions = OrderedDict()
        self._receipt_lock = threading.Lock()

    def access(self, kind: str, *, reserve: int = 0) -> AbstractContextManager:
        if kind == "raw_replay":
            self.run.private_export.report("profile_raw_replay")
        return super().access(kind, reserve=reserve)

    def verify(self, folder: Path, *, fresh: bool = False) -> dict:
        if fresh or not getattr(self, "_receipt_cache_enabled", False):
            return super().verify(folder, fresh=fresh)
        if folder.is_symlink() or not folder.resolve().is_relative_to(self.root.resolve()):
            return super().verify(folder, fresh=fresh)
        try:
            with self.access("inventory"):
                before = signature(folder)
        except OSError:
            return super().verify(folder, fresh=fresh)
        if before is None:
            return super().verify(folder, fresh=fresh)
        with self._receipt_lock:
            cached = self._receipt_versions.get(folder)
            if cached is not None and cached[0] == before:
                self._receipt_versions.move_to_end(folder)
            else:
                cached = None
                self._receipt_versions.pop(folder, None)
        if cached is not None:
            self.count(p0_fragment_receipt_hits=1, reused_sha_bytes=before[2])
            return deepcopy(cached[1])
        value = super().verify(folder, fresh=fresh)
        with self.access("inventory"):
            after = signature(folder)
        if before == after:
            with self._receipt_lock:
                self._receipt_versions[folder] = (before, deepcopy(value))
                self._receipt_versions.move_to_end(folder)
                while len(self._receipt_versions) > 4096:
                    self._receipt_versions.popitem(last=False)
        self.count(p0_fragment_receipt_misses=1)
        return value
