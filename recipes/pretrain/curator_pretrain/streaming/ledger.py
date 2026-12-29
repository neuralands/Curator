# SPDX-License-Identifier: Apache-2.0
"""Immutable narrow fragments, conditional commits and a bounded, expendable body cache."""
from __future__ import annotations

import json
import os
import shutil
import threading
import time
import uuid
from collections import Counter, OrderedDict
from contextlib import contextmanager


from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.infra.sealed_files import SealedFileChecks


def parts(folder):
    return sorted(folder.rglob("*"))


class Ledger:
    def __init__(self, pipeline, identity):
        self.run = pipeline
        self.settings = pipeline.config["streaming"]
        self.plan = digest(identity)
        self.root = pipeline.store.root / "runs" / pipeline.run_id / "streaming" / self.plan
        self.root.mkdir(parents=True, exist_ok=True)
        self.temp = self.root / "scratch" / uuid.uuid4().hex
        self.temp.mkdir(parents=True)
        self.owner = digest([self.plan, self.temp.name])
        (self.temp / "_OWNER").write_text(self.owner)
        self.io_slots = threading.BoundedSemaphore(self.settings["open_files"])
        self.io_reserved = 0
        self.io_active = self.io_waiters = 0
        self.io_lock = threading.Lock()
        self.io_peak = 0
        self.commit = threading.Lock()
        self.producers = {}
        self.probe_slots = threading.BoundedSemaphore(self.settings["ready_batches"])
        self.counters = Counter()
        self.online = {}
        self.trace = None
        self.deferred = set()
        self.checks = SealedFileChecks()
        self.lock = threading.Lock()
        self.sql_slots = threading.BoundedSemaphore(self.settings["reducer_workers"])

    def count(self, **metrics):
        with self.lock:
            self.counters.update(metrics)

    def event(self, name, **fields):
        self.run.store.event(self.run.run_id, name, **fields)

    @contextmanager
    def access(self, kind, *, reserve=0):
        """Hold credits only across file operations. Never wait for dependencies with an open credit."""
        queued = time.monotonic()
        with self.io_lock:
            self.io_waiters += 1
        with self.dependencies.blocking("file", kind, gate=self.io_slots):
            with self.io_lock:
                self.io_waiters -= 1
                backlog = self.io_waiters
            if reserve:
                free = shutil.disk_usage(self.temp).free
                with self.io_lock:
                    if free - reserve - self.io_reserved < self.settings["free_reserve_bytes"]:
                        raise OSError(28, f"Scratch reserve exhausted for {kind}", str(self.temp))
                    self.io_reserved += reserve
            with self.io_lock:
                self.io_active += 1
                self.io_peak = max(self.io_peak, self.io_active)
            start = time.monotonic()
            try:
                yield
            finally:
                stop = time.monotonic()
                with self.io_lock:
                    self.io_active -= 1
                    self.io_reserved -= reserve
                self.event("file_lease", operation=kind, backlog=backlog, wait_s=start-queued,
                           reserved_bytes=reserve, active_s=stop-start)
                self.count(**{kind + "_operations": 1, kind + "_wait_s": start - queued,
                              kind + "_service_s": stop - start})

    @contextmanager
    def sql(self, *, threads=1):
        import duckdb

        plan = getattr(self, "schedule_plan", None)
        limit = 1
        if plan is not None:
            feeding = plan.feed_workers and not getattr(self, "p0_feed_drained", False)
            limit = plan.feed_sql_threads if feeding else plan.sql_threads
        threads = max(1, min(threads, limit))
        requested = time.monotonic()
        with self.dependencies.blocking("sql", "reduce", gate=self.sql_slots):
            self.count(reducer_wait_s=time.monotonic() - requested, **{f"sql_connections_threads_{threads}": 1})
            tmp = self.temp / uuid.uuid4().hex
            with duckdb.connect(config={
                "threads": str(threads), "preserve_insertion_order": "false",
                "memory_limit": str(self.settings["reducer_memory_bytes"]) + "B",
                "temp_directory": str(tmp),
                "max_temp_directory_size": str(self.settings["reducer_spill_bytes"]) + "B",
            }) as db:
                per_writer = max(1, self.settings["open_files"] // self.settings["reducer_workers"])
                db.execute(f"SET partitioned_write_max_open_files={per_writer}")
                yield db

    def path(self, name, key):
        return self.root / name / digest([self.plan, name, key])

    def verify(self, folder, *, fresh=False):
        receipt = folder / "_SUCCESS"
        if folder.is_symlink() or receipt.is_symlink() or not folder.resolve().is_relative_to(self.root.resolve()):
            raise ContractError("Untrusted fragment path")
        value = json.loads(receipt.read_text())
        if value["plan"] != self.plan or folder.name != digest([self.plan, value["name"], value["key"]]):
            raise ContractError(f"Wrong fragment owner {folder}")
        if value["seal"] != digest({k: v for k, v in value.items() if k != "seal"}):
            raise ContractError(f"Damaged completion receipt {folder}")
        with self.access("inventory"):
            members = parts(folder)
            paths = [p for p in members if p.is_file() and p != receipt]
        if folder.is_symlink() or any(p.is_symlink() for p in members) or {
            str(p.relative_to(folder)) for p in paths
        } != value["files"].keys():
            raise ContractError(f"Fragment membership changed {folder}")
        for start in range(0,len(paths),8):
            hashed=reused_bytes=0
            with self.access("fragment_verify"):
                for path in paths[start:start+8]:
                    actual, reused, size = self.checks.checksum(path, fresh=fresh)
                    if reused:reused_bytes+=size
                    else:hashed+=size
                    if value["files"][str(path.relative_to(folder))] != actual:
                        raise ContractError(f"Fragment payload changed {path}")
            self.count(reused_sha_bytes=reused_bytes,hashed_bytes=hashed,fragment_verified_files=len(paths[start:start+8]))
        return value

    def build(self, name, key, produce):
        folder = self.path(name, key)
        from concurrent.futures import Future

        # Only identical work waits. A backlogged probe must never hold a shared stripe over MD5.
        with self.lock:
            owner = folder not in self.producers
            receipt = self.producers.setdefault(folder, Future())
            if owner:
                receipt.producer = threading.current_thread().name
        if not owner:
            with self.dependencies.blocking("receipt:" + folder.name, name, producers=[receipt.producer]):
                return receipt.result()
        try:
            result = self._build(folder, name, key, produce)
            receipt.set_result(result)
            return result
        except BaseException as exc:
            receipt.set_exception(exc)
            raise
        finally:
            with self.lock:
                self.producers.pop(folder, None)

    def _build(self, folder, name, key, produce):
        folder.parent.mkdir(exist_ok=True)
        if folder.exists():
            try:
                receipt = self.verify(folder)
            except (ContractError, ValueError, OSError, KeyError):
                with self.commit:
                    self.run.coordinator_guard()
                    folder.rename(self.root / ("invalid-" + uuid.uuid4().hex))
            else:
                self.event("stream_reused", material=name, seal=receipt["seal"])
                return folder
        attempt = self.temp / uuid.uuid4().hex
        attempt.mkdir()
        try:
            extra = produce(attempt) or {}
            files = {}
            for path in parts(attempt):
                if path.is_symlink():
                    raise ContractError("A material cannot contain a link")
                if path.is_file():
                    with self.access("fragment_seal"):
                        with path.open("rb") as data:
                            os.fsync(data.fileno())
                        from curator_pretrain.infra.sealed_files import _identity
                        with self.lock:
                            stamp = self.online.pop(path, None)
                        version = path.stat()
                        if (stamp and stamp[0] == _identity(version) and version.st_ino
                                and version.st_ctime_ns % 1_000_000_000):
                            value = stamp[1]
                            self.count(inline_digest_bytes=version.st_size)
                        else:
                            value, _, n = self.checks.checksum(path, fresh=True)
                            self.count(hashed_bytes=n)
                        files[str(path.relative_to(attempt))] = value
            receipt = dict(name=name, key=key, attempt=attempt.name, plan=self.plan, files=files, metadata=extra)
            receipt["seal"] = digest(receipt)
            with (attempt / "_SUCCESS").open("x") as f:
                json.dump(receipt, f, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            with self.dependencies.blocking("fragment_commit", name, gate=self.commit):
                self.run.coordinator_guard()
                if folder.exists():
                    other = self.verify(folder)
                    if other["files"] != files or other["metadata"] != extra:
                        raise ContractError(f"Conflicting attempts at {folder}")
                else:
                    attempt.rename(folder)
                    fd = os.open(folder.parent, os.O_RDONLY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            if self.settings["audit_mode"] == "inline":
                self.verify(folder, fresh=True)
            elif self.settings["audit_mode"] == "deferred":
                with self.lock:
                    self.deferred.add(folder)
            self.count(sealed_members=len(files), committed_fragments=1)
            self.event("fragment_sealed", material=name, key=folder.name, seal=receipt["seal"], attempt=attempt.name)
            self.event(name + "_committed", key=folder.name, seal=receipt["seal"])
            return folder
        except BaseException as exc:
            self.event("stream_failed", material=name, attempt=attempt.name, key=folder.name,
                       error=type(exc).__name__, detail=str(exc))
            raise

    def table(self, folder, name, table, *, row_groups=None):
        with self.access("fragment_write", reserve=table.nbytes):
            path = folder / (name + ".parquet")
            from curator_pretrain.infra.sealed_files import _identity, write_parquet_digest
            sha = write_parquet_digest(path, table, row_groups=row_groups)
            if self.temp in path.parents:
                with self.lock:
                    self.online[path] = (_identity(path.stat()), sha)
            self.count(parquet_write_bytes=path.stat().st_size, files_written=1)

    def flush_audit(self):
        for folder in sorted(self.deferred):
            self.verify(folder, fresh=True)
        self.deferred.clear()

    def finish(self):
        self.run.assert_publishable()
        self.event("stream_io_summary", io_peak=self.io_peak, counters=dict(self.counters),
                   observations=str(self.root / "observations" / self.temp.name))
        if (self.temp.is_symlink() or self.temp.resolve().parent != (self.root / "scratch").resolve()
                or (self.temp / "_OWNER").read_text() != self.owner):
            raise ContractError("Scratch cleanup lost owner identity")
        shutil.rmtree(self.temp)


class BodyCache:
    """Only pressure evicts bodies. Lost entries are reconstructible via the frozen raw range."""
    def __init__(self, ledger):
        self.log = ledger
        self.lock = threading.RLock()
        self.ram, self.disk = OrderedDict(), OrderedDict()
        self.memory = self.spilled = 0
        self.pending = {}
        self.spill_lane = threading.Lock()
        self.flushing = {}
        self.columns = OrderedDict()
        self.column_bytes = 0
        self.column_refs = Counter()
        self.column_limit = ledger.settings["memory_bytes"] // 4

    def remember(self, key, table):
        charge = table.get_total_buffer_size()
        if charge > self.column_limit:
            return table
        with self.lock:
            if key not in self.columns:
                while self.column_bytes + (0 if self.column_refs[id(table)] else charge) > self.column_limit:
                    _, victim = self.columns.popitem(last=False)
                    token = id(victim)
                    self.column_refs[token] -= 1
                    if not self.column_refs[token]:
                        del self.column_refs[token]
                        self.column_bytes -= victim.get_total_buffer_size()
                    self.log.count(projection_evictions=1)
                if not self.column_refs[id(table)]:
                    self.column_bytes += charge
                self.column_refs[id(table)] += 1
                self.columns[key] = table
            self.columns.move_to_end(key)
            return self.columns[key]

    def projection(self, key, replay):
        with self.lock:
            if key in self.columns:
                self.columns.move_to_end(key)
                self.log.count(projection_hits=1, projection_bytes_reused=self.columns[key].nbytes)
                return self.columns[key]
        return self.remember(key, replay())

    def put(self, key, payload):
        # Eviction is optional. Never hold the shared map lock over I/O or wait on a
        # file credit while another consumer needs to resolve an already resident body.
        opt = self.log.settings
        victims = []
        with self.lock:
            if key in self.ram or key in self.disk or key in self.flushing:
                return
            self.ram[key] = payload
            self.memory += len(payload)
            while self.memory > opt["memory_bytes"] - self.column_limit:
                old, data = self.ram.popitem(last=False)
                self.memory -= len(data)
                if len(data) <= opt["spill_bytes"]:
                    victims.append((old, data))
                    self.flushing[old] = data
        for index, (old, data) in enumerate(victims):
            try:
                if not self.spill_lane.acquire(blocking=False):
                    self.log.count(spill_bypassed_bytes=len(data))
                    continue
                try:
                    self._spill(old, data, opt["spill_bytes"])
                finally:
                    self.spill_lane.release()
            except BaseException:
                with self.lock:
                    for remaining, _ in victims[index+1:]:
                        self.flushing.pop(remaining, None)
                raise
            finally:
                with self.lock:
                    self.flushing.pop(old, None)

    def _spill(self, key, data, limit):
        import errno

        evicted = []
        with self.lock:
            while self.disk and self.spilled + len(data) > limit:
                _, (path, size) = self.disk.popitem(last=False)
                self.spilled -= size
                evicted.append(path)
        for path in evicted:
            path.unlink(missing_ok=True)
        # Unique names prevent a late read of an evicted version from deleting a new copy.
        path = self.log.temp / (key + "-" + uuid.uuid4().hex + ".spill")
        try:
            with self.log.access("spill_write", reserve=len(data)):
                path.write_bytes(data)
        except OSError as exc:
            if exc.errno not in (errno.ENOSPC, errno.EDQUOT):
                raise
            path.unlink(missing_ok=True)
            self.log.count(skipped_spill_bytes=len(data))
            return
        with self.lock:
            self.disk[key] = (path, len(data))
            self.spilled += len(data)
        self.log.count(spill_bytes=len(data))

    def get(self, key, replay):
        import hashlib
        from concurrent.futures import Future

        with self.lock:
            if key in self.ram:
                self.ram.move_to_end(key)
                return_data = self.ram[key]
            else:
                return_data = self.flushing.get(key)
            if return_data is None:
                owner = key not in self.pending
                shared = self.pending.setdefault(key, Future())
                entry = self.disk.get(key)
                if entry:
                    self.disk.move_to_end(key)
        if return_data is not None:
            if hashlib.sha256(return_data).hexdigest() != key:
                raise ContractError("In-memory range no longer matches its sealed content")
            return json.loads(return_data)
        if not owner:
            with self.log.dependencies.blocking("body_recovery", key):
                return json.loads(shared.result())
        try:
            data = None
            if entry:
                path, size = entry
                try:
                    with self.log.access("spill_read"):
                        data = path.read_bytes()
                    self.log.count(spill_read_bytes=len(data))
                except FileNotFoundError:
                    self.log.count(lost_spill_blocks=1)
                if data is not None and hashlib.sha256(data).hexdigest() != key:
                    data = None
                    self.log.count(corrupt_cache_blocks=1)
                if data is None:
                    with self.lock:
                        if self.disk.get(key) == entry:
                            self.disk.pop(key)
                            self.spilled -= size
                    path.unlink(missing_ok=True)
            if data is None:
                data = replay()
                if hashlib.sha256(data).hexdigest() != key:
                    raise ContractError("Replayed raw range produced a different body or label")
                self.log.count(replay_bytes=len(data), replay_ranges=1)
                self.put(key, data)
            result = json.loads(data)
            shared.set_result(data)
            return result
        except BaseException as exc:
            shared.set_exception(exc)
            raise
        finally:
            with self.lock:
                self.pending.pop(key, None)
