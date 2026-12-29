# SPDX-License-Identifier: Apache-2.0
"""Schedule the existing raw object byte checks concurrently within one verification call."""

import os
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from threading import Lock

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.sealed_files import _identity
from curator_pretrain.stages.s01_normalize.raw_objects import verify_reference_manifest


class RawAuditPool:
    def __init__(self, workers, report):
        self.workers = workers
        self.report = report
        self.pool = ThreadPoolExecutor(workers, thread_name_prefix="stream-raw-audit")
        # The file checks remain independent. On shared storage a single
        # inventory's bounded scan avoids interleaving unrelated scans of the
        # same large certified files.
        self.scan_gate = Lock() if os.environ.get("CURATOR_P0_RAW_AUDIT_ORDERED") == "1" else None

    def close(self):
        self.pool.shutdown(wait=True)

    def verify(self, folder, manifest, *, checksum):
        if self.scan_gate is None or manifest["metadata"].get("raw_storage") is None:
            return self._verify(folder, manifest, checksum=checksum)
        requested = time.monotonic()
        with self.scan_gate:
            self.report(
                "p0_raw_scan_admitted",
                wait_s=time.monotonic() - requested,
                files=len(manifest["metadata"].get("files", [])),
            )
            return self._verify(folder, manifest, checksum=checksum)

    def _verify(self, folder, manifest, *, checksum):
        metadata = manifest["metadata"]
        if metadata.get("raw_storage") is None or len(metadata.get("files", [])) < 2:
            return verify_reference_manifest(folder, manifest, checksum=checksum)

        started = time.monotonic()
        files = iter(metadata["files"])
        planned = []

        def plan(path):
            entry = next(files)
            planned.append(path)
            # This invocation validates routing only. The original verifier runs
            # again below with the actual checksum of every declared file.
            return entry["sha256"]

        verify_reference_manifest(folder, manifest, checksum=plan)
        if len(planned) != len(metadata["files"]):
            raise ContractError("Raw checksum scheduling does not cover the authenticated inventory")
        pending = deque()
        todo = iter(planned)

        def check(path):
            version = _identity(path.stat())
            actual = checksum(path)
            if _identity(path.stat()) != version:
                raise ContractError(f"Referenced raw file changed during verification: {path}")
            return actual, version

        def submit():
            path = next(todo, None)
            if path is not None:
                pending.append((path, self.pool.submit(check, path)))

        def consume(path):
            queued, future = pending.popleft()
            if queued != path:
                raise ContractError("Raw checksum scheduling changed the verified path")
            actual, version = future.result()
            if _identity(path.stat()) != version:
                raise ContractError(f"Referenced raw file changed after checksum: {path}")
            submit()
            return actual

        try:
            for _ in range(min(self.workers, len(planned))):
                submit()
            verify_reference_manifest(folder, manifest, checksum=consume)
            if pending:
                raise ContractError("Unconsumed raw checksum work")
        finally:
            for _, future in pending:
                # The original verification may fail before all prefetched work
                # completes. Drain it before leaving this operation.
                future.exception()
        self.report(
            "p0_raw_audit",
            files=len(planned),
            workers=self.workers,
            elapsed_s=time.monotonic() - started,
            bytes=sum(e["bytes"] for e in metadata["files"]),
        )


def install(log, stack, cpus):
    config = log.run.config
    if (
        os.environ.get("CURATOR_P0_RAW_AUDIT_PARALLEL") != "1"
        or config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or log.run.resuming
    ):
        return
    workers = min(4, max(1, cpus // 3), log.settings["open_files"] // 2)
    schedule = getattr(log, "schedule_plan", None)
    if schedule:
        workers = min(workers, schedule.check_workers)
    if workers < 2:
        return
    store = log.run.store
    pool = RawAuditPool(workers, log.event)
    stack.callback(pool.close)
    store.stream_raw_verifier = pool.verify
    stack.callback(delattr, store, "stream_raw_verifier")
    if os.environ.get("CURATOR_P0_RAW_AUDIT_LATE") == "1":
        late_workers = min(8, max(1, cpus - log.settings["gpu_workers"] - 2), log.settings["open_files"] // 4)
        if schedule:
            late_workers = min(late_workers, schedule.check_workers)
        if late_workers > workers:
            # The feed driver switches only after all of its CPU processes have
            # returned their final frames. In-flight early audits retain their pool.
            late = RawAuditPool(late_workers, log.event)
            stack.callback(late.close)
            store.stream_raw_late_verifier = late.verify
            stack.callback(delattr, store, "stream_raw_late_verifier")
            log.event("p0_raw_audit_late_capacity", early=workers, late=late_workers)
