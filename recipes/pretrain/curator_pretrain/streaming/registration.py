# SPDX-License-Identifier: Apache-2.0
"""Separate visibility of immutable evidence from registration in the reuse index."""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from curator_pretrain.core.contracts import ContractError


class RegistrationQueue:
    def __init__(self, log):
        self.log = log
        self.lock = threading.Lock()
        self.pending = {}
        self.errors = []
        self.local = threading.local()
        self.pool = ThreadPoolExecutor(log.settings["commit_workers"], thread_name_prefix="stream-index")

    def computing_done(self, operation):
        """Notify the controller on the transaction's own thread. No future or unpublished ID escapes."""
        ready = getattr(self.local, "handoff", None)
        if ready is not None:
            ready(operation)

    def register(self, operation, cache, request, ref, producer=None):
        opts = self.log.settings
        if (not operation.startswith("stream:") or operation == "stream:publish"
                or opts["registration"] == "inline" or opts["material_dispatch"] == "registered"):
            cache.register(request, ref, producer=producer)
            return
        if not request.cacheable:
            return
        from curator_pretrain.core.reuse import validate_cached_artifact
        from curator_pretrain.infra.sealed_files import seal_version

        stamp = seal_version(cache.store.root / ref.relative_path)
        manifest = validate_cached_artifact(cache.store, ref, request, producer)
        identity = (request.fingerprint, ref.manifest_sha256)
        with self.lock:
            if identity in self.pending:
                return
            future = self.pool.submit(self._register, operation, cache, request, ref, stamp, manifest)
            self.pending[identity] = future

        def finished(task):
            with self.lock:
                self.pending.pop(identity)
                if task.exception() is not None:
                    self.errors.append(task.exception())
        future.add_done_callback(finished)

    def _register(self, operation, cache, request, ref, stamp, manifest):
        from curator_pretrain.infra.sealed_files import seal_version

        started = time.monotonic()
        try:
            if stamp and stamp == seal_version(cache.store.root / ref.relative_path):
                cache._index(request, ref, manifest)
            else:
                cache.register(request, ref)
        except Exception as exc:
            self.log.event("stream_material", material=operation, state="registration_failed",
                           error=str(exc), ref=ref.to_dict())
            raise
        self.log.event("stream_material", material=operation, state="registered", ref=ref.to_dict(),
                       elapsed_s=time.monotonic()-started)

    def barrier(self):
        # A cache conflict may never be hidden by early consumption of a direct reference.
        with self.lock:
            pending = list(self.pending.values())
        for future in pending:
            future.result()
        with self.lock:
            if self.errors:
                raise ContractError("Unresolved reuse index registration") from self.errors[0]

    def close(self):
        self.pool.shutdown(wait=True)
        self.barrier()
