# SPDX-License-Identifier: Apache-2.0
"""Work-conserving front-end to the existing NeMo Ray session. No independent Ray lifecycle."""
from __future__ import annotations

import json
import os
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, wait
from functools import lru_cache
from pathlib import Path
from threading import Condition, Thread

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s02_curation.native_policy import NativeMinHashParams


@lru_cache(maxsize=2)
def _bloom(path, checksum):
    from curator_pretrain.stages.s02_curation.gpu_decontamination.bloom import DeviceBloom

    if file_sha256(Path(path)) != checksum:
        raise ContractError("Stale Bloom")
    return DeviceBloom.from_bytes(pq.ParquetFile(path).read(columns=["payload"])["payload"][0].as_py())


@lru_cache(maxsize=4)
def _hasher(parameters, scratch):
    from nemo_curator.stages.deduplication.fuzzy.minhash import MinHashStage

    p = NativeMinHashParams(**json.loads(parameters))
    import uuid

    folder = Path(scratch) / uuid.uuid4().hex
    folder.mkdir(parents=True)
    stage = MinHashStage(output_path=str(folder), char_ngrams=p.char_ngrams, num_hashes=p.num_perms, seed=p.seed,
                         use_64bit_hash=p.use_64_bit_hash, normalize_text=p.normalize_text, pool=False)
    stage.setup()
    return stage


@lru_cache(maxsize=4)
def _drops(paths):
    import cudf

    for path, checksum in paths:
        if file_sha256(Path(path)) != checksum:
            raise ContractError("DF exclusion table changed")
    return cudf.read_parquet([p for p, _ in paths], columns=["hash"])["hash"].drop_duplicates()


@lru_cache(maxsize=1)
def _initialize(pool, folder):
    from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import initialize
    from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings

    initialize(GPUSettings(**json.loads(pool)), Path(folder))


class _TextUploads:
    """One Ray actor owns the buffers and the copy stream for its pinned CUDA device."""

    def __init__(self, slots):
        import cupy as cp

        self.stream = cp.cuda.Stream(non_blocking=True)
        self.slots = deque([(None, None)] * slots)

    def __call__(self, raw, offsets, *, info):
        import cupy as cp
        import numpy as np

        acquired = time.monotonic()
        host, done = self.slots.popleft()
        if done is not None and not done.done:
            done.synchronize()  # Reuse only this copy slot, never synchronize the entire device.
        start = time.monotonic()
        info["copy_slot_wait_s"] += start - acquired
        try:
            size = raw.nbytes + offsets.nbytes
            if host is None or host.size < size:
                host = np.frombuffer(cp.cuda.alloc_pinned_memory(size), dtype=np.uint8, count=size)
            host[:offsets.nbytes] = offsets.view(np.uint8)
            host[offsets.nbytes:size] = raw
            consumer = cp.cuda.get_current_stream()
            data = cp.empty(raw.shape, dtype=cp.uint8)
            positions = cp.empty(offsets.shape, dtype=cp.int64)
            allocated = consumer.record()
            self.stream.wait_event(allocated)
            positions.set(host[:offsets.nbytes].view(np.int64), stream=self.stream)
            if raw.size:
                data.set(host[offsets.nbytes:size], stream=self.stream)
            done = self.stream.record()
            consumer.wait_event(done)
        except BaseException:
            self.stream.synchronize()
            self.slots.append((None, None))
            raise
        self.slots.append((host, done))
        info["upload_bytes"] += size
        info["upload_enqueue_s"] += time.monotonic() - start
        return data, positions


@lru_cache(maxsize=1)
def _uploads(slots):
    return _TextUploads(slots)


@lru_cache(maxsize=1)
def _require_owner(path, owner):
    if Path(path).read_text() != owner:
        raise ContractError("The worker cannot resolve the driver's sealed scratch namespace")


class _Returns:
    """Keep device references until a copy event fires. Bound outstanding D2H by slots and bytes."""

    def __init__(self, slots, budget, info):
        import cupy as cp

        self.info, self.depth, self.limit = info, slots, budget
        self.stream = cp.cuda.Stream(non_blocking=True) if slots else None
        self.pending, self.bytes = deque(), 0

    def release(self):
        end, refs, size = self.pending.popleft()
        started = time.monotonic()
        end.synchronize()
        self.info["result_wait_s"] += time.monotonic()-started
        self.bytes -= size

    def drain(self):
        while self.pending:
            self.release()

    def transfer(self, arrays, construct):
        import cupy as cp
        import numpy as np

        size = sum(v.nbytes for v in arrays)
        while self.pending and (len(self.pending) >= self.depth or self.bytes + size > self.limit):
            self.release()
        if size > self.limit:
            raise MemoryError("A device return exceeds its private host window")
        started = time.monotonic()
        host = [np.frombuffer(cp.cuda.alloc_pinned_memory(v.nbytes), dtype=v.dtype, count=v.size)
                for v in arrays]
        self.stream.wait_event(cp.cuda.get_current_stream().record())
        try:
            for src, dst in zip(arrays, host, strict=True):
                src.get(out=dst, stream=self.stream, blocking=False)
            end = self.stream.record()
        except BaseException:
            self.stream.synchronize()
            raise
        self.pending.append((end, (arrays, host), size))
        self.bytes += size
        self.info["result_copy_wall_s"] += time.monotonic()-started
        self.info["result_copy_bytes"] += size
        self.info["result_peak_pending_bytes"] = max(self.bytes, self.info["result_peak_pending_bytes"])
        # Do not even construct Arrow metadata (including Boolean bit packing) before the event.
        return lambda: construct(host)


def _compute(op, table, spec, info, returns):
    import cudf
    import cupy as cp
    from nemo_curator.tasks import DocumentBatch

    from curator_pretrain.stages.s01_normalize.exact_keys import KEY, NativeExactKeys
    from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings
    from curator_pretrain.stages.s02_curation.gpu_decontamination.df import _document_hashes
    from curator_pretrain.stages.s02_curation.gpu_decontamination.features import DeviceFeatures
    from curator_pretrain.stages.s02_curation.gpu_decontamination.mark import mark_batch

    def from_device(fn):
        started = time.monotonic()
        result = fn()
        info["result_copy_wall_s"] += time.monotonic() - started
        info["result_copy_bytes"] += result.nbytes
        return result

    if op.startswith("trial_"):
        from .candidates import execute
        return execute(op[6:],table,spec)
    if op == "md5":
        data = NativeExactKeys(scratch=spec["scratch"]).process(DocumentBatch(data=table, dataset_name="logical")).data
        return data.select(["trace_record_id", "trace_content_hash", KEY])
    if op == "minhash":
        stage = _hasher(json.dumps(spec["minhash"], sort_keys=True), spec["scratch"])
        frame = stage.hash_frame(cudf.DataFrame.from_arrow(table))
        if returns.depth:
            from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_DEFAULT_MINHASH_FIELD as field
            from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR as ident

            hashes = frame[field]
            width = stage.num_hashes
            if hashes.null_count or hashes.list.leaves.null_count or not (hashes.list.len() == width).all():
                raise ContractError("Invalid MinHash layout before asynchronous transfer")
            vectors = [cp.ascontiguousarray(frame[ident].values), cp.ascontiguousarray(hashes.list.leaves.values)]
            def assemble(host):
                import numpy as np

                offsets = np.arange(len(table) + 1, dtype=np.int64) * width
                return pa.table({ident: host[0], field: pa.LargeListArray.from_arrays(offsets, pa.array(host[1]))})
            return returns.transfer(vectors, assemble)
        return from_device(frame.to_arrow)
    policy = spec["policy"]
    settings = GPUSettings(**policy["gpu"])
    _initialize(json.dumps(policy["gpu"], sort_keys=True), spec["scratch"])
    if spec.get("wide_feature_chunks") and settings.rmm_pool_bytes is None:
        from dataclasses import replace

        # Execution granularity only. Keep the original per-record feature,
        # evidence and complete-batch limits, and scale to each device's capacity.
        free, _ = cp.cuda.runtime.memGetInfo()
        rows = max(settings.feature_chunk_rows, min(settings.max_batch_features, 2 << 20, free // 4096))
        settings = replace(settings, feature_chunk_rows=rows)
        info["feature_chunk_rows"] = rows
    upload = None
    if spec["copy_buffers"]:
        from functools import partial

        upload = partial(_uploads(spec["copy_buffers"]), info=info)
    if op == "c1":
        features = DeviceFeatures(table["text"], settings, upload=upload, span_window=spec["span_window_bytes"])
        info["expanded_features"] += features.total
        # C1 is allowed to run before the index, the DF prefixes and either Exact.
        # Use all raw features to reject impossible hits only. Mark sees whole documents.
        possible = cp.zeros(len(table), dtype=cp.bool_)
        bloom = _bloom(*spec["bloom"]) if spec.get("bloom") else None
        for frame in features.blocks(index_mode=False):
            if len(frame):
                record = frame["record"].values
                if bloom is not None:
                    record = record[bloom.contains(frame["hash"].values)]
                possible[record] = True
        # Preserve ownership of the destination until Ray has serialized the Arrow array.
        # Only wait at the CPU publication boundary, never synchronize other GPU streams.
        if upload is None:
            flags = from_device(possible.get)
        else:
            return returns.transfer([possible], lambda host: pa.table(
                {"trace_record_id": table["trace_record_id"], "possible": host[0]}))
        return pa.table({"trace_record_id": table["trace_record_id"], "possible": flags})
    bloom = _bloom(*spec["bloom"])
    if op == "df":
        features = DeviceFeatures(table["text"], settings, upload=upload, span_window=spec["span_window_bytes"])
        info["expanded_features"] += features.total
        pairs = _document_hashes(features, bloom, settings.df_reduction)
        if pairs is None or not len(pairs):
            return pa.table({"hash": pa.array([], pa.uint64()), "ordinal": pa.array([], pa.int64())})
        pairs["ordinal"] = cp.asarray(table["ordinal"].to_numpy())[pairs["record"].values]
        if upload is None:
            return from_device(pairs[["hash", "ordinal"]].to_arrow)
        vectors = [cp.ascontiguousarray(pairs[k].values) for k in ("hash", "ordinal")]
        return returns.transfer(vectors, lambda host: pa.table({
            "hash": pa.array(host[0], pa.uint64()), "ordinal": pa.array(host[1], pa.int64())}))
    if op != "mark":
        raise ContractError(f"Unknown device operation {op}")
    from curator_pretrain.stages.s02_curation.independent_selection import MARK

    decisions = mark_batch(table, policy, settings, bloom,
                           lambda source: _drops(tuple(map(tuple, spec["drops"][source]))),
                           upload=upload, observation=info, span_window=spec["span_window_bytes"])
    return pa.table({"trace_record_id": table["trace_record_id"], "result": pa.array(decisions, MARK)})


def _scratch(root):
    import os
    import ray

    runtime = ray.get_runtime_context()
    folder = Path(root) / str(runtime.get_node_id()) / (str(runtime.get_actor_id()) + "-" + str(os.getpid()))
    folder.mkdir(parents=True, exist_ok=True)
    return str(folder)


def _warmup(root, owner, settings, signatures, wide_pool=False):
    """Prepare the actor's actual CUDA module and cached stages. Never emit a data receipt."""
    start = time.perf_counter()
    _require_owner(str(Path(root) / "_OWNER"), owner)
    import cudf
    import cupy as cp
    import rmm

    imports = time.perf_counter()
    folder = _scratch(Path(root) / "cuda")
    if len(settings) == 1:
        _initialize(settings[0], folder)
    # Each resident worker owns one Ray GPU. Bound the pool independently by
    # that device's free memory; explicit domain allocator policies take precedence.
    if wide_pool and settings and all(json.loads(p)["rmm_pool_bytes"] is None for p in settings):
        free, total = cp.cuda.runtime.memGetInfo()
        cap = min(12 << 30, free // 4, total // 6)
        cap = cap // (256 << 20) * (256 << 20)
        if cap >= 2 << 30:
            rmm.mr.set_current_device_resource(rmm.mr.PoolMemoryResource(
                rmm.mr.CudaMemoryResource(), initial_pool_size=512 << 20, maximum_pool_size=cap))
            from rmm.allocators.cupy import rmm_cupy_allocator

            cp.cuda.set_allocator(rmm_cupy_allocator)
    # Heterogeneous pool policies are initialized by their own request, as in _compute.
    resource = type(rmm.mr.get_current_device_resource()).__name__
    cp.cuda.runtime.getDevice()
    cuda = time.perf_counter()
    from curator_pretrain.stages.s02_curation.gpu_decontamination.kernels import device_unicode, module

    if settings:
        module().get_function("features")
        device_unicode()
    cp.cuda.get_current_stream().synchronize()
    kernel = time.perf_counter()
    # Do not evict prepared stages when domains exceed the per-actor cache.
    limit = _hasher.cache_info().maxsize
    for signature in signatures[:limit]:
        _hasher(signature, _scratch(Path(root) / "hashers"))
    cp.cuda.get_current_stream().synchronize()
    done = time.perf_counter()
    return dict(cudf_version=cudf.__version__, rmm_resource=resource, imports_s=imports-start,
                cuda_s=cuda-imports, kernels_s=kernel-cuda, minhash_s=done-kernel,
                minhash_profiles=min(limit, len(signatures)), elapsed_s=done-start)


def _worker(op, table, spec, high, low):
    """Measure physical operator calls inside a single logical Ray dispatch."""
    info = dict(batch_operator=op, expanded_features=0, result_copy_wall_s=0., result_copy_bytes=0, result_wait_s=0., result_peak_pending_bytes=0,
                physical_calls=0, split_count=0, retry_count=0, physical_bytes=0,
                max_call_bytes=0, max_call_rows=0, upload_bytes=0, upload_enqueue_s=0.,
                copy_slot_wait_s=0., operator_s=0., requested_rows=len(table),
                requested_bytes=table.nbytes, effective_byte_limit=spec["byte_limit"])
    import os
    import ray

    _require_owner(*spec["owner"])
    # Isolate kernel caches and native working paths per physical owner, including actor restarts.
    runtime = ray.get_runtime_context()
    spec = {**spec, "scratch": _scratch(spec["scratch"])}
    cpu = time.process_time()
    info.update(pid=os.getpid(), actor=str(runtime.get_actor_id()), worker_started_ns=time.time_ns())
    returns = _Returns(spec["copy_buffers"], spec["return_limit"], info)
    pieces = []
    try:
        _bounded(op, table, spec, high, low, info, returns, pieces)
    finally:
        returns.drain()
    result = pa.concat_tables([p() if callable(p) else p for p in pieces])
    info.update(worker_cpu_s=time.process_time()-cpu, worker_finished_ns=time.time_ns())
    info["output_bytes"] = result.nbytes
    return result, info


def _bounded(op, table, spec, high, low, info, returns, pieces):
    import cupy as cp

    from curator_pretrain.stages.s02_curation.gpu_decontamination.features import FeatureBudgetError

    free, total = cp.cuda.runtime.memGetInfo()
    if free < total * (1 - high):
        _drops.cache_clear()
        _bloom.cache_clear()
        cp.get_default_memory_pool().free_all_blocks()
    free, total = cp.cuda.runtime.memGetInfo()
    split = free < total * (1 - low) and len(table) > 1 and table.nbytes > free // 16
    if op in {"df", "mark", "c1"}:
        split |= len(table) > 1 and table["text"].nbytes > spec["policy"]["gpu"]["batch_bytes"]
    split |= len(table) > 1 and (len(table) > spec["row_limit"] or table.nbytes > spec["byte_limit"])
    if not split:
        try:
            info["physical_calls"] += 1
            info["physical_bytes"] += table.nbytes
            info["max_call_bytes"] = max(info["max_call_bytes"], table.nbytes)
            info["max_call_rows"] = max(info["max_call_rows"], len(table))
            begin = time.monotonic()
            try:
                pieces.append(_compute(op, table, spec, info, returns))
                return
            finally:
                info["operator_s"] += time.monotonic() - begin
        except (cp.cuda.memory.OutOfMemoryError, MemoryError, FeatureBudgetError):
            returns.drain()
            info["retry_count"] += 1
            if len(table) < 2:
                raise
            cp.get_default_memory_pool().free_all_blocks()
    # Split on bytes for long-tail batches, preserving the submitted offsets and source-relative IDs.
    left, right = 1, len(table) - 1
    while left < right:
        mid = (left + right) // 2
        if table.slice(0, mid).nbytes * 2 < table.nbytes:
            left = mid + 1
        else:
            right = mid
    middle = left
    info["split_count"] += 1
    for part in (table.slice(0, middle), table.slice(middle)):
        _bounded(op, part, spec, high, low, info, returns, pieces)


def _bound_partition_return(op: str, table: pa.Table, spec: dict) -> None:
    limit = spec.get("partition_return_bytes")
    if limit is None:
        return
    if (not op.startswith("trial_") or len(table) != 1
            or not isinstance(limit, int) or not 0 < limit <= spec["return_limit"]):
        msg = "Invalid relational GPU partition return budget"
        raise ContractError(msg)
    spec["return_limit"] = limit


class DeviceQueue:
    """Group compatible ready requests only. Material dependencies stay outside the GPU queue."""
    def __init__(self, ledger, scoped):
        import ray

        self.log, self.session, self.opt = ledger, ledger.run.native_session, ledger.settings
        capacity = ray.cluster_resources()
        if self.opt["gpu_workers"] > int(capacity.get("CPU", 0)):
            raise ContractError("Insufficient logical CPUs to admit the requested GPU workers")
        available = self.session._devices
        if self.opt["gpu_workers"] > available:
            raise ContractError("Requested GPU slots are unavailable")
        from curator_pretrain.infra.resident_dedup import enabled as resident_enabled

        if resident_enabled(ledger):
            self.session.configure_stream_slots(self.opt["gpu_workers"])
        pool_bytes = int(ray.cluster_resources().get("object_store_memory", self.opt["ready_bytes"] * 2))
        # A pending call may own both a submitted input and a returned Ray object.
        available_bytes = int(pool_bytes * self.opt["object_store_fraction"])
        self.limit = min(self.opt["ready_bytes"], available_bytes // 2)
        if self.limit < 1:
            raise ContractError("Insufficient Ray object-store capacity for request and response")
        self.condition, self.items, self.bytes = Condition(), [], 0
        self.blooms = {}
        self.scale = 1.0
        self.pressure = {}
        self.rates = {}
        self.done = False
        self.c1_bypass = 0
        self.initial_c1 = True
        self.last_route = None
        self.last_operator = None
        self.durations = {}
        self.result_bytes = 0
        self.result_limit = min(self.limit, self.opt["writer_bytes"])
        policies = [scope.domain_execution["policy"] for scope in scoped.values()]
        settings = sorted({json.dumps(p["decontamination"]["gpu"], sort_keys=True) for p in policies}) if ledger.run.config.get("pipeline_mode")!="test" else []
        signatures = sorted({json.dumps(p["dedup"]["minhash"], sort_keys=True) for p in policies})
        config = ledger.run.config
        self.wide_features = (os.environ.get("CURATOR_P0_WIDE_FEATURES") == "1"
                              and config.get("pipeline_mode") == "product"
                              and config["evaluation"]["mode"] == "diagnostic"
                              and config["automation"]["cache_mode"] == "off" and not ledger.run.resuming
                              and bool(settings) and all(json.loads(p)["rmm_pool_bytes"] is None for p in settings))
        self.prepare = _warmup, (str(ledger.temp), ledger.owner, settings, signatures, self.wide_features)
        self.log.event("p0_wide_features_enabled", enabled=self.wide_features)
        self.thread = Thread(target=self._dispatch, name="stream-gpu")
        self.thread.start()

    def close(self):
        with self.condition:
            self.done = True
            self.condition.notify_all()
        self.thread.join()

    def map_batches(self, op, batches, *, independent_negatives=False):
        """Allow CPU preparation, GPU execution and completion-order handoff within byte credits.

        Batches yield (Arrow request, material bindings, caller context). Each stream drains its own
        work on failure so an outstanding request cannot outlive its file scope.
        """
        pending, size = deque(), 0
        def pop():
            nonlocal size
            with self.log.dependencies.blocking("gpu_completion", op, producers=["stream-gpu"]):
                completed, _ = wait([entry[2] for entry in pending], return_when=FIRST_COMPLETED)
            idx = next(i for i, entry in enumerate(pending) if entry[2] in completed)
            table, metadata, response = pending[idx]
            del pending[idx]
            size -= table.nbytes
            return table, metadata, response.result()

        try:
            for table, spec, metadata in batches:
                if table is None:
                    # A complete, proven negative batch has no GPU request.
                    if not independent_negatives:
                        while pending:
                            yield pop()
                    yield None, metadata, None
                    continue
                while pending and (len(pending) >= self.opt["ready_batches"] or size + table.nbytes > self.limit):
                    yield pop()
                pending.append((table, metadata, self.submit(op, table, spec)))
                size += table.nbytes
                while pending and any(f.done() for _,_,f in pending):
                    yield pop()
            while pending:
                yield pop()
        finally:
            for _, _, task in pending:
                task.exception()

    def submit(self, op, table, spec):
        if not len(table):
            raise ContractError("Empty GPU work must use an explicit zero-contribution receipt")
        future = Future()
        max_rows = self.opt["max_rows"]
        if op == "minhash":
            params = NativeMinHashParams(**spec["minhash"])
            row_bytes = params.num_perms * (8 if params.use_64_bit_hash else 4) + 16
            # A short text can expand into a wide vector. Bound the result before Ray sees the input.
            budget = self.result_limit // self.opt["gpu_workers"] if self.opt["copy_buffers"] else self.result_limit
            max_rows = min(max_rows, (budget - 8) // row_bytes)
            if max_rows < 1:
                raise ContractError("A single MinHash signature exceeds the configured result window")
        if (table.nbytes > self.limit or table.get_total_buffer_size() > self.limit
                or (op == "minhash" and len(table) > max_rows)):
            # A view into a large parent may retain its entire allocation in the object store.
            # Gather exact rows into owned buffers before admission and preserve the DF ordinals.
            outputs, start = [], 0
            while start < len(table):
                width = min(len(table) - start, max_rows)
                while width > 1 and table.slice(start, width).nbytes > self.limit:
                    width //= 2
                while True:
                    owned = table.take(pa.array(range(start, start + width), type=pa.int64()))
                    if max(owned.nbytes, owned.get_total_buffer_size()) <= self.limit:
                        break
                    if width == 1:
                        raise ContractError(f"One {op} occurrence exceeds object-store window at offset {start}")
                    width //= 2
                outputs.append(self.submit(op, owned, spec).result())
                start += width
            self.log.count(gpu_repacked_requests=1, gpu_owned_parts=len(outputs))
            future.set_result(pa.concat_tables(outputs))
            return future
        spec = dict(spec)
        future.origin = spec.pop("_origin", None)
        if op == "md5":
            spec = {**spec, "scratch": str(self.log.temp)}
        if op == "minhash":
            spec = {**spec, "scratch": str(self.log.temp / "hashers")}
        if op == "c1":
            domain = spec["domain"]
            # A pre-index probe must be invariant to the arrival order of other
            # branches. Only the old replay graph may borrow a live domain Bloom.
            spec["bloom"] = None if self.log.run.config.get("pipeline_mode") else self.blooms.get(domain)
            spec.pop("domain")
        spec = {**spec, "owner": (str(self.log.temp / "_OWNER"), self.log.owner),
                "return_limit": max(1, self.result_limit // self.opt["gpu_workers"]), "row_limit": self.opt["max_rows"], "copy_buffers": self.opt["copy_buffers"],
                "span_window_bytes": self.opt["span_window_bytes"],
                "wide_feature_chunks": self.wide_features,
                "byte_limit": self.opt["minhash_bytes" if op == "minhash" else "md5_bytes"]}
        _bound_partition_return(op, table, spec)
        signature = digest([op, {k: v for k, v in spec.items() if k != "drops"}, str(table.schema)])
        charged = max(table.nbytes, table.get_total_buffer_size())
        # Reserve space before handing an input to the driver. Variable fan-out DF/Mark
        # receives an exclusive result window when its upper bound is uncertain.
        if op == "minhash":
            # Account for native hash width, IDs and list offsets, including the terminal offset.
            expected = len(table) * row_bytes + 8
        elif op == "md5":
            expected = len(table) * 48 + charged
        elif op == "c1":
            expected = len(table) * 16 + table["trace_record_id"].nbytes
        else:
            expected = max(charged * 2, self.result_limit // max(1, self.opt["ready_batches"]))
        future.result_charge = spec.get("partition_return_bytes", min(expected, self.result_limit))
        future.skips = 0
        start = time.monotonic()
        with self.condition:
            with self.log.dependencies.blocking("gpu_input_return_credit", op, producers=["stream-gpu"]):
                self.condition.wait_for(lambda: self.done or (self.bytes + charged <= self.limit and
                    self.result_bytes + future.result_charge <= self.result_limit))
            self.log.count(gpu_admission_wait_s=time.monotonic() - start)
            if self.done:
                raise ContractError("GPU queue closed")
            self.bytes += charged
            self.result_bytes += future.result_charge
            reserved = self.result_bytes
            self.items.append((time.monotonic(), op, signature, table, spec, future))
            self.condition.notify_all()
        self.log.event("gpu_backpressure", operator=op, wait_s=time.monotonic()-start,
                       input_reserved=charged, return_reserved=future.result_charge, output_inflight=reserved)
        return future

    def _take(self, block=True):
        with self.condition:
            if block:
                self.condition.wait_for(lambda: self.items or self.done)
            if not self.items:
                return []
            age = time.monotonic() - self.items[0][0]
            if block and len(self.items) < self.opt["max_requests"] and age < self.opt["coalesce_ms"] / 1000:
                self.condition.wait(self.opt["coalesce_ms"] / 1000 - age)
            now = time.monotonic()
            def priority(entry):
                queued, op, _, _, _, future = entry
                aging = (now - queued) * 1000 >= self.opt["aging_ms"]
                if aging:
                    return (0, queued)
                if self.initial_c1 and op in {"c1", "md5"}:
                    return (1, queued)
                # Rotate owners, then prefer a request which frees consumers or output credits.
                same_owner = future.origin and (future.origin[0], future.origin[-1]) == self.last_route
                unlock = {"md5": 2, "df": 2, "mark": 2, "c1": 1, "minhash": 1}.get(op,2)
                latency = self.durations.get(op, 0.)
                score = (unlock + future.skips + min(1., latency) + future.result_charge / self.result_limit
                         + (0.25 if op == self.last_operator else 0.))
                return (2, bool(same_owner), -score, queued)
            first = min(self.items, key=priority)
            c1 = next((item for item in self.items if item[1] == "c1"), None)
            if c1 and self.initial_c1 and self.c1_bypass >= self.opt["first_decon_max_bypass_batches"]:
                first = c1
            self.c1_bypass = self.c1_bypass + 1 if c1 and first[1] != "c1" else 0
            limit = max(1, int(self.scale * self.opt["minhash_bytes" if first[1] == "minhash" else "md5_bytes"]))
            batch, remaining = [first], []
            rows, size = len(first[3]), first[3].nbytes
            result_reserved = first[-1].result_charge
            bindings = dict(first[4].get("drops", {}))
            for item in self.items:
                if item is first:
                    continue
                table = item[3]
                needed = item[4].get("drops", {})
                if (item[2] == first[2] and len(batch) < self.opt["max_requests"]
                        and size + table.nbytes <= limit and rows + len(table) <= self.opt["max_rows"]
                        and (first[1] != "minhash" or not first[4]["copy_buffers"]
                             or result_reserved + item[-1].result_charge <= first[4]["return_limit"])
                        and all(bindings.get(key, value) == value for key, value in needed.items())):
                    batch.append(item)
                    bindings.update(needed)
                    result_reserved += item[-1].result_charge
                    size += table.nbytes
                    rows += len(table)
                else:
                    remaining.append(item)
            self.items = remaining
            origin = first[-1].origin
            self.last_route = (origin[0], origin[-1]) if origin else None
            self.last_operator = first[1]
            if first[1] == "c1":
                self.initial_c1 = False
            for entry in remaining:
                entry[-1].skips += 1
                self.log.event("request_queued", operator=entry[1], owner=entry[-1].origin,
                               skips=entry[-1].skips, chosen=first[1], wait_s=now-entry[0],
                               reason="incompatible" if entry[2] != first[2] else "batch_capacity_or_binding")
            return batch

    def _request(self, block=False):
        batch = self._take(block)
        if not batch:
            return None
        start, op, _, _, spec, _ = batch[0]
        try:
            table = pa.concat_tables([v[3] for v in batch])
            spec = {**spec, "byte_limit": max(1, int(self.scale * spec["byte_limit"]))}
            if op == "df":
                # Local DF ordinals are source-relative. Use disjoint, contiguous offsets only in flight.
                table = table.set_column(table.schema.get_field_index("ordinal"), "ordinal",
                                         pa.array(range(len(table)), pa.int64()))
            if op == "minhash":
                from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR as ident
                table = table.set_column(table.schema.get_field_index(ident), ident, pa.array(range(len(table)), pa.int64()))
            if op == "mark":
                spec = {**spec, "drops": {s: refs for item in batch for s, refs in item[4]["drops"].items()}}
            self.log.count(**{op + "_calls": 1, op + "_requests": len(batch), op + "_rows": len(table)})
            self.log.event("gpu_dispatch", operator=op, requests=len(batch), rows=len(table),
                           bypasses=[v[-1].skips for v in batch], return_credits=sum(v[-1].result_charge for v in batch),
                           request_lengths=[len(item[3]) for item in batch],
                           decoded_bytes=table.nbytes, wait_s=time.monotonic() - start,
                           queue_bytes=self.bytes, remaining=len(self.items))
            return batch, (op, table, spec, self.opt["gpu_high"], self.opt["gpu_low"])
        except BaseException as exc:
            self._deliver((batch, (op,)), None, exc)
            return None

    def _adjust(self, info):
        total = info["device_bytes"]
        pressure = 1 - min(info["free_before"], info["free_after"]) / total
        key = (info["node"], info["uuid"] or info["devices"])
        state = self.pressure.setdefault(key, {"scale": 1., "low": 0, "peak": 0, "high": 0})
        current = total - info["free_after"]
        state["peak"] = max(state["peak"], current, total - info["free_before"])
        operator = info["batch_operator"]
        self.durations[operator] = self.durations.get(operator, info["operator_s"]) * .75 + info["operator_s"] * .25
        op_key = key, operator
        rate = info["requested_bytes"] / max(1e-9, info["operator_s"])
        # Keep rates operator-local. Cold starts or different operators cannot coach the same baseline.
        sample = self.rates.setdefault(op_key, {"average": rate, "last": 0, "growth": 0, "bytes": 0})
        comparable = 0.5 * sample["bytes"] <= info["requested_bytes"] <= 2 * sample["bytes"]
        lagging = comparable and rate < 0.75 * sample["average"]
        sample["average"] = 0.75 * sample["average"] + 0.25 * rate
        active = info.get("rmm_active_bytes")
        active = info["cupy_used"] if active is None else active
        sample["growth"] = sample["growth"] + 1 if comparable and active > sample["last"] else 0
        sample["last"], sample["bytes"] = active, info["requested_bytes"]
        info.update(operator_input_bytes_s=rate, moving_input_bytes_s=sample["average"],
                    pool_growth_streak=sample["growth"], comparable_input=comparable)
        old = state["scale"]
        self.log.count(gpu_operator_calls=info["physical_calls"], gpu_features=info["expanded_features"], gpu_split_batches=info["split_count"],
                       gpu_retries=info["retry_count"], gpu_input_bytes=info["physical_bytes"],
                       gpu_output_bytes=info["output_bytes"], gpu_pinned_bytes=info["upload_bytes"])
        if pressure >= self.opt["gpu_high"] or info["retry_count"]:
            state["scale"] = max(1 / 16, old * 0.5)
            state["low"] = 0
            state["high"] = state["high"] + 1 if pressure >= self.opt["gpu_high"] else 0
        elif pressure <= self.opt["gpu_low"] and self.items and not lagging:
            state["high"] = 0
            state["low"] += 1
            if state["low"] >= 4:
                state["scale"] = min(1.0, old * 1.25)
                state["low"] = 0
        else:
            state["low"] = state["high"] = 0
        # The next free worker is unknown until dispatch. Be conservative across live devices.
        self.scale = min(v["scale"] for v in self.pressure.values())
        info.update(observed_peak_bytes=state["peak"], pressure=pressure, consecutive_high=state["high"],
                    cupy_cached=max(0, info["cupy_reserved"] - info["cupy_used"]))
        if old != state["scale"]:
            self.log.event("gpu_batch_resized", previous=old, current=state["scale"], effective=self.scale,
                           pressure=pressure, node=key[0], device=key[1], pending_requests=len(self.items),
                           reason="allocation_or_feature_limit" if info["retry_count"] else "device_watermark")
        if state["high"] >= 4 and state["scale"] <= 1 / 16:
            state["high"] = 0
            return True
        return False

    def _deliver(self, request, result, error):
        batch, args = request
        if error is not None:
            positions = []
            for _, op, _, table, _, future in batch:
                key = next((k for k in ("trace_record_id", "ordinal") if k in table.column_names),
                           table.column_names[0])
                positions.append({"key": key, "origin": future.origin, "first": str(table[key][0].as_py()),
                                  "last": str(table[key][-1].as_py()), "rows": len(table)})
            try:
                for _, op, _, table, _, future in batch:
                    origin = future.origin or (None, None, None)
                    # Full narrow request evidence. Rejoin by block+position, rid, or sample ordinal.
                    field = next((k for k in ("trace_record_id", "ordinal") if k in table.column_names),
                                 table.column_names[0])
                    for value in table[field].to_pylist():
                        self.log.trace.append("failure-inputs", op, {
                            "source": origin[0], "block": origin[1], "route": origin[2],
                            "key": field, "value": value, "resume": self.log.run.run_id})
            except Exception as issue:
                self.log.count(failure_trace_errors=1)
                positions.append({"unavailable": str(issue)})
            self.log.event("stream_gpu_failure", operator=args[0], attempt=self.log.temp.name,
                           resume_run_id=self.log.run.run_id, request_bounds=positions,
                           error=type(error).__name__, detail=str(error))
        if error is not None and len(batch) > 1 and type(error).__name__.startswith("RayTaskError"):
            # Bound a faulty request to its owner. The input credits are still held.
            with self.condition:
                for item in reversed(batch):
                    start, op, signature, table, spec, future = item
                    self.items.insert(0, (start, op, (signature, id(future)), table, spec, future))
                self.condition.notify_all()
            self.log.event("gpu_isolate", operator=args[0], requests=len(batch), detail=str(error))
            return
        try:
            if error is not None:
                raise error
            if args[0] != "df" and len(result) != len(args[1]):
                raise ContractError("Missing or repeated GPU output")
            offset = assigned = 0
            outputs = []
            if args[0] == "df":
                # Variable-length output. A feature can legitimately occur in several sources.
                ordinals = result["ordinal"]
                if ordinals.null_count:
                    raise ContractError("Null DF document position")
            for _, _, _, part, _, future in batch:
                if args[0] == "df":
                    mask = pc.and_(pc.greater_equal(ordinals, offset), pc.less(ordinals, offset + len(part)))
                    pairs = result.filter(mask)
                    positions = pc.subtract(pairs["ordinal"], offset)
                    out = pairs.set_column(pairs.schema.get_field_index("ordinal"), "ordinal",
                                           pc.take(part["ordinal"], positions))
                else:
                    out = result.slice(offset, len(part))
                    if args[0] == "minhash":
                        from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR as ident
                        if not out[ident].equals(args[1][ident].slice(offset, len(part))):
                            raise ContractError("GPU reordered physical MinHash positions")
                        out = out.set_column(out.schema.get_field_index(ident), ident, part[ident])
                assigned += len(out)
                outputs.append((future, out))
                offset += len(part)
            if assigned != len(result):
                raise ContractError("GPU returned a position outside the submitted range")
            for future, out in outputs:
                future.set_result(out)
        except BaseException as exc:
            for *_, future in batch:
                if not future.done():
                    future.set_exception(exc)
        finally:
            with self.condition:
                self.bytes -= sum(max(t.nbytes, t.get_total_buffer_size()) for _, _, _, t, _, _ in batch)
                self.result_bytes -= sum(item[-1].result_charge for item in batch)
                self.condition.notify_all()

    def _dispatch(self):
        while True:
            first = self._request(block=True)
            if first is None:
                with self.condition:
                    if self.done and not self.items:
                        return
                continue
            try:
                self.session.stream_window(_worker, first, self._request, self._deliver,
                                           self.opt["gpu_workers"], self.opt["gpu_timeout_s"], self._adjust,
                                           prepare=self.prepare)
            except BaseException as exc:
                if not first[0][0][-1].done():
                    self._deliver(first, None, exc)
                self.log.event("stream_device_failure", error=type(exc).__name__, detail=str(exc))
