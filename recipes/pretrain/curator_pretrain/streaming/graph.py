# SPDX-License-Identifier: Apache-2.0
"""Stream execution in MainPipeline's one Ray session. Dependency waits never hold a resource slot."""
from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

from curator_pretrain.core.contracts import ContractError, EvalPendingError, digest
from curator_pretrain.orchestration.domain_dispatch import scoped_pipeline
from curator_pretrain.orchestration.pipeline_graph import MainGraph
from curator_pretrain.registry.domain_eval import resolve
from curator_pretrain.streaming import evaluation
from curator_pretrain.streaming.device import DeviceQueue
from curator_pretrain.streaming.dependencies import Dependencies
from curator_pretrain.streaming.registration import RegistrationQueue
from curator_pretrain.streaming.forks import Prefix, declare_df, key_range, plan_df
from curator_pretrain.streaming.fuzzy import domain_fuzzy, sign_range, sign_source
from curator_pretrain.streaming.join import protection_groups, reconcile, vote_scope
from curator_pretrain.streaming.ledger import BodyCache, Ledger
from curator_pretrain.streaming.rank import global_exact, local_source, ranges_for, seal_logical
from curator_pretrain.streaming.source import Source, seal_probes


class Engine:
    _ingest = MainGraph._ingest
    _domain_step = MainGraph._domain_step

    def _candidates(self):
        sources, raw, size = self.pipeline._source_inputs()
        fixed = {self.pipeline.store.verify(ref)["metadata"]["source_id"]: ref for ref in raw}
        if len(fixed) != len(raw):
            raise ContractError("Multiple L0 versions for a candidate source")
        return sources, fixed, size

    def _reference(self, input_bytes):
        from curator_pretrain.orchestration.inputs import _ready_metadata
        from curator_pretrain.registry.comparison_pool import members

        store = self.pipeline.store
        _, ids = members(self.pipeline.config["dedup"])
        if len(set(ids)) != len(ids):
            raise ContractError("Repeated comparison member")
        references, count, size = [], 0, 0
        for key in ids:
            ref = store.resolve(key)
            manifest = store.verify(ref)
            _ready_metadata(manifest["metadata"])
            if manifest["metadata"]["level"] not in {"L1", "L2"}:
                raise ContractError("A comparison source must be a frozen L1 or L2")
            if manifest["counts"].get("data", 0) > self.pipeline.max_records:
                raise ContractError("Comparison reference exceeds record admission quota")
            if "data" not in manifest["counts"]:
                raise ContractError("Missing comparison inventory")
            references.append(ref)
            count += manifest["counts"]["data"]
            size += sum(path.stat().st_size for path in
                        (store.root / ref.relative_path / "data").glob("*.parquet"))
        if size + input_bytes > self.pipeline.max_input_bytes or count > self.pipeline.max_records:
            raise ContractError("Comparison inventory exceeds admission quota")
        self.log.count(reference_bytes=size, reference_sources=len(references))
        # Global numbering checks the actual candidate + history identity union, using bounded external sort.
        return tuple(references), count

    def __init__(self, pipeline, stack):
        self.pipeline, self.stack = pipeline, stack
        from curator_pretrain.streaming.observations import Observations

        self.until = "decontam"
        self.opts = pipeline.config["streaming"]
        if not all(s.get("resolved_l0_labels") and s.get("input_root") for s in pipeline.config["sources"]):
            raise ContractError("Logical execution requires pre-existing upstream receipts")
        self.log = Ledger(pipeline, [pipeline.run_id, pipeline.config, pipeline.store.run_info(pipeline.run_id)["code"]])
        stack.enter_context(Observations(self.log))
        import os
        import ray

        cluster = ray.cluster_resources()
        available = int(cluster.get("CPU", 0))
        cpus = min(available, self.opts["ray_cpus"])
        if cpus <= self.opts["gpu_workers"]:
            raise ContractError("Reserve at least one Ray CPU beyond the resident device slots")
        local = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
        from pathlib import Path
        from threadpoolctl import threadpool_limits

        cgroup = Path("/sys/fs/cgroup/cpu.max")
        if cgroup.is_file():
            quota, period = cgroup.read_text().split()
            if quota != "max":
                local = min(local, max(1, int(quota) // int(period)))
        lanes = max(1, min(local, cpus - self.opts["gpu_workers"]))
        import pyarrow as pa

        stack.enter_context(threadpool_limits(limits=1))
        # Change driver pools for the lifetime of the engine only, never the external Ray cluster.
        stack.callback(pa.set_cpu_count, pa.cpu_count())
        stack.callback(pa.set_io_thread_count, pa.io_thread_count())
        pa.set_cpu_count(max(1, lanes // self.opts["reader_workers"]))
        pa.set_io_thread_count(min(lanes, self.opts["open_files"]))
        self.dependencies = Dependencies(self.log)
        self.log.dependencies = self.dependencies
        # Never allocate a host worker per domain. Native reservations live outside this admission gate.
        window = self.opts["ready_bytes"]
        limits = dict(
            raw=window, device=window, probes=window,
            object_store=window + min(window, self.opts["writer_bytes"]),
            serialized_inputs=window, returned=min(window, self.opts["writer_bytes"]),
            pinned_returns=min(window, self.opts["writer_bytes"]) if self.opts["copy_buffers"] else 0,
            output_flags=self.opts["gpu_workers"] * self.opts["max_rows"],
            pinned=self.opts["gpu_workers"] * self.opts["copy_buffers"] * max(
                p["decontamination"]["gpu"]["batch_bytes"] + 8 * (self.opts["max_rows"] + 1)
                for p in pipeline.config["resolved_domain_plan"]["policies"].values()
            ),
            reader_prefetch=self.opts["reader_workers"] * self.opts["prefetch_depth"] * min(
                window, pipeline.config["execution"]["batch_decoded_bytes"]),
            signature_buffers=min(self.opts["minhash_bytes"], self.opts["writer_bytes"]) * self.opts["reducer_workers"],
            sql=self.opts["reducer_memory_bytes"] * self.opts["reducer_workers"],
            cache=self.opts["memory_bytes"], writer=self.opts["writer_bytes"],
        )
        admitted = sum(limits.values())
        self.log.event("stream_resources", ray_cpus=available, local_cpus=local, active_lanes=lanes,
                       arrow_cpus=pa.cpu_count(), arrow_io=pa.io_thread_count(),
                       host_limits=limits, total=admitted, available_gpus=cluster.get("GPU", 0))
        ceiling = self.opts["host_budget_bytes"]
        memory = Path("/sys/fs/cgroup/memory.max")
        if memory.is_file() and (value := memory.read_text().strip()).isdigit():
            ceiling = min(ceiling, int(value))
        if admitted > ceiling:
            raise ContractError("Configured host windows exceed host_budget_bytes or the container memory limit")
        self.log.event("host_admission", window_bytes=admitted, limit_bytes=ceiling)
        self.log.global_fuzzy_headroom, self.log.global_fuzzy_cpus = ceiling - admitted, cpus
        from curator_pretrain.infra.raw_audit import install as install_raw_audit

        install_raw_audit(self.log, stack, cpus)
        if (os.environ.get("CURATOR_P0_TAIL_PARALLEL") == "1"
                and pipeline.config.get("pipeline_mode") == "product"
                and pipeline.config["evaluation"]["mode"] == "diagnostic"
                and pipeline.config["automation"]["cache_mode"] == "off" and not pipeline.resuming):
            workers = min(4, max(1, lanes // 3), self.opts["open_files"] // 12)
            if workers > 1:
                pipeline.stream_tail_checks = stack.enter_context(ThreadPoolExecutor(
                    workers, thread_name_prefix="stream-tail-check"))
                stack.callback(delattr, pipeline, "stream_tail_checks")
                self.log.event("p0_tail_check_pool", workers=workers)
        self.cache = BodyCache(self.log)
        self.readers, self.frozen, self.materials = {}, {}, {}
        self.scoped = {d: scoped_pipeline(pipeline, d) for d in pipeline.config["resolved_domain_plan"]["recipes"]}
        self.policies = {d: scope.domain_execution["policy"]["decontamination"] for d, scope in self.scoped.items()}
        if pipeline.config.get("test_domain"):
            self.policies={}
            self.scoped={pipeline.config["test_domain"]:self.scoped[pipeline.config["test_domain"]]}
        self.devices = DeviceQueue(self.log, self.scoped)
        self.log.candidate_devices=self.devices
        stack.callback(self.devices.close)
        self.pools, self.gates, self.commit_gates = {}, {}, {}
        sign_slots = self.opts["reducer_workers"]
        if (os.environ.get("CURATOR_P0_SIGN_PARALLEL") == "1"
                and pipeline.config.get("pipeline_mode") == "product"
                and pipeline.config["evaluation"]["mode"] == "diagnostic"
                and pipeline.config["automation"]["cache_mode"] == "off" and not pipeline.resuming):
            sign_slots = max(sign_slots, min(3, max(1, lanes - 2), self.opts["ready_batches"] // 3,
                                             self.opts["open_files"] // 12))
            self.log.event("p0_sign_slots", slots=sign_slots)
        for lane, slots in (("admission", self.opts["reader_workers"]), ("reader", self.opts["reader_workers"]), ("transform", self.opts["transform_workers"]),
                            ("reduce", self.opts["reducer_workers"]), ("writer", self.opts["writer_workers"]),
                            ("history", 1), ("material", 2), ("commit", self.opts["commit_workers"]),
                            ("attr", self.opts["writer_workers"]), ("vote", self.opts["reducer_workers"]),
                            ("exact_keys", self.opts["ready_batches"]), ("df_keys", self.opts["ready_batches"]),
                            ("mark", self.opts["reducer_workers"]), ("df_prefetch", self.opts["gpu_workers"]), ("sign", sign_slots), ("baseline", self.opts["reducer_workers"]), ("probe", self.opts["writer_workers"])):
            self.gates[lane] = asyncio.Semaphore(slots)
            reserve = 0
            if lane in {"admission", "reduce", "writer", "attr", "mark", "baseline", "material", "probe"}:
                # During validation the thread retains its own transaction, publication guard and
                # input lease. Lend its compute slot back to the next producer, within a bounded window.
                reserve = self.opts["commit_workers"]
                self.commit_gates[lane] = asyncio.Semaphore(reserve)
            self.pools[lane] = stack.enter_context(ThreadPoolExecutor(slots + reserve, thread_name_prefix="stream-" + lane))
        self.log.probe_writer = stack.enter_context(ThreadPoolExecutor(
            self.opts["writer_workers"], thread_name_prefix="stream-probes"
        ))
        self.log.key_writer = stack.enter_context(ThreadPoolExecutor(
            self.opts["ready_batches"], thread_name_prefix="stream-early-keys"))
        self.log.prekeys = {}
        self.log.probe_futures = {}
        self.log.block_probes = {}
        self.feed = {}
        from curator_pretrain.infra import df_prefetch
        self.df_prefetch_budget = df_prefetch.Budget(self.log) if df_prefetch.enabled(self.log) else None
        self.df_notices = {}
        self.df_input_closed = set()
        self.credits = asyncio.Condition()
        self.live_count = self.live_bytes = 0
        self.raw_count = 0
        self.scopes, self.live_bloom = {}, {}
        self.indices, self.bindings = {}, {}
        self.running = []
        self.assigned, self.cursors, self.signatures = {}, {}, {}
        self.log.registrations = RegistrationQueue(self.log)
        stack.callback(self.log.registrations.close)
        pipeline.stream_registration = self.log.registrations
        stack.callback(delattr, pipeline, "stream_registration")

    async def pause(self,stage,scope=None):
        """Diagnostic fault injection outside compute/commit credits, once per named gate."""
        pauses=self.pipeline.config.get("diagnostic_pauses")
        if not pauses:
            return
        point=f"{stage}:{scope}" if scope and f"{stage}:{scope}" in pauses else stage
        if point not in pauses:
            return
        if not hasattr(self,"pause_tasks"):
            self.pause_tasks={}
        async def wait():
            self.log.event("branch_pause",point=point,phase="begin",seconds=pauses[point])
            try:
                await asyncio.sleep(pauses[point])
            finally:
                self.log.event("branch_pause",point=point,phase="end",seconds=pauses[point])
        if point not in self.pause_tasks:
            self.pause_tasks[point]=self.schedule(wait())
        await self.pause_tasks[point]

    def schedule(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.running.append(task)
        return task

    async def call(self, lane, fn, *args, **kwargs):
        start = time.monotonic()
        task_id = asyncio.current_task().get_name()
        loop = asyncio.get_running_loop()
        handoff = loop.create_future() if lane in self.commit_gates else None

        def ready(operation):
            if not handoff.done():
                handoff.set_result(operation)

        def invoke():
            acquired = time.monotonic()
            cpu = time.thread_time()
            local = self.log.registrations.local
            if handoff is not None:
                local.handoff = lambda operation: loop.call_soon_threadsafe(ready, operation)
            try:
                return fn(*args, **kwargs)
            finally:
                if handoff is not None:
                    del local.handoff
                self.log.event("stream_lane", task_id=task_id, lane=lane, operation=getattr(fn, "__name__", type(fn).__name__),
                               queued_at=start, started_at=acquired, finished_at=time.monotonic(),
                               wait_s=acquired-start, active_s=time.monotonic()-acquired,
                               thread_cpu_s=time.thread_time()-cpu, inflight_batches=self.live_count,
                               reserved_input_bytes=self.live_bytes)
        # Admission is lane-local. A synchronous native GPU call or material registration
        # must not consume the final slot of the lanes which make its dependencies ready.
        from contextlib import AsyncExitStack

        operation = getattr(fn, "__name__", type(fn).__name__)
        try:
            async with AsyncExitStack() as publishing:
                async with self.dependencies.slot(lane, self.gates[lane], operation):
                    work = loop.run_in_executor(self.pools[lane], invoke)
                    if handoff is None:
                        return await work
                    await asyncio.wait((work, handoff), return_when=asyncio.FIRST_COMPLETED)
                    if work.done():
                        return work.result()
                    gate = self.commit_gates[lane]
                    if gate.locked():
                        self.log.event("commit_backpressure", lane=lane, task_id=task_id, operation=handoff.result())
                        return await work
                    await publishing.enter_async_context(
                        self.dependencies.slot("publish_" + lane, gate, handoff.result()))
                    self.log.event("compute_slot_returned", lane=lane, task_id=task_id, operation=handoff.result())
                return await work
        except Exception as exc:
            kind = "integrity_or_contract" if isinstance(exc, ContractError) else (
                "io" if isinstance(exc, OSError) else "resource" if isinstance(exc, MemoryError) else "stage")
            owner = getattr(fn, "__self__", None)
            span = args[0] if lane == "transform" and args and isinstance(args[0], tuple) else None
            task = getattr(owner, "tasks", {}).get(span[0]) if span else None
            self.log.event("stream_lane_failed", lane=lane, operation=getattr(fn, "__name__", type(fn).__name__),
                           category=kind, error=type(exc).__name__, detail=str(exc),
                           source=getattr(owner, "sid", None), file=str(task.data[0]) if task else None,
                           attempt=self.log.temp.name, resume_run_id=self.pipeline.run_id, span=span)
            raise

    async def process(self, reader, group, size, start):
        async def stage_one(span, rows, sequence):
            part = await self.call("transform", reader.stage, span, rows, self.devices, self.policies)
            self.dispatch_range(reader, sequence, part)
            return part

        try:
            completed = await asyncio.gather(*(
                stage_one(span, rows, start+i) for i, (span, rows) in enumerate(group)
            ), return_exceptions=True)
            for result in completed:
                if isinstance(result, BaseException):
                    raise result
            return completed
        finally:
            async with self.credits:
                self.live_count -= 1
                self.live_bytes -= size
                self.credits.notify_all()

    async def open_source(self, source, fixed):
        ref = await self.call("admission", self._ingest, {}, source=source, fixed=fixed)
        reader = await self.call("admission", Source, self.log, source, ref, self.cache)
        self.stack.callback(reader.stack.close)
        if reader.sid != source["source_id"] or reader.sid in self.readers:
            raise ContractError("Source identity changed during admission")
        self.readers[reader.sid] = reader
        return reader

    def dispatch_range(self, reader, sequence, part):
        sid = reader.sid
        observed = reader.range_domains[part]
        if set(observed) - set(self.routes[sid]):
            raise ContractError(f"Unexpected domain in {sid} at {sequence}")
        for domain in observed:
            self.feed[sid, domain].put_nowait(part)

        async def derive(side, shared=None):
            if side=="clean":
                await self.pause("md5",sid)
            lane = "df_keys" if side == "baseline" else "exact_keys"
            if side == "baseline":
                from curator_pretrain.infra.key_handoff import wait_for_clean_key

                await wait_for_clean_key(self.log, reader, reader.range_blocks[part])
            result = await self.call(lane, key_range, reader, part, self.devices, side, shared)
            seal = await self.call(lane, self.log.verify, result)
            self.cursors[sid, side].deliver(sequence, seal["seal"], seal["metadata"]["rows"])
            return result

        clean = self.schedule(derive("clean"))
        baseline = self.schedule(derive("baseline", clean)) if self.policies else clean
        def release_keys(_):
            if clean.done() and baseline.done():
                with self.log.lock:
                    self.log.prekeys.pop((sid, reader_block), None)

        # The stage published the validated range before dispatch. No file hashing on the loop.
        reader_block = reader.range_blocks[part]
        clean.add_done_callback(release_keys)
        if baseline is not clean:
            baseline.add_done_callback(release_keys)
        self.assigned[sid, "clean"][part] = clean
        self.assigned[sid, "baseline"][part] = baseline
        if (notice := self.df_notices.pop(sid, None)) is not None:
            notice.set()
        for domain in observed:
            self.signatures[sid, domain].append(self.schedule(self.call(
                "sign", sign_range, self.log, self.devices, reader, self.scoped[domain], domain, part)))

    async def prepare(self, sid):
        complete = False
        try:
            reader, = await self.dependency("open:" + sid, self.openings[sid])
            await self.pause("prepare",sid)
            parts = await self.history_parts(reader) if hasattr(reader, "base") else await self.read(reader)
            complete = True
            return parts
        finally:
            for domain in self.routes[sid]:
                self.feed[sid, domain].put_nowait(None)
            # This closes only the input stream. An interrupted reader cannot certify zero rows.
            self.log.event("source_end", source=sid, complete=complete,
                           ranges=len(self.assigned[sid, "clean"]))
            self.df_input_closed.add(sid)
            if (notice := self.df_notices.pop(sid, None)) is not None:
                notice.set()

    async def inventory(self, sid, task, side):
        fragments, = await self.dependency(f"inventory:{sid}:{side}", task)
        reader = self.readers[sid]
        if side == "probe":
            return await self.call("probe", ranges_for, self.log, reader, fragments, side)
        pending = self.assigned[sid, side]
        values = await self.dependency(side + "_keys:" + sid, *pending.values())
        self.cursors[sid, side].closed(len(fragments))
        keyed = dict(zip(pending, values, strict=True))
        if keyed.keys() != set(fragments):
            raise ContractError("Missing or repeated interval on " + side)
        lane = "baseline" if side == "baseline" else "writer"
        return await self.call(lane, ranges_for, self.log, reader, fragments, side, keyed,
                               self.cursors[sid, side].receipts)

    async def history_parts(self, reader):
        parts = []
        fragments = reader.fragments(self.devices, self.policies)
        while (part := await self.call("history", next, fragments, None)) is not None:
            self.dispatch_range(reader, len(parts), part)
            parts.append(part)
        return parts

    async def read(self, reader):
        stream, active, parts = iter(reader.packages()), set(), []
        next_interval = 0
        checkpoints = []
        intervals = {}
        owners = {}

        async def receive(tasks):
            for task in tasks:
                self.running.remove(task)
                for (group, seq), part in zip(owners.pop(task), task.result(), strict=True):
                    parts.append(part)
                    intervals[group].append(part)
            outstanding = {name for names in owners.values() for name, _ in names}
            for group in list(intervals):
                if group in reader.eof and group not in outstanding:
                    finished = intervals.pop(group)
                    if group not in reader.restored:
                        checkpoints.append(self.schedule(self.call("commit", reader.checkpoint, group, finished)))

        while True:
            # Reserve a worst-case raw envelope before any decode, then refund the unused bytes.
            reserve = min(self.opts["ready_bytes"], self.pipeline.config["execution"]["batch_decoded_bytes"])
            async with self.credits:
                await self.credits.wait_for(lambda: self.live_count < self.opts["ready_batches"]
                    and (not self.live_count or self.live_bytes + reserve <= self.opts["ready_bytes"]))
                self.live_count += 1
                self.live_bytes += reserve
            try:
                value = await self.call("reader", next, stream, None)
                size = value[1] if value is not None else 0
                if value is not None:
                    self.raw_count += sum(span[-1] for span, _ in value[0])
                    if self.raw_count > self.pipeline.max_records:
                        raise ContractError("Declared candidate record admission quota exceeded")
            except BaseException:
                async with self.credits:
                    self.live_count -= 1
                    self.live_bytes -= reserve
                    self.credits.notify_all()
                raise
            async with self.credits:
                self.live_bytes += size - reserve
                if value is None:
                    self.live_count -= 1
                self.credits.notify_all()
            if value is None:
                break
            group, _ = value
            task = self.schedule(self.process(reader, group, size, next_interval))
            active.add(task)
            owners[task] = [(span[0], next_interval + i) for i, (span, _) in enumerate(group)]
            next_interval += len(group)
            for name, _ in owners[task]:
                intervals.setdefault(name, [])
            self.log.count(read_packages=1, input_ranges=len(group), decoded_bytes=size)
            del group, value
            if len(active) >= min(self.opts["ready_batches"], self.opts["prefetch_depth"]):
                completed, active = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
                await receive(completed)
        await asyncio.gather(*active)
        await receive(active)
        if intervals:
            raise ContractError("Task not closed at EOF")
        self.checkpoints.extend(checkpoints)
        return parts

    async def dependency(self, name, *tasks):
        start = time.monotonic()
        try:
            async with self.dependencies.prerequisites(name, tasks):
                return await asyncio.gather(*tasks)
        finally:
            self.log.event("stream_dependency", consumer=name, parents=len(tasks), wait_s=time.monotonic()-start)

    async def local(self, sid, ranges, side):
        if side == "clean":
            reader, = await self.dependency("local_policy:" + sid, self.openings[sid])
            if reader.layout["dedup_mode"] == "none":
                ranges = self.projections[sid]
        parent, = await self.dependency(side + ":" + sid, ranges)
        return await self.call("baseline" if side == "baseline" else "reduce", local_source, self.log, self.readers[sid], parent, side)

    async def logical_input(self,sid):
        return await self.local(sid,self.ranges[sid],"clean")

    async def seal(self, selected):
        parent, = await self.dependency("logical_parent", selected)
        await self.pause("seal")
        return await self.call("commit", seal_logical, self.log, parent)

    async def exact(self):
        await self.pause("exact")
        ready = await self.dependency("global_exact", *self.ranges.values())
        return await self.call("reduce", global_exact, self.log, ready)

    async def fuzzy(self, domain):
        async def prepare(sid, task):
            selection, = await self.dependency(f"sign:{domain}:{sid}", task)
            ready = await self.dependency(f"signatures:{sid}:{domain}", *self.signatures[sid, domain])
            piece = await self.call("sign", sign_source, self.log, self.readers[sid],
                                    self.scoped[domain], domain, selection, ready)
            return selection, piece
        active = [self.schedule(prepare(sid, t)) for sid,t in self.logical.items() if domain in self.routes[sid]]
        if not active:
            return None
        parents, signed = zip(*(await self.dependency("domain_fuzzy:" + domain, *active)), strict=True)
        return await self.call("reduce", domain_fuzzy, self.log, self.devices, self.readers,
                               self.scoped[domain], domain, parents, signed)

    async def probe(self, sid, ranges):
        parent, = await self.dependency("probe:" + sid, ranges)
        parts = await asyncio.gather(*(asyncio.wrap_future(f) for f in self.log.probe_futures.get(sid, ())))
        return await self.call("probe", seal_probes, self.log, sid, parent, parts)

    async def contribute(self, sid, policy, bloom):
        await self.pause("df",sid)
        requested = time.monotonic()
        from curator_pretrain.infra import df_prefetch

        prepared = await df_prefetch.collect(self, sid, policy, bloom, self.baselines[sid])
        base, = await self.dependency("source_df:" + sid, self.baselines[sid])
        self.log.event("wait_df_prefix", source=sid, baseline=base.manifest_sha256,
                       wait_s=time.monotonic() - requested)
        return await self.call("baseline", evaluation.source_df, self.log, self.devices,
                               self.readers[sid], policy, base, bloom, prefetched=prepared)

    async def prepare_index(self, union, policy, key):
        index = await self.call("material", evaluation.index, self.log, union, policy)
        bloom = await self.call("material", evaluation.bloom, self.log, policy, index)
        self.live_bloom[key] = evaluation.device_spec(self.log, policy, bloom)["bloom"]
        for domain in self.scopes.get(key, ()):
            self.devices.blooms[domain] = self.live_bloom[key]
        return index, bloom

    async def prepare_df(self, key, policy):
        (index, bloom), = await self.dependency("index_bloom:" + key, self.indices[key])
        sources = list(self.baselines)
        if self.pipeline.resuming:
            plan, = await self.dependency("frozen_plan:" + key, self.df_plan)
            frozen = await self.call("material", evaluation.frozen_df, self.log, plan, index, bloom, self.readers, policy)
            if frozen is not None:
                return frozen
        async def next_source(sid):
            return sid, await self.contribute(sid, policy, bloom)

        tasks = [self.schedule(next_source(sid)) for sid in sources]
        local, levels = {}, {}
        fan = self.opts["fan_in"]
        for work in asyncio.as_completed(tasks):
            sid, ref = await work
            if sid in local:
                raise ContractError("Repeated DF input")
            local[sid] = ref
            if self.opts["df_reduction"] == "batch":
                continue
            piece, level = (None, {sid: ref}), 0
            while True:
                level_parts = levels.setdefault(level, [])
                level_parts.append(piece)
                if len(level_parts) < fan:
                    break
                piece = await self.call("baseline", evaluation.fold_counts, self.log, level_parts)
                level_parts.clear()
                level += 1
        pending = [p for slot in levels.values() for p in slot]
        while len(pending) > fan:
            pending = pending[fan:] + [await self.call("baseline", evaluation.fold_counts, self.log, pending[:fan])]
        folded = await self.call("baseline", evaluation.fold_counts, self.log, pending) if pending else None
        common = await self.call("baseline", evaluation.global_df, self.log, policy, sources, local, bloom, folded)
        plan, = await self.dependency("df_population:" + key, self.df_plan)
        await self.call("material", evaluation.frozen_df, self.log, plan, index, bloom, self.readers, policy, (local, common))
        return index, bloom, local, common

    async def bind_scope(self, scope):
        from curator_pretrain.stages.s02_curation.gpu_decontamination.prepared import material_key

        if len({digest(self.policies[d]) for d in scope}) != 1:
            raise EvalPendingError(f"Joint evaluation needs compatible feature policies for {scope}")
        policy = self.policies[scope[0]]
        union = await self.call("material", resolve, self.pipeline.config, scope)
        self.frozen["+".join(scope)] = union
        rows = self.pipeline.config["resolved_stage_parameters"]["parameters"]["eval_reference"]["batch_rows"]
        # Same ordered source population within this engine, separate scopes keep their own seal.
        key = material_key(union, policy, (), rows)
        if len(scope) == 1:
            self.scopes.setdefault(key, set()).add(scope[0])
            if key in self.live_bloom:
                self.devices.blooms[scope[0]] = self.live_bloom[key]
        if key not in self.indices:
            self.indices[key] = self.schedule(self.prepare_index(union, policy, key))
        return key, union, policy

    async def mark(self, scope, handoff, exact=None):
        if scope not in self.bindings:
            self.bindings[scope] = self.schedule(self.bind_scope(scope))
        (key, union, policy), = await self.dependency("bind:" + "+".join(scope), self.bindings[scope])
        if key not in self.materials:
            self.materials[key] = self.schedule(self.prepare_df(key, policy))
        references, = await self.dependency("mark:" + "+".join(scope), self.materials[key])
        index, bloom, local, common = references
        if local.keys() != self.baselines.keys():
            raise ContractError("Mark needs exactly the frozen Source DF population")
        self.log.event("df_bundle_ready", scope=list(scope), key=key, index=index.manifest_sha256,
                       bloom=bloom.manifest_sha256, global_df=common.manifest_sha256,
                       source_df={sid: ref.manifest_sha256 for sid, ref in local.items()})
        await self.pause("mark","+".join(scope))
        participants = [sid for sid in self.ranges if set(self.routes[sid]).intersection(scope)]
        async def consume(sid):
            early = []
            if exact is None:
                queue = self.feed[sid,scope[0]]
                from curator_pretrain.infra import mark_group

                group_width = mark_group.width(self.log)
                if group_width == 1:
                    while (part := await queue.get()) is not None:
                        receipt = await self.call("probe", self.log.verify, part)
                        if not receipt["metadata"]["clean"]:
                            continue
                        future = self.log.block_probes[sid,receipt["key"][2]]
                        flags = await asyncio.wrap_future(future)
                        early.append(await self.call("mark", evaluation.mark, self.log, self.devices,
                                     self.readers, [], [], scope, union, policy, *references, batch_input=(part, flags)))
                else:
                    async def next_group():
                        part = await queue.get()
                        frames = []
                        while part is not None:
                            receipt = await self.call("probe", self.log.verify, part)
                            if receipt["metadata"]["clean"]:
                                future = self.log.block_probes[sid, receipt["key"][2]]
                                flags = await asyncio.wrap_future(future)
                                frames.append((part, flags))
                            if len(frames) >= group_width or queue.empty():
                                break
                            part = queue.get_nowait()
                        plan=await self.call("probe",mark_group.prepare_group,self.log,frames,scope,common,union) if frames else None
                        return frames,part is None,plan

                    pending=self.schedule(next_group())
                    while pending is not None:
                        frames,ended,plan=await pending
                        pending=None if ended else self.schedule(next_group())
                        try:
                            if frames:
                                early.extend(await self.call("mark", mark_group.mark_group, self.log, self.devices,
                                             self.readers, scope, union, policy, *references, frames, prepared_plan=plan))
                        except BaseException:
                            if pending is not None:
                                await asyncio.gather(pending,return_exceptions=True)
                            raise
            raw, probe = await self.dependency("targets:" + "+".join(scope) + ":" + sid,
                                               self.projections[sid], self.probes[sid])
            self.log.event("mark_dispatched", scope=list(scope), source=sid, key=key)
            piece = await self.call("mark", evaluation.mark, self.log, self.devices, self.readers,
                                    [raw], [probe], scope, union, policy, *references, exact=exact,
                                    partition=True, precomputed=early)
            handoff(sid, scope, piece)
            return piece

        pieces = await asyncio.gather(*(self.schedule(consume(sid)) for sid in participants), return_exceptions=True)
        for piece in pieces:
            if isinstance(piece, BaseException):
                raise piece
        return await self.call("attr", evaluation.seal_mark, self.log, scope, union, policy, references, pieces, participants)

    async def run(self):
        return await self.run_protected(self.legacy_branches)

    def legacy_branches(self,domains):
        return self.schedule(self.exact()), {d:self.schedule(self.fuzzy(d)) for d in domains}

    async def run_protected(self,branches):
        from curator_pretrain.streaming.publication import publish

        sources, fixed, input_bytes = await self.call("admission", self._candidates)
        self.log.count(candidate_input_bytes=input_bytes, candidate_sources=len(sources))
        # Index and Bloom depend on the Eval seal alone, including during a large history scan.
        for domain in sorted({d for source in sources for d in source["annotation_routes"]}):
            self.bindings[(domain,)] = self.schedule(self.bind_scope((domain,)))
        refs, self.raw_count = await self.call("history", self._reference, input_bytes)
        declaration = await self.call("history", declare_df, self.log, sources, fixed, refs, self.policies)
        self.routes = {s["source_id"]: s["annotation_routes"] for s in sources}
        self.openings = {s["source_id"]: self.schedule(self.open_source(s, fixed.get(s["source_id"])))
                         for s in sources}
        self.checkpoints = []
        self.ranges, self.projections, self.probes, self.logical, self.baselines = {}, {}, {}, {}, {}
        seals = {}

        def activate(sid):
            for side in ("clean", "baseline"):
                self.cursors[sid, side] = Prefix(self.log, sid, side)
                self.assigned[sid, side] = {}
            for domain in self.routes[sid]:
                self.feed[sid, domain] = asyncio.Queue()
                self.signatures[sid, domain] = []
            source = self.schedule(self.prepare(sid))
            self.ranges[sid] = self.schedule(self.inventory(sid, source, "clean"))
            self.projections[sid] = self.schedule(self.inventory(sid, source, "probe"))
            self.probes[sid] = self.schedule(self.probe(sid, self.projections[sid]))
            baseline = self.schedule(self.inventory(sid, source, "baseline"))
            self.baselines[sid] = self.schedule(self.local(sid, baseline, "baseline"))
            self.logical[sid] = self.schedule(self.logical_input(sid))
            seals[sid] = self.schedule(self.seal(self.logical[sid]))

        # Historical membership must close before domain/global reductions, not before candidate work.
        for sid in self.routes:
            activate(sid)
        if refs:
            from curator_pretrain.streaming.history import bind_history

            history = await self.call("history", bind_history, self.log, refs, self.cache)
            for sid, reader in history.items():
                if reader.logical_replay is not None:
                    self.stack.callback(reader.logical_replay.stack.close)
                if sid in self.routes:
                    raise ContractError(f"Historical and candidate roles overlap for {sid}")
                self.readers[sid] = reader
                self.routes[sid] = reader.routes
                self.openings[sid] = self.schedule(asyncio.sleep(0, result=reader))
                activate(sid)
        if not self.routes:
            raise ContractError("No eligible sources for Build L2")

        async def population():
            await self.dependency("frozen_population", *self.openings.values())
            return await self.call("history", plan_df, self.log, self.readers, self.policies, declaration)

        await self.call("history", self.dependencies.compile, self.routes,
                        sorted(set().union(*self.routes.values())), dict(self.readers))
        self.df_plan = self.schedule(population())
        domains = sorted(set().union(*self.routes.values()))
        if not domains or set(domains) - self.scoped.keys():
            raise ContractError("Missing active domain or missing comparison recipe")
        exact_task,fuzzy_tasks=branches(domains)
        votes, staging = {}, []

        async def stage_source(sid, part):
            from curator_pretrain.streaming.publication import stage_closed

            # Only the payload embeds the sealed logical parent. The vote and cross-partition
            # representative resolution consume the authenticated selection directly.
            parent, inventory = await self.dependency("staging_parent:" + sid, seals[sid], self.ranges[sid])
            return await self.call("writer", stage_closed, self.log, self.readers[sid], part, parent, inventory)

        async def receive_source(sid, domain, scope, piece):
            selected, exact_ref, fuzzy_ref = await self.dependency(
                "join:" + sid + ":" + domain + ":" + "+".join(scope),
                self.logical[sid], exact_task, fuzzy_tasks[domain])
            await self.pause("join",domain)
            part = await self.call("vote", vote_scope, self.log, domain, scope, selected, exact_ref, fuzzy_ref, piece)
            self.log.event("scope_closed", source=sid, domain=domain, protection=list(scope), vote=part.name)
            if not self.pipeline.config.get("pipeline_mode") and self.pipeline.config["evaluation"]["mode"] == "release" and not hasattr(self.readers[sid], "base"):
                staging.append(self.schedule(stage_source(sid, part)))
            return part

        def handoff(sid, scope, piece):
            # The aggregate Mark is a publication proof, not the synchronization point for all sources.
            for domain in scope:
                if domain not in self.routes[sid]:
                    continue
                key = sid, domain, scope
                if key in votes:
                    raise ContractError(f"Repeated scope handoff {key}")
                self.log.event("mark_partition_ready", source=sid, domain=domain, scope=list(scope),
                               partition=piece.manifest_sha256)
                votes[key] = self.schedule(receive_source(sid, domain, scope, piece))

        mark_tasks = {(d,): self.schedule(self.mark((d,), handoff)) for d in domains}
        exact = await exact_task
        if self.pipeline.config["domain_routing"].get("exact_protection") == "union":
            scopes = await self.call("vote", protection_groups, self.log, exact)
            if scopes:
                await self.call("history", self.dependencies.extend_protection, self.routes, scopes)
            for scope in scopes:
                self.log.event("protection_scope_ready", domains=list(scope), parent=exact.artifact_id)
                mark_tasks[scope] = self.schedule(self.mark(scope, handoff, exact))
        # All handoffs happen before their enclosing Mark returns, including empty contributions.
        results = await asyncio.gather(*mark_tasks.values(), return_exceptions=True)
        expected = {(sid, d, scope) for scope, result in zip(mark_tasks, results, strict=True)
                    if not isinstance(result, BaseException) for d in scope
                    for sid, routes in self.routes.items() if d in routes}
        if not expected <= votes.keys():
            raise ContractError(f"Missing protected partition handoffs: {expected - votes.keys()}")
        completed = await asyncio.gather(*(votes[key] for key in sorted(votes)), return_exceptions=True)
        failures = [e for e in (*results, *completed) if isinstance(e, BaseException)]
        if failures:
            self.log.event("scope_failures", completed=sum(not isinstance(v, BaseException) for v in completed),
                           errors=[str(e) for e in failures])
            real_failure = next((e for e in failures if not isinstance(e, EvalPendingError)), None)
            if real_failure is not None:
                raise real_failure
            # A missing Eval seal is not a negative Mark. Retain completed scopes and
            # unmarked populations in an explicitly non-publishable diagnostic.
            from curator_pretrain.streaming.material import material

            ready = [exact_task, *self.ranges.values(), *self.probes.values(), *seals.values(),
                     *self.baselines.values(), *fuzzy_tasks.values()]
            refs = await asyncio.gather(*ready)
            await asyncio.gather(*staging)
            await asyncio.gather(*self.checkpoints)
            missing = {}
            for scope, task in mark_tasks.items():
                try:
                    refs.append(await task)
                except EvalPendingError as exc:
                    missing["+".join(scope)] = str(exc)
            if not missing:
                raise failures[0]
            await self.call("writer", self.log.flush_audit)
            await self.call("commit", self.log.registrations.barrier)

            def evidence(folder):
                import pyarrow as pa
                rows = [{"scope": scope, "reason": reason} for scope, reason in sorted(missing.items())]
                self.log.table(folder, "uncovered-scopes", pa.Table.from_pylist(rows))
                proof = {"uncovered": missing, "physical_l1": self.log.trace.proof()}
                if self.pipeline.config.get("pipeline_mode") == "product":
                    from .material import directory, output, same, view
                    # Keep actual raw rejections separate from a conservative hold of
                    # the clean population. Do not turn absent votes into negatives.
                    inventory = [directory(self.pipeline, r.result()) for r in self.ranges.values()]
                    with self.log.sql() as db:
                        view(db, "cleaned", [p / "clean.parquet" for p in inventory])
                        view(db, "rejections", [p / "rejected.parquet" for p in inventory])
                        view(db, "comparison", [directory(self.pipeline, refs[0]) / "exact.parquet"])
                        same(db, "cleaned", "comparison")
                        output(db, folder / "pending.parquet", """
                            SELECT rid,version,source,domain,role,locator,label_pin,protection,
                                   'pending' AS action FROM cleaned JOIN comparison USING(rid,version,source)""")
                        proof["counts"] = {role: {"pending": n} for role, n in db.execute(
                            "SELECT role,count(*) FROM cleaned GROUP BY role").fetchall()}
                        proof["counts"].setdefault("candidate", {})["clean_excluded"] = db.execute(
                            "SELECT count(*) FROM rejections").fetchone()[0]
                return proof

            receipt = await self.call("writer", material, self.log, "diagnostic",
                                      ["uncovered", missing], refs, evidence)
            recorded = self.pipeline.store.verify(receipt)["metadata"]["proof"]
            return dict(diagnostic_only=True, diagnostic=receipt.to_dict(), status="pending",
                        uncovered_scopes=missing, counts=recorded.get("counts", {}), physical_l1=self.log.trace.proof(),
                        metrics=dict(self.log.counters))
        vote_parts = completed
        fuzzy = list(dict.fromkeys(t.result() for t in fuzzy_tasks.values()))
        marks = [t.result() for t in mark_tasks.values()]
        ranges = [t.result() for t in self.ranges.values()]
        logical = [t.result() for t in self.logical.values()]
        decisions = await self.call("reduce", reconcile, self.log, ranges, logical, exact, fuzzy, marks, vote_parts, self.readers)
        sealed = await asyncio.gather(*seals.values())
        groups = await asyncio.gather(*staging)
        staged = [packet for group in groups for packet in group]
        await asyncio.gather(*self.checkpoints)
        await self.call("writer", self.log.flush_audit)
        await self.call("commit", self.log.registrations.barrier)
        return await self.call("writer", publish, self.log, self.readers, ranges, sealed, exact, fuzzy, marks,
                               decisions, self.frozen, staged)

    async def drain(self):
        watcher = asyncio.create_task(self.dependencies.watch())
        try:
            return await self.run()
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            # A failed range cannot validate dependent scopes, but independent producers may seal.
            while self.running:
                pending = list(self.running)
                set_pending = set(pending)
                await asyncio.gather(*pending, return_exceptions=True)
                # Also observe errors of children scheduled during the preceding drain.
                self.running = [task for task in self.running if task not in set_pending]


def execute(pipeline,plan=Engine):
    with ExitStack() as stack:
        engine = plan(pipeline, stack)
        engine.log.event("branch_pause",phase="configured",gates=pipeline.config.get("diagnostic_pauses",{}))
        result = asyncio.run(engine.drain())
        if pipeline.config.get("pipeline_mode"):
            engine.log.event("result_visible",artifact=result.get("diagnostic",result.get("l2")),diagnostic=result["diagnostic_only"])
            if unused:=set(pipeline.config.get("diagnostic_pauses",{}))-set(getattr(engine,"pause_tasks",{})):
                raise ContractError(f"Unexercised pause points: {sorted(unused)}")
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.registry.domain_eval import execution_scope

    diagnostic = result["diagnostic_only"]
    artifact = ArtifactRef(**result["diagnostic" if diagnostic else "l2"])
    pending = bool(result.get("uncovered_scopes")) or any(actions.get("pending", 0) for actions in result["counts"].values())
    fulfilled = not pending and (not diagnostic or pipeline.config.get("test_domain") is not None or pipeline.config["evaluation"]["mode"] == "diagnostic")
    status = "pending" if not fulfilled else "diagnostic_completed" if diagnostic else "completed"
    boundary = pipeline._finish([artifact], status)
    engine.log.finish()
    return {
        **result, **boundary, **execution_scope(pipeline.config), "requested_target": engine.until,
        "target_satisfied": fulfilled, "formal_l2_satisfied": fulfilled and not diagnostic,
        "completed_artifacts": {"diagnostic" if diagnostic else "l2": artifact.to_dict()},
    }
