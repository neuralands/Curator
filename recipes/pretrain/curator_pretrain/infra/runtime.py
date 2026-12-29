# SPDX-License-Identifier: Apache-2.0
"""Small compatibility controls for the pinned native Ray/Xenna executor."""

from __future__ import annotations

import os
import time
from collections import deque
from contextlib import ExitStack, contextmanager, nullcontext
from threading import Condition, RLock
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from nemo_curator.stages.base import ProcessingStage
    from nemo_curator.tasks import FileGroupTask, Task

from curator_pretrain.core.contracts import ContractError

XENNA_STATE_API_ROWS = 40000
RAY_STATE_KEYS = ("RAY_MAX_LIMIT_FROM_API_SERVER", "RAY_MAX_LIMIT_FROM_DATA_SOURCE")


def validate_ray_state_limit(execution: dict[str, Any]) -> int:
    limit = execution.get("ray_state_api_limit", XENNA_STATE_API_ROWS)
    if type(limit) is not int or limit < XENNA_STATE_API_ROWS:
        msg = "execution.ray_state_api_limit must be an integer >=40000 for pinned Xenna 0.2.0"
        raise ContractError(msg)
    return limit


def ray_state_controls(execution: dict[str, Any]) -> dict[str, str]:
    if execution.get("backend", "xenna") != "xenna":
        return {}
    limit = validate_ray_state_limit(execution)
    controls = {}
    for key in RAY_STATE_KEYS:
        value = os.environ.get(key, str(limit))
        if not value.isdecimal() or int(value) < limit:
            msg = f"{key} must be >=execution.ray_state_api_limit before starting Ray; an existing cluster must be configured by its owner"
            raise ContractError(msg)
        controls[key] = value
    return controls


def prepare_ray_state(controls: dict[str, str]) -> None:
    for key, value in controls.items():
        if os.environ.get(key, value) != value:
            msg = "Ray state controls changed after the run was frozen"
            raise ContractError(msg)
        os.environ.setdefault(key, value)


def compact_stage_batch(stages: list[ProcessingStage], tasks: list[Task]) -> list[Task]:
    """Use the same NeMo task adapters and worker lifecycle on a bounded input group."""
    from nemo_curator.backends.base import BaseStageAdapter

    result = []
    with ExitStack() as cleanup:
        adapters = [BaseStageAdapter(stage) for stage in stages]
        for adapter in adapters:
            adapter.setup_on_node()
            adapter.setup()
            cleanup.callback(adapter.teardown)
        for task in tasks:
            outputs = [task]
            for adapter in adapters:
                outputs = adapter.process_batch(outputs)
            result.extend(outputs)
    return result


def _isolated_pipeline(address: str, payload: bytes) -> bytes:
    """Xenna sets a process-wide CUDA visibility mode. Only its child driver may do that."""
    from nemo_curator.pipeline import Pipeline
    from ray import cloudpickle

    os.environ["RAY_ADDRESS"] = address
    name, stages, executor, tasks = cloudpickle.loads(payload)
    return cloudpickle.dumps(Pipeline(name=name, stages=stages).run(executor=executor, initial_tasks=tasks) or [])


def _on_device(function: Callable, *args) -> tuple[object, dict]:
    import cupy as cp
    import ray

    context = ray.get_runtime_context()
    device = cp.cuda.runtime.getDevice()
    props = cp.cuda.runtime.getDeviceProperties(device)
    uuid = props.get("uuid")
    before = cp.cuda.runtime.memGetInfo()
    started = time.perf_counter()
    timing = {}
    if getattr(function, "__module__", "").endswith(".streaming.device"):
        begin, end = cp.cuda.Event(), cp.cuda.Event()
        begin.record()
        outputs, telemetry = function(*args)
        timing.update(telemetry)
        from curator_pretrain.streaming.observations import Observations
        timing["worker_resources"] = Observations.process_resources()
        end.record()
        end.synchronize()
        timing["cuda_stream_elapsed_ms"] = cp.cuda.get_elapsed_time(begin, end)
        # The CuPy pool is not authoritative once the allocator has switched to RMM.
        # Leave unsupported metrics absent rather than deriving fragmentation from free bytes.
        import rmm

        resource = rmm.mr.get_current_device_resource()
        timing["rmm_resource"] = type(resource).__name__
        timing.update(rmm_active_bytes=None, rmm_peak_bytes=None, rmm_fragmentation_ratio=None)
        try:
            import rmm.statistics as statistics

            stats = statistics.get_statistics()
            if stats is not None:
                timing.update(rmm_active_bytes=int(stats.current_bytes), rmm_peak_bytes=int(stats.peak_bytes))
        except (ImportError, AttributeError, NotImplementedError, RuntimeError):
            pass
        # Only report fragmentation when the allocator exposes actual free-block sizes.
        blocks = getattr(resource, "get_free_blocks", None)
        if callable(blocks):
            try:
                sizes = [int(n) for n in blocks()]
                if sizes and min(sizes) >= 0 and sum(sizes):
                    timing["rmm_fragmentation_ratio"] = 1.0 - max(sizes) / sum(sizes)
            except (TypeError, ValueError, NotImplementedError, RuntimeError):
                pass
        pool_size = getattr(resource, "pool_size", None)
        if callable(pool_size):
            try:
                timing["rmm_pool_bytes"] = int(pool_size())
            except (NotImplementedError, TypeError, RuntimeError):
                timing["rmm_pool_bytes"] = None
    else:
        outputs = function(*args)
    pool = cp.get_default_memory_pool()
    return outputs, {
        "node": context.get_node_id(),
        "actor": context.get_actor_id(),
        "pid": os.getpid(),
        "devices": os.environ.get("CUDA_VISIBLE_DEVICES"),
        "ray_devices": ray.get_gpu_ids(),
        "uuid": bytes(uuid).hex() if isinstance(uuid, (bytes, bytearray)) else str(uuid) if uuid else None,
        "free_before": before[0],
        "free_after": cp.cuda.runtime.memGetInfo()[0],
        "device_bytes": before[1],
        "cupy_used": pool.used_bytes(),
        "cupy_reserved": pool.total_bytes(),
        "worker_wall_s": time.perf_counter() - started,
        **timing,
    }


def _compact_sources(requests: list[tuple[ProcessingStage, list[Task]]]) -> list[tuple]:
    """One task launch. No shared fragment context, source decision, or writer."""
    output = []
    for stage, tasks in requests:
        try:
            rows = compact_stage_batch([stage], tasks)
        except (ContractError, OSError, ValueError) as exc:
            # Individual input/contract faults must not discard a completed sibling.
            output.append((None, exc))
        else:
            output.append((rows, None))
    return output


class StreamWorker:
    """Ray owns the physical binding for the actor lifetime, including CUDA caches."""

    def __init__(self, prepare=None):
        self.warmup = None
        if prepare is not None:
            initialize, args = prepare
            self.warmup = initialize(*args)

    def execute(self, function, args):
        result, info = _on_device(function, *args)
        if self.warmup is not None:
            info["warmup"] = self.warmup
            self.warmup = None
        return result, info


class NativeSession:
    """One connection per run. Reserve complete actor groups without holding the driver mutex during work."""

    def __init__(self) -> None:
        self._state = Condition(RLock())
        self._queue = deque()
        self._compact = {}
        self._active = None
        self._workers = None
        self._gpu_pipeline_workers = None
        self._owner = False
        self._gpu = None
        self.metrics = {}
        self._stream_workers = []
        self._device_leases = None
        self._native_slots = 0

    def configure_stream_slots(self, slots: int) -> None:
        # Leave a disjoint native group only when the declared stream allocation
        # is smaller than the actual Ray GPU capacity.
        if os.environ.get("CURATOR_P0_PARTITIONED_GPU_RUNTIME") != "1" or slots >= self._devices:
            return
        from curator_pretrain.infra.device_leases import DeviceLeases

        self._native_slots = self._devices - slots
        self._device_leases = DeviceLeases()
        self.event("p0_gpu_device_groups", stream_slots=slots, native_slots=self._native_slots,
                   total=self._devices)

    def _stream_should_yield(self):
        if self._device_leases is not None:
            return self._device_leases.exclusive_pending()
        with self._state:
            return bool(self._queue)

    def start(self, event: Callable) -> None:
        import ray
        from nemo_curator.backends.ray_actor_pool.executor import register_loguru_serializer

        self.event = event
        self._owner = not ray.is_initialized()
        if self._owner:
            ray.init()
        register_loguru_serializer()
        self._address = ray.get_runtime_context().gcs_address
        self._devices = int(ray.cluster_resources().get("GPU", 0))
        self.event("native_driver", owner=self._owner, devices=self._devices, resources=ray.cluster_resources())
        if self._devices:
            # Pin reused CUDA contexts to a single physical device. Multi-device
            # workers must not retain a context across a change of assignment.
            self._gpu = ray.remote(num_gpus=1, max_calls=0 if self._devices == 1 else 1)(_on_device)

    @contextmanager
    def reserve(self, operation: str, *, lane: str = "exclusive") -> Iterator[None]:
        if self._device_leases is not None:
            group = "stream" if operation == "stream_window" else lane
            with self._device_leases.lease(group) as (depth, delay):
                started = time.perf_counter()
                with self._state:
                    bucket = self.metrics.setdefault(operation, {"calls": 0, "wait_s": 0.0, "reserved_s": 0.0})
                    bucket["calls"] += 1
                    bucket["wait_s"] += delay
                try:
                    if group == "exclusive":
                        self._release_stream_workers()
                    yield
                finally:
                    duration = time.perf_counter() - started
                    with self._state:
                        bucket["reserved_s"] += duration
                    self.event("native_reservation", operation=operation, queued=depth, wait_s=delay,
                               reserved_s=duration, device_group=group)
            return
        requested = time.perf_counter()
        ticket = object()
        with self._state:
            self._queue.append(ticket)
            depth = len(self._queue)
            try:
                self._state.wait_for(lambda: self._active is None and self._queue[0] is ticket)
            except BaseException:
                self._queue.remove(ticket)
                self._state.notify_all()
                raise
            self._active = self._queue.popleft()
            started = time.perf_counter()
            bucket = self.metrics.setdefault(operation, {"calls": 0, "wait_s": 0.0, "reserved_s": 0.0})
            bucket["calls"] += 1
            bucket["wait_s"] += started - requested
        try:
            if operation != "stream_window":
                self._release_stream_workers()
            yield
        finally:
            duration = time.perf_counter() - started
            with self._state:
                bucket["reserved_s"] += duration
                self._active = None
                self._state.notify_all()
            self.event(
                "native_reservation",
                operation=operation,
                queued=depth,
                wait_s=started - requested,
                reserved_s=duration,
            )

    def _release_stream_workers(self):
        import ray

        workers, self._stream_workers = self._stream_workers, []
        for actor in workers:
            ray.kill(actor, no_restart=True)
        if workers:
            self.event("stream_workers_released", count=len(workers))

    def stream_window(self, function, first, take_ready, deliver, slots, timeout, observe=None, *, prepare=None):
        """Lease devices until the queue empties or a native group requests the reservation."""
        import ray

        with self.reserve("stream_window"):
            remote = ray.remote(num_gpus=1, num_cpus=1, max_restarts=0)(StreamWorker)
            free, active = list(range(slots)), {}

            def launch(slot, request, attempt=0):
                try:
                    # Start cold workers together. Each actor waits only on its own initialization.
                    while len(self._stream_workers) < slots:
                        self._stream_workers.append(remote.remote(prepare))
                    ref = self._stream_workers[slot].execute.remote(function, request[1])
                except BaseException as exc:
                    if not attempt:
                        deliver(request, None, exc)
                    raise
                active[ref] = slot, request, attempt, time.monotonic()

            try:
                launch(free.pop(0), first)
                while active:
                    while free and not self._stream_should_yield() and (request := take_ready()):
                        launch(free.pop(0), request)
                    waiting = time.monotonic()
                    ready, _ = ray.wait(list(active), num_returns=1, timeout=0.025 if free else 1)
                    self.event("ray_wait", holders=list(str(ref) for ref in active), ready=len(ready),
                               wait_s=time.monotonic()-waiting, resource="stream_actor")
                    if not ready:
                        if any(time.monotonic() - r[3] > timeout for r in active.values()):
                            raise ContractError("resource_unavailable: streaming GPU request deadline exceeded")
                        continue
                    ref = ready[0]
                    slot, request, attempt, submitted = active[ref]
                    try:
                        get_started = time.monotonic()
                        result, info = ray.get(ref)
                        info["ray_get_s"] = time.monotonic() - get_started
                        if warmup := info.pop("warmup", None):
                            self.event("stream_actor_warmup", slot=slot, actor=info["actor"], **warmup)
                        rebuild = observe(info) if observe is not None else False
                        elapsed = time.monotonic() - submitted
                        self.event("stream_device", slot=slot, operation=request[1][0], attempt=attempt,
                                   round_trip_s=elapsed, non_worker_s=max(0., elapsed - info["worker_wall_s"]),
                                   first_after_warmup=bool(warmup), **info)
                    except ray.exceptions.RayActorError as exc:
                        self.event("stream_actor_failure", slot=slot, operation=request[1][0],
                                   attempt=attempt, error=type(exc).__name__, retry=not attempt)
                        if attempt:
                            raise
                        self._stream_workers[slot] = remote.remote(prepare)
                        launch(slot, request, 1)
                        del active[ref]
                        continue
                    except ray.exceptions.RayTaskError as exc:
                        self.event("stream_actor_failure", slot=slot, operation=request[1][0],
                                   attempt=attempt, error=type(exc).__name__, retry=False)
                        deliver(request, None, exc)
                    else:
                        deliver(request, result, None)
                        if rebuild:
                            del active[ref]
                            ray.kill(self._stream_workers[slot], no_restart=True)
                            self._stream_workers[slot] = remote.remote(prepare)
                            self.event("stream_worker_rebuilt", slot=slot, reason="persistent_memory_pressure")
                            free.append(slot)
                            continue
                    del active[ref]
                    free.append(slot)
            except BaseException as exc:
                self._release_stream_workers()
                for _, request, _, _ in active.values():
                    deliver(request, None, exc)
                raise

    def close(self) -> None:
        try:
            self._release_stream_workers()
            for attr in ("_workers", "_gpu_pipeline_workers"):
                pool = getattr(self, attr)
                if pool is not None:
                    pool.shutdown(wait=True, cancel_futures=True)
                    setattr(self, attr, None)
        finally:
            self._gpu = None
            if self._owner:
                import ray

                ray.shutdown()
                self._owner = False

    @contextmanager
    def distributed(self) -> Iterator[None]:
        from nemo_curator.backends.ray_actor_pool.executor import borrow_driver

        with borrow_driver(self.reserve):
            yield

    def _await_gpu_release(self, name: str, stages: list[ProcessingStage]) -> None:
        """Wait for the Ray scheduler to reflect actor teardown before a streaming admission check."""
        import ray

        needed = max(stage.resources.gpus for stage in stages)
        started = time.perf_counter()
        available = ray.available_resources().get("GPU", 0.0)
        if available >= needed:
            return
        while available < needed and time.perf_counter() - started < 30:
            time.sleep(0.2)
            available = ray.available_resources().get("GPU", 0.0)
        self.event(
            "native_gpu_release_wait",
            operation=name,
            needed=needed,
            available=available,
            wait_s=time.perf_counter() - started,
        )
        if available < needed:
            message = f"resource_unavailable: {name} requires {needed} GPU, Ray reports {available} after 30s"
            raise ContractError(message)

    def pipeline(self, name: str, stages: list[ProcessingStage], executor: object, tasks: list[Task]) -> list[Task]:
        from concurrent.futures import ProcessPoolExecutor
        from multiprocessing import get_context

        from ray import cloudpickle

        gpu = any(stage.resources.requires_gpu for stage in stages)
        native_group = (
            self._device_leases is not None and gpu
            and type(executor).__name__ == "RayActorPoolExecutor"
            and name.startswith(("stream_global_exact", "stream_lsh", "stream_components"))
            and all(stage.resources.gpus == 1 for stage in stages)
        )
        if native_group:
            import ray

            capacity = min(self._native_slots, int(ray.cluster_resources().get("CPU", 0)) -
                           (self._devices-self._native_slots), max(1, len(tasks)))
            if capacity < 1:
                raise ContractError("Insufficient CPU capacity for disjoint native GPU group")
            stages = [stage.with_(num_workers=capacity) for stage in stages]
            self.event("p0_native_device_group", operation=name, workers=capacity)
        # The child connects to this cluster. Its executor can safely detach on
        # failure without touching the parent driver or another branch's actors.
        payload = cloudpickle.dumps((name, stages, executor, tasks))
        # A CPU reader queued in the same child must not hold up a reserved GPU.
        attr = "_gpu_pipeline_workers" if gpu else "_workers"
        with self._state:
            if getattr(self, attr) is None:
                setattr(self, attr, ProcessPoolExecutor(max_workers=1, mp_context=get_context("spawn")))
            workers = getattr(self, attr)
        # A CPU-only reader never needs to reserve all accelerator slots.
        with self.reserve("native_pipeline", lane="native" if native_group else "exclusive") if gpu else nullcontext():
            if gpu:
                self._await_gpu_release(name, stages)
            started = time.perf_counter()
            self.event("native_started", operation=name, gpu=gpu, tasks=len(tasks),
                       payload_bytes=len(payload), started_ns=time.time_ns())
            try:
                result = workers.submit(_isolated_pipeline, self._address, payload).result()
            except BaseException as exc:
                self.event("native_failure", operation=name, error=type(exc).__name__, detail=str(exc),
                           inputs=[dict(task=str(getattr(t, "task_id", "")), files=[str(p) for p in t.data])
                                   for t in tasks if isinstance(getattr(t, "data", None), (list, tuple))])
                raise
        self.event(
            "native_pipeline", operation=name, gpu=gpu, tasks=len(tasks), pipeline_wall_s=time.perf_counter() - started
        )
        return cloudpickle.loads(result)

    def _dispatch(self, name: str, function: Callable, groups: list[tuple], cpus: float) -> list:
        import ray

        if self._gpu is None:
            message = f"{name} requires a GPU registered with the NeMo Ray cluster"
            raise ContractError(message)
        pending = {}
        results = [None] * len(groups)
        worker = self._gpu.options(num_cpus=cpus)
        waiting = iter(enumerate(groups))

        def fill() -> None:
            while len(pending) < self._devices:
                item = next(waiting, None)
                if item is None:
                    break
                index, args = item
                pending[worker.remote(function, *args)] = index

        with self.reserve(name):
            try:
                fill()
                while pending:
                    ready, _ = ray.wait(list(pending), num_returns=1)
                    ref = ready[0]
                    results[pending.pop(ref)], usage = ray.get(ref)
                    fill()
                    self.event("native_worker", operation=name, pending=len(pending), **usage)
            except BaseException:
                for ref in pending:
                    ray.cancel(ref)
                raise
        return results

    @staticmethod
    def _deliver(items: list, values: list) -> None:
        if len(values) != len(items):
            raise ContractError("Incomplete grouped GPU response")
        for (future, _, _), (output, error) in zip(items, values, strict=True):
            if error is None:
                future.set_result(output)
            else:
                future.set_exception(error)

    def _coalesce(self, stage: ProcessingStage, tasks: list[Task], weight: int, limit: int) -> list[Task]:
        """Bound collection latency. Run the tail even if this is the only ready source."""
        from concurrent.futures import Future

        key = (type(stage), tuple(type(s) for s in getattr(stage, "stages", ())), stage.resources.cpus, limit)
        max_requests = 8
        ticket = Future()
        start = time.monotonic()
        with self._state:
            group = self._compact.get(key)
            leader = group is None or group["bytes"] + weight > limit or len(group["items"]) >= max_requests
            if leader:
                group = {"items": [], "bytes": 0}
                self._compact[key] = group
            group["items"].append((ticket, stage, tasks))
            group["bytes"] += weight
            self._state.notify_all()
            if leader:
                self._state.wait_for(
                    lambda: self._compact.get(key) is not group
                    or group["bytes"] >= limit
                    or len(group["items"]) >= max_requests,
                    timeout=0.003,
                )
                if self._compact.get(key) is group:
                    del self._compact[key]
        if leader:
            items = group["items"]
            try:
                self.event(
                    "native_compact_group",
                    sources=len(items),
                    input_bytes=group["bytes"],
                    collect_s=time.monotonic() - start,
                )
                requests = [(op, batch) for _, op, batch in items]
                values = self._dispatch("compact_sources", _compact_sources, [(requests,)], stage.resources.cpus)[0]
                self._deliver(items, values)
            except BaseException as exc:
                for future, _, _ in items:
                    if not future.done():
                        future.set_exception(exc)
                raise
        return ticket.result()

    def compact_gpu(self, stage: ProcessingStage, tasks: list[Task], *, input_bytes: int, limit: int) -> list[Task]:
        if not tasks:
            return []
        if self._devices == 1 and 0 < input_bytes < limit:
            return self._coalesce(stage, tasks, input_bytes, limit)
        size = max(1, (len(tasks) + 2 * self._devices - 1) // max(1, 2 * self._devices))
        groups = [([stage], tasks[i : i + size]) for i in range(0, len(tasks), size)]
        batches = self._dispatch("compact_gpu", compact_stage_batch, groups, stage.resources.cpus)
        return [item for batch in batches for item in batch]

    def exact(self, tasks: list[FileGroupTask], path: str, key_field: str | None) -> list[int]:
        from curator_pretrain.stages.s02_curation.native_inputs import compact_exact

        return self._dispatch("compact_exact", compact_exact, [(tasks, path, key_field)], 1)[0]
