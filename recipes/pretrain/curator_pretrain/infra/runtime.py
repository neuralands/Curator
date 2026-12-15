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
    def reserve(self, operation: str) -> Iterator[None]:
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

    def close(self) -> None:
        try:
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

    def pipeline(self, name: str, stages: list[ProcessingStage], executor: object, tasks: list[Task]) -> list[Task]:
        from concurrent.futures import ProcessPoolExecutor
        from multiprocessing import get_context

        from ray import cloudpickle

        # The child connects to this cluster. Its executor can safely detach on
        # failure without touching the parent driver or another branch's actors.
        payload = cloudpickle.dumps((name, stages, executor, tasks))
        gpu = any(stage.resources.requires_gpu for stage in stages)
        # A CPU reader queued in the same child must not hold up a reserved GPU.
        attr = "_gpu_pipeline_workers" if gpu else "_workers"
        with self._state:
            if getattr(self, attr) is None:
                setattr(self, attr, ProcessPoolExecutor(max_workers=1, mp_context=get_context("spawn")))
            workers = getattr(self, attr)
        # A CPU-only reader never needs to reserve all accelerator slots.
        with self.reserve("native_pipeline") if gpu else nullcontext():
            started = time.perf_counter()
            result = workers.submit(_isolated_pipeline, self._address, payload).result()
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
