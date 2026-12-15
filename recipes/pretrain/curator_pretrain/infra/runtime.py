# SPDX-License-Identifier: Apache-2.0
"""Small compatibility controls for the pinned native Ray/Xenna executor."""

from __future__ import annotations

import os
import time
from contextlib import ExitStack, contextmanager
from threading import RLock
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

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


class NativeSession:
    """One NeMo driver per DAG. Its executors call process-wide ray.shutdown()."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._connected = False
        self._exact = None
        self._gpu_transform = None
        self.metrics = {}

    @contextmanager
    def _serialized(self, operation: str) -> Iterator[None]:
        requested = time.perf_counter()
        with self._lock:
            started = time.perf_counter()
            bucket = self.metrics.setdefault(operation, {"calls": 0, "wait_s": 0.0, "held_s": 0.0})
            bucket["calls"] += 1
            bucket["wait_s"] += started - requested
            try:
                yield
            finally:
                bucket["held_s"] += time.perf_counter() - started

    def close(self) -> None:
        with self._lock:
            if self._connected:
                import ray

                ray.shutdown()
                self._connected = False
            self._exact = None
            self._gpu_transform = None

    @contextmanager
    def distributed(self) -> Iterator[None]:
        with self._serialized("distributed"):
            self.close()
            yield

    def compact_gpu(self, stage: ProcessingStage, tasks: list[Task]) -> list[Task]:
        """Dispatch compact partitions without releasing the native GPU resource contract."""
        import ray

        with self._serialized("compact_gpu"):
            if not ray.is_initialized():
                ray.init(ignore_reinit_error=True)
                self._connected = True
            devices = int(ray.cluster_resources().get("GPU", 0))
            if devices < 1:
                raise ContractError("A compact GPU stage requires a GPU registered with Ray")
            if self._gpu_transform is None:
                self._gpu_transform = ray.remote(num_gpus=1, max_calls=0 if devices == 1 else 1)(compact_stage_batch)
            worker = self._gpu_transform.options(num_cpus=stage.resources.cpus)
            group_size = max(1, (len(tasks) + devices - 1) // devices)
            groups = [tasks[i : i + group_size] for i in range(0, len(tasks), group_size)]
            results = ray.get([worker.remote([stage], group) for group in groups])
            return [item for group in results for item in group]

    def exact(self, tasks: list[FileGroupTask], path: str, key_field: str | None) -> list[int]:
        import ray

        from curator_pretrain.stages.s02_curation.native_inputs import compact_exact

        with self._serialized("compact_exact"):
            if not ray.is_initialized():
                ray.init(ignore_reinit_error=True)
                self._connected = True
            if self._exact is None:
                devices = ray.cluster_resources().get("GPU", 0)
                if devices < 1:
                    msg = "Source Exact requires a GPU registered with the NeMo Ray cluster"
                    raise ContractError(msg)
                # A CUDA context cannot be moved to a different device in a reused worker.
                self._exact = ray.remote(num_gpus=1, max_calls=0 if devices == 1 else 1)(compact_exact)
            return ray.get(self._exact.remote(tasks, path, key_field))
