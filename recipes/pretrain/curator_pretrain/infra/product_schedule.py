# SPDX-License-Identifier: Apache-2.0
"""Per-run execution policy for the Product driver. No publication authority."""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra.stream_resources import product_reducer_budget

if TYPE_CHECKING:
    from collections.abc import Iterable

MIB = 1 << 20
GIB = 1 << 30
MAX_FRAME = 768 * MIB
MIN_PARALLEL = 2


@dataclass(frozen=True)
class Options:
    parallel_feed: bool = False
    waves: int = 1
    wave_rows: int = 0
    wave_bytes: int = 0
    body_cache_bytes: int = 0
    sql_threads: int = 1
    check_workers: int = 1
    local_join: bool = False
    fuzzy_pool: bool = False
    native_batches: bool = False


def options(config: dict) -> Options:
    raw = config.get("product_execution", {})
    if "product_execution" in config and (config.get("pipeline_mode") != "product" or "streaming" not in config):
        msg = "product_execution requires a streaming Product"
        raise ContractError(msg)
    defaults = asdict(Options())
    if not isinstance(raw, dict) or raw.keys() - defaults.keys():
        msg = "Unknown product_execution options"
        raise ContractError(msg)
    for key, value in raw.items():
        if type(value) is not type(defaults[key]) or (type(value) is int and value < defaults[key]):
            msg = f"Invalid product_execution.{key}"
            raise ContractError(msg)
    request = Options(**raw)
    if request.waves > 1 and (request.wave_rows or request.wave_bytes):
        msg = "Select a fixed wave count or adaptive wave targets"
        raise ContractError(msg)
    if not request.parallel_feed and (
        request.waves > 1
        or request.wave_rows
        or request.wave_bytes
        or request.body_cache_bytes
        or request.native_batches
    ):
        msg = "Wave targets, shared bodies and native batches require parallel_feed"
        raise ContractError(msg)
    return request


def local_cpus() -> int:
    count = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    path = Path("/sys/fs/cgroup/cpu.max")
    if path.is_file():
        quota, period = path.read_text().split()
        if quota != "max":
            count = min(count, max(1, int(quota) // int(period)))
    return count


def file_limit() -> int:
    import resource

    limit = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
    if limit == resource.RLIM_INFINITY:
        return 1 << 30
    # Do not count inherited descriptors or the driver's control pipes as free data slots.
    current = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else 0
    return max(0, limit - current - 16)


@dataclass(frozen=True)
class Plan:
    request: Options
    cpus: int
    open_files: int
    feed_workers: int
    feed_reserved_bytes: int
    projection_reserved_bytes: int
    cache_bytes: int
    writer_workers: int
    writer_reserved_bytes: int
    check_workers: int
    sql_threads: int
    feed_sql_threads: int
    reasons: tuple[str, ...]
    field_cache_bytes: int = 0

    def describe(self, inputs: Iterable[dict] = ()) -> dict:
        files = [entry for item in inputs for entry in item.get("files", ()) if isinstance(entry, dict)]
        return {
            **asdict(self),
            "input_bytes": sum(f.get("bytes", 0) for f in files),
            "input_files": len(files),
            "largest_file_bytes": max((f.get("bytes", 0) for f in files), default=0),
        }


def _cache_capacity(cache: int, feed: int, opts: dict, budget: dict, reasons: list[str]) -> int:
    free = budget["scratch_free_bytes"]
    if cache and free is not None:
        # Each direct reader writes one private temporary frame before charging the shared quota.
        capacity = max(0, free - budget["scratch_required_bytes"] - opts["spill_bytes"] - feed * (MAX_FRAME + MIB))
        if cache > capacity:
            reasons.append(f"body cache reduced from {cache} to {capacity} bytes after scratch reservations")
            cache = capacity
    return cache


def _field_capacity(opts: dict, decoded: int, spare: int) -> int:
    # A smaller reservation than one possible feed frame would displace the
    # original shared-column cache without reliably admitting even one block.
    limit = min(256 * MIB, opts["memory_bytes"] // 64, spare)
    return limit if limit >= min(4 * MIB, decoded // 16) + 1024 else 0


def _limits(opts: dict, check_host: bool, ray_cpus: int | None) -> tuple[int, int]:
    cpus = min(opts["ray_cpus"], ray_cpus if ray_cpus is not None else opts["ray_cpus"])
    files = opts["open_files"]
    if check_host:
        cpus = min(cpus, local_cpus())
        files = min(files, file_limit())
    if files < opts["open_files"]:
        msg = f"Only {files} usable file descriptors for streaming.open_files={opts['open_files']}"
        raise ContractError(msg)
    lanes = cpus - opts["gpu_workers"]
    if lanes < 1:
        msg = "Reserve a driver CPU in addition to GPU workers"
        raise ContractError(msg)
    return cpus, files


def plan(  # noqa: PLR0913
    config: dict,
    *,
    check_host: bool,
    private_l2: bool = False,
    resuming: bool = False,
    ray_cpus: int | None = None,
    budget: dict | None = None,
) -> Plan:
    """Admit separate feed and final-export phases. Reserve every driver reducer slot in both."""
    request = options(config)
    opts = config["streaming"]
    if budget is None:
        budget, errors = product_reducer_budget(config, check_host=check_host)
        if errors:
            raise ContractError("; ".join(errors))
    cpus, files = _limits(opts, check_host, ray_cpus)
    lanes = cpus - opts["gpu_workers"]
    room = budget["effective_driver_host_budget_bytes"] - budget["driver_host_windows_bytes"]
    decoded = min(config["execution"]["batch_decoded_bytes"], opts["ready_bytes"])
    worker_bytes = GIB + 12 * decoded + 128 * MIB
    projection = 3 * opts["ready_batches"] * min(4 * MIB, decoded // 16)
    reasons = []
    feed = 0
    if request.parallel_feed and resuming:
        reasons.append("resume uses the original task checkpoint reader")
    elif request.parallel_feed:
        requested = opts["transform_workers"]
        feed = max(
            0,
            min(
                requested,
                lanes,
                files // 4,
                opts["prefetch_depth"],
                opts["ready_batches"],
                opts["max_requests"],
                opts["ready_bytes"] // decoded,
                (room - projection) // worker_bytes,
            ),
        )
        if feed < MIN_PARALLEL:
            reasons.append(
                f"using native reader; two parallel readers need {2 * worker_bytes + projection} extra host bytes, "
                "two ready frames, two free CPU slots and eight file descriptors"
            )
            feed = 0
        elif feed < requested:
            reasons.append(f"parallel readers reduced from {requested} to {feed} by host, CPU, frame or file limits")
    cache = request.body_cache_bytes if feed else 0
    cache = _cache_capacity(cache, feed, opts, budget, reasons)
    # Feed processes exit before the private export. The regular writer stays the fallback.
    per_writer = opts["writer_bytes"] + 4 * MAX_FRAME
    writer = 0
    if private_l2:
        writer = max(1, min(11, lanes, files // 8, (room - (projection if feed else 0)) // per_writer))
        if not cache or writer < MIN_PARALLEL:
            reasons.append(f"native L2 writer; parallel export requires a cache and {2 * per_writer} free host bytes")
            writer = 1
    slots = opts["reducer_workers"]
    # Leave at least one lane per simultaneous reducer. The remaining lanes can be
    # divided between verification and data preparation even on a six-CPU node.
    checks = min(request.check_workers, max(1, lanes - slots), max(1, lanes // 2), max(1, files // 4))
    sql_lanes = lanes - (checks if checks > 1 else 0)
    sql = max(1, min(request.sql_threads, sql_lanes // slots))
    early_sql = max(1, min(sql, (sql_lanes - feed) // slots))
    if sql < request.sql_threads or checks < request.check_workers:
        reasons.append(f"bounded SQL to {sql} threads per reducer and checks to {checks} workers")
    # A single, run-scoped field projection survives the waves and both verifier
    # passes. Never take space from an admitted feed or export worker.
    spare = room - projection - max(feed * worker_bytes, writer * per_writer)
    field_cache = _field_capacity(opts, decoded, spare) if cache and request.fuzzy_pool else 0
    return Plan(
        request,
        cpus,
        files,
        feed,
        feed * worker_bytes,
        projection + field_cache if feed else 0,
        cache,
        writer,
        writer * per_writer if writer > 1 else 0,
        checks,
        sql,
        early_sql,
        tuple(reasons),
        field_cache,
    )
