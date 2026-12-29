# SPDX-License-Identifier: Apache-2.0
"""Bounds shared by the streaming driver and Product preflight."""

import shutil
from pathlib import Path
from typing import Any


def host_windows(config: dict[str, Any]) -> dict[str, int]:
    opts = config["streaming"]
    # Never allocate a host worker per domain. Native reservations live outside this admission gate.
    window = opts["ready_bytes"]
    return {
        "raw": window,
        "device": window,
        "probes": window,
        "object_store": window + min(window, opts["writer_bytes"]),
        "serialized_inputs": window,
        "returned": min(window, opts["writer_bytes"]),
        "pinned_returns": min(window, opts["writer_bytes"]) if opts["copy_buffers"] else 0,
        "output_flags": opts["gpu_workers"] * opts["max_rows"],
        "pinned": opts["gpu_workers"]
        * opts["copy_buffers"]
        * max(
            p["decontamination"]["gpu"]["batch_bytes"] + 8 * (opts["max_rows"] + 1)
            for p in config["resolved_domain_plan"]["policies"].values()
        ),
        "reader_prefetch": opts["reader_workers"]
        * opts["prefetch_depth"]
        * min(window, config["execution"]["batch_decoded_bytes"]),
        "signature_buffers": min(opts["minhash_bytes"], opts["writer_bytes"]) * opts["reducer_workers"],
        "sql": opts["reducer_memory_bytes"] * opts["reducer_workers"],
        "cache": opts["memory_bytes"],
        "writer": opts["writer_bytes"],
    }


def host_ceiling(settings: dict[str, Any], *, check_host: bool = True) -> int:
    ceiling = settings["host_budget_bytes"]
    memory = Path("/sys/fs/cgroup/memory.max")
    if check_host and memory.is_file() and (value := memory.read_text().strip()).isdigit():
        ceiling = min(ceiling, int(value))
    return ceiling


def product_reducer_budget(config: dict[str, Any], *, check_host: bool) -> tuple[dict[str, Any], list[str]]:
    settings = config["streaming"]
    slots = settings["reducer_workers"]
    memory = settings["reducer_memory_bytes"]
    spill = settings["reducer_spill_bytes"]
    guard = settings["free_reserve_bytes"]
    windows = host_windows(config)
    ceiling = host_ceiling(settings, check_host=check_host)
    admitted = sum(windows.values())

    # Ledger places DuckDB's per-connection temporary directory under tracking_root/runs.
    scratch = (Path(config["tracking_root"]) / "runs").resolve()
    parent = scratch
    while not parent.exists():
        parent = parent.parent
    available = shutil.disk_usage(parent).free if check_host else None
    required = slots * spill + guard
    errors = []
    if admitted > ceiling:
        errors.append(
            f"Product host windows require {admitted} bytes, including {windows['sql']} bytes "
            f"for {slots} DuckDB reducers, but the host budget is {ceiling} bytes. "
            "Adjust streaming.reducer_workers, reducer_memory_bytes or host_budget_bytes."
        )
    if available is not None and required > available:
        errors.append(
            f"Product DuckDB spill at {scratch} requires {required} bytes of free space "
            f"for {slots} reducers and the scratch reserve, but {available} bytes are available. "
            "Adjust streaming.reducer_workers or reducer_spill_bytes, or use a larger tracking filesystem."
        )
    return {
        "driver_reducer_slots": slots,
        "memory_bytes_per_connection": memory,
        "spill_bytes_per_connection": spill,
        "driver_reducer_memory_bytes": windows["sql"],
        "driver_reducer_spill_bytes": slots * spill,
        "driver_host_windows_bytes": admitted,
        "effective_driver_host_budget_bytes": ceiling,
        "scratch_root": str(scratch),
        "scratch_free_bytes": available,
        "scratch_required_bytes": required,
        "scratch_reserve_bytes": guard,
        "scope": "driver reducer slots; Ray workers use the same per-connection bounds",
    }, errors
