# SPDX-License-Identifier: Apache-2.0
"""Engineering budgets for partitioned execution, separate from Marin policy."""

from __future__ import annotations

from typing import Any

from curator_pretrain.core.contracts import ContractError

DEFAULTS = {
    "data_mode": "bounded",
    "source_local_selection": "separate",
    "minhash_input_mode": "native",
    "minhash_batch_bytes": 0,
    "native_shuffle_pool_bytes": 0,
    "minhash_tasks_per_call": 1,
    "batch_decoded_bytes": 67108864,
    "sort_buffer_bytes": 67108864,
    "sort_merge_fan_in": 16,
    "spill_quota_bytes": 68719476736,
    "task_window": 64,
    "raw_task_bytes": 67108864,
    "compact_work_bytes": 33554432,
    "compact_gpu_work_bytes": 0,
    "preflight_sample_records_per_file": 128,
}
MIN_MERGE_FAN_IN, MAX_MERGE_FAN_IN, MAX_TASK_WINDOW = 2, 128, 4096


def partitioned_settings(execution: dict[str, Any]) -> dict[str, Any]:
    values = {key: execution.get(key, default) for key, default in DEFAULTS.items()}
    if values["data_mode"] not in {"bounded", "partitioned"}:
        msg = "execution.data_mode must be bounded or partitioned"
        raise ContractError(msg)
    if values["source_local_selection"] not in {"separate", "fused"}:
        raise ContractError("execution.source_local_selection must be separate or fused")
    if values["minhash_input_mode"] not in {"native", "staged", "prefetch"}:
        raise ContractError("execution.minhash_input_mode must be native, staged or prefetch")
    for key, value in values.items():
        if key in {"data_mode", "source_local_selection", "minhash_input_mode"}:
            continue
        minimum = (
            0
            if key
            in {
                "raw_task_bytes",
                "compact_work_bytes",
                "compact_gpu_work_bytes",
                "minhash_batch_bytes",
                "native_shuffle_pool_bytes",
            }
            else 1
        )
        if type(value) is not int or value < minimum:
            msg = f"execution.{key} must be an integer >= {minimum}"
            raise ContractError(msg)
    if (
        not MIN_MERGE_FAN_IN <= values["sort_merge_fan_in"] <= MAX_MERGE_FAN_IN
        or values["task_window"] > MAX_TASK_WINDOW
    ):
        msg = "sort_merge_fan_in must be 2..128 and task_window must be at most 4096"
        raise ContractError(msg)
    if values["native_shuffle_pool_bytes"] % 256:
        raise ContractError("execution.native_shuffle_pool_bytes must be zero or a multiple of 256 bytes")
    if values["minhash_input_mode"] == "native" and (
        values["minhash_batch_bytes"] or values["minhash_tasks_per_call"] != 1
    ):
        raise ContractError("MinHash host staging must be selected when changing its worker batching")
    if values["minhash_batch_bytes"] > values["batch_decoded_bytes"]:
        raise ContractError("MinHash task batching exceeds the decoded-byte budget")
    if values["minhash_tasks_per_call"] > MAX_TASK_WINDOW:
        raise ContractError("MinHash tasks per call exceeds the maximum task window")
    return values
