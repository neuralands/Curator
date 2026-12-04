# SPDX-License-Identifier: Apache-2.0
"""Engineering budgets for partitioned execution, separate from Marin policy."""

from __future__ import annotations

from typing import Any

from curator_pretrain.core.contracts import ContractError

DEFAULTS = {
    "data_mode": "bounded",
    "batch_decoded_bytes": 67108864,
    "sort_buffer_bytes": 67108864,
    "sort_merge_fan_in": 16,
    "spill_quota_bytes": 68719476736,
    "task_window": 64,
    "preflight_sample_records_per_file": 128,
}
MIN_MERGE_FAN_IN, MAX_MERGE_FAN_IN, MAX_TASK_WINDOW = 2, 128, 4096


def partitioned_settings(execution: dict[str, Any]) -> dict[str, Any]:
    values = {key: execution.get(key, default) for key, default in DEFAULTS.items()}
    if values["data_mode"] not in {"bounded", "partitioned"}:
        msg = "execution.data_mode must be bounded or partitioned"
        raise ContractError(msg)
    if any(type(value) is not int or value < 1 for key, value in values.items() if key != "data_mode"):
        msg = "Partitioned engineering controls must be positive integer bytes/counts"
        raise ContractError(msg)
    if (
        not MIN_MERGE_FAN_IN <= values["sort_merge_fan_in"] <= MAX_MERGE_FAN_IN
        or values["task_window"] > MAX_TASK_WINDOW
    ):
        msg = "sort_merge_fan_in must be 2..128 and task_window must be at most 4096"
        raise ContractError(msg)
    return values
