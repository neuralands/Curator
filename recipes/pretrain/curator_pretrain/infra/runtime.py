# SPDX-License-Identifier: Apache-2.0
"""Small compatibility controls for the pinned native Ray/Xenna executor."""

from __future__ import annotations

import os
from typing import Any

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
