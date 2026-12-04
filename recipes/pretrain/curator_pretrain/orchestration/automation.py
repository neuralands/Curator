# SPDX-License-Identifier: Apache-2.0
"""Versioned coordinator controls, separate from NeMo worker resources."""

from __future__ import annotations

import math

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.registry.stage_parameters import load_stage_parameters

KEYS = frozenset(
    {
        "cache_mode",
        "claim_wait_timeout_s",
        "poll_interval_s",
        "heartbeat_interval_s",
        "max_attempts",
        "retry_initial_s",
        "retry_max_s",
        "max_ready_nodes",
    }
)
MAX_COORDINATOR_LIMIT = 64


def validate_automation(settings: dict) -> dict:
    if (
        not isinstance(settings, dict)
        or set(settings) != KEYS
        or settings.get("cache_mode") not in {"verified", "refresh", "off"}
    ):
        msg = "automation requires complete coordinator controls and verified/refresh/off cache mode"
        raise ContractError(msg)
    for key in KEYS - {"cache_mode", "max_attempts", "max_ready_nodes"}:
        value = settings[key]
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value < 0
            or (key != "claim_wait_timeout_s" and value == 0)
        ):
            msg = f"automation.{key} must be a finite number of seconds in its declared range"
            raise ContractError(msg)
    if (
        any(
            type(settings[key]) is not int or not 1 <= settings[key] <= MAX_COORDINATOR_LIMIT
            for key in ("max_attempts", "max_ready_nodes")
        )
        or settings["retry_max_s"] < settings["retry_initial_s"]
    ):
        msg = (
            "Coordinator attempts/ready nodes must be integers from 1 to 64 and retry_max_s must cover retry_initial_s"
        )
        raise ContractError(msg)
    return dict(settings)


def automation_settings(config: dict) -> dict:
    defaults = load_stage_parameters()["parameters"]["automation"]
    value = config.get("automation", {})
    if not isinstance(value, dict):
        msg = "automation must be an object"
        raise ContractError(msg)
    return validate_automation({**defaults, **value})
