# SPDX-License-Identifier: Apache-2.0
"""Versioned coordinator controls, separate from NeMo worker resources."""

from __future__ import annotations

import math

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.registry.stage_parameters import load_stage_parameters

KEYS = frozenset(
    {
        "cache_mode",
        "input_verification",
        "gpu_eval_material",
        "parallel_domain_views",
        "reuse_df_driver",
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
    if isinstance(settings, dict):
        settings = {
            "input_verification": "operation",
            "gpu_eval_material": "separate",
            "parallel_domain_views": False,
            "reuse_df_driver": False,
            **settings,
        }
    if (
        not isinstance(settings, dict)
        or set(settings) != KEYS
        or type(settings.get("reuse_df_driver")) is not bool
        or type(settings.get("parallel_domain_views")) is not bool
        or settings.get("gpu_eval_material") not in {"separate", "same_run"}
        or settings.get("input_verification") not in {"call", "operation", "run"}
        or settings.get("cache_mode") not in {"verified", "refresh", "off"}
    ):
        msg = "Invalid coordinator controls, cache mode or input verification scope"
        raise ContractError(msg)
    for key in KEYS - {
        "cache_mode",
        "gpu_eval_material",
        "input_verification",
        "parallel_domain_views",
        "reuse_df_driver",
        "max_attempts",
        "max_ready_nodes",
    }:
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
