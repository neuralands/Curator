# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
from pathlib import Path

from curator_pretrain.core.contracts import ContractError

VERSION = "logical-l1-v1"
V2 = "logical-l1-v2"
ZERO = dict.fromkeys(("l1_body_read_bytes", "l1_body_write_bytes", "l1_labels_read_bytes", "l1_labels_write_bytes"), 0)


def resolve(config):
    execution = config.setdefault("execution", {})
    if not isinstance(execution, dict):
        raise ContractError("Expected execution settings")
    scheduler = execution.pop("scheduler", "streaming" if "streaming" in config else "legacy")
    if scheduler == "legacy" and "streaming" not in config:
        return
    if scheduler != "streaming":
        raise ContractError("Use legacy without streaming settings, or streaming with the logical L1 contract")
    supplied = config.get("streaming", {})
    if "dedup_id_mode" in execution:
        mode = execution.pop("dedup_id_mode")
        if not isinstance(supplied, dict) or supplied.get("dedup_id_mode", mode) != mode:
            raise ContractError("Conflicting dedup_id_mode")
        supplied["dedup_id_mode"] = mode
    defaults = json.loads((Path(__file__).parents[1] / "resources/configs/execution/streaming.json").read_text())
    if not isinstance(supplied, dict) or supplied.keys() - defaults.keys():
        raise ContractError("Unknown streaming execution settings")
    settings = defaults | supplied
    for key, value in defaults.items():
        if isinstance(value, int) and (type(settings[key]) is not int or settings[key] < (0 if key in {"coalesce_ms", "first_decon_max_bypass_batches", "spill_bytes", "copy_buffers", "span_window_bytes"} else 1)):
            raise ContractError(f"Invalid integer bound for streaming.{key}")
        if isinstance(value, float) and type(settings[key]) not in (int, float):
            raise ContractError(f"Expected fraction for streaming.{key}")
    if (settings["df_key_algorithm"] not in {"nemo_md5", "sha256"}
            or settings["material_dispatch"] not in {"direct", "registered"}
            or settings["df_reduction"] not in {"incremental", "batch"}
            or settings["registration"] not in {"background", "inline"} or settings["fan_in"] < 2
            or settings["contract"] != (V2 if config.get("pipeline_mode") else VERSION) or settings["dedup_id_mode"] not in {"shadow", "partitioned", "legacy"}
            or settings["audit_mode"] not in {"inline", "deferred", "off"}
            or not 0 < settings["gpu_low"] < settings["gpu_high"] < 1
            or not 0 < settings["object_store_fraction"] < 1
            or settings["first_decon_max_bypass_batches"] > 1):
        raise ContractError("Invalid streaming contract, ID mode, optional audit or memory watermarks")
    if settings["ray_cpus"] <= settings["gpu_workers"]:
        raise ContractError("Reserve host capacity in addition to the GPU worker CPUs")
    if not isinstance(config.get("domain_routing", {}), dict) or not isinstance(config.get("automation", {}), dict):
        raise ContractError("Logical L1 needs object-valued routing and automation")
    config["streaming"] = settings
    routing = config.setdefault("domain_routing", {})
    for name, value in (("decision_order", "independent"), ("fuzzy_scope", "global" if config.get("pipeline_mode")=="product" else "domain")):
        if routing.setdefault(name, value) != value:
            raise ContractError(f"Logical L1 requires {name}={value}")
    if not config.get("pipeline_mode"):
        import warnings
        warnings.warn("Compatibility graph logical-l1-v1. Copy configs/pipelines/product.json or domain_test.json to migrate.", FutureWarning,stacklevel=2)
    if config.get("pipeline_mode")!="test" and "evaluation" not in config:
        raise ContractError("Logical L1 requires domain Eval bindings")
    config.setdefault("automation", {}).setdefault("input_verification", "run")
