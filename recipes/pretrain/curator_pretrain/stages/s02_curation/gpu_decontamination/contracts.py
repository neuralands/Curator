# SPDX-License-Identifier: Apache-2.0
"""Supported backend policies and bounded CUDA execution settings."""

from __future__ import annotations

import math
from dataclasses import dataclass

from curator_pretrain.core.contracts import ContractError

BASELINE_NGRAM = 13


@dataclass(frozen=True)
class GPUSettings:
    batch_bytes: int
    feature_chunk_rows: int
    max_batch_features: int
    max_evidence_hashes: int
    worker_cpus: float
    rmm_pool_bytes: int | None
    shuffle_partitions: int | None
    df_reader_rows: int = 1024
    mark_reduction: str = "source"
    df_reduction: str = "linear"

    def __post_init__(self) -> None:
        for name in (
            "batch_bytes",
            "feature_chunk_rows",
            "max_batch_features",
            "max_evidence_hashes",
            "df_reader_rows",
        ):
            if type(getattr(self, name)) is not int or getattr(self, name) < 1:
                msg = f"gpu.{name} must be a positive integer"
                raise ContractError(msg)
        if self.mark_reduction not in {"source", "mixed", "bloom_first"} or self.df_reduction not in {
            "linear",
            "tree",
        }:
            msg = "mark_reduction accepts source/mixed/bloom_first and df_reduction accepts linear/tree"
            raise ContractError(msg)
        if self.feature_chunk_rows > self.max_batch_features:
            msg = "Feature chunk limit cannot exceed the complete batch feature limit"
            raise ContractError(msg)
        if (
            isinstance(self.worker_cpus, bool)
            or not isinstance(self.worker_cpus, (int, float))
            or not math.isfinite(self.worker_cpus)
            or self.worker_cpus <= 0
        ):
            msg = "gpu.worker_cpus must be finite and positive"
            raise ContractError(msg)
        for name in ("rmm_pool_bytes", "shuffle_partitions"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 1):
                msg = f"gpu.{name} must be null or a positive integer"
                raise ContractError(msg)


def validate_backend(policy: dict) -> None:
    if policy.get("backend", "cpu") not in {"cpu", "cuda"}:
        msg = "Decontamination backend must be cpu or cuda; automatic fallback is not supported"
        raise ContractError(msg)
    if "gpu" in policy:
        GPUSettings(**policy["gpu"])
    if policy.get("backend") == "cuda":
        if "gpu" not in policy:
            msg = "CUDA decontamination needs explicit engineering settings"
            raise ContractError(msg)
        if (
            policy["mode"] != "word_ngram"
            or policy["ngram_length"] != BASELINE_NGRAM
            or policy["stride"] != 0
            or policy["paragraph_delimiter"] != "\n\n"
        ):
            msg = "CUDA v1 supports word n=13, stride=0 and the double-newline delimiter only"
            raise ContractError(msg)
