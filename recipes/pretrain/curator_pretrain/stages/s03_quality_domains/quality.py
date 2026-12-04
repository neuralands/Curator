# SPDX-License-Identifier: Apache-2.0
"""Qwen-token-weighted percentile math; model inference is a separate adapter."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from curator_pretrain.core.contracts import ContractError

PERCENT_SCALE = 100


@dataclass(frozen=True)
class PercentilePolicy:
    thresholds: tuple[float, ...]
    percentiles: tuple[float, ...]
    reference_artifact_id: str
    scoring_profile_sha256: str
    tokenizer_id: str
    tokenizer_revision: str
    tie_policy: str = "upper"

    def __post_init__(self) -> None:
        if not all(
            (self.reference_artifact_id, self.scoring_profile_sha256, self.tokenizer_id, self.tokenizer_revision)
        ):
            msg = "Quality thresholds need a fixed reference, scorer and tokenizer revision"
            raise ContractError(msg)
        if len(self.thresholds) != len(self.percentiles) or self.tie_policy != "upper":
            msg = "Invalid percentile policy"
            raise ContractError(msg)
        if any(not np.isfinite(value) or value <= 0 or value >= PERCENT_SCALE for value in self.percentiles) or list(
            self.percentiles
        ) != sorted(set(self.percentiles)):
            msg = "Policy percentiles must be finite, unique and increasing inside (0,100)"
            raise ContractError(msg)
        if any(not np.isfinite(v) for v in self.thresholds) or list(self.thresholds) != sorted(self.thresholds):
            msg = "Thresholds must be finite and nondecreasing"
            raise ContractError(msg)


def fit_percentiles(
    scores: list[float], qwen_token_counts: list[int], percentiles: tuple[float, ...]
) -> tuple[float, ...]:
    values = np.asarray(scores, dtype=float)
    weights = np.asarray(qwen_token_counts, dtype=float)
    if values.ndim != 1 or values.size == 0 or values.shape != weights.shape:
        msg = "Scores and real Qwen token counts must be non-empty aligned vectors"
        raise ContractError(msg)
    if any(not isinstance(value, (int, np.integer)) or isinstance(value, bool) for value in qwen_token_counts):
        msg = "Qwen token counts must be integers"
        raise ContractError(msg)
    if not np.isfinite(values).all() or not np.isfinite(weights).all() or (weights <= 0).any():
        msg = "Scores must be finite and token counts must be positive"
        raise ContractError(msg)
    if any(not np.isfinite(v) or v <= 0 or v >= PERCENT_SCALE for v in percentiles) or list(percentiles) != sorted(
        set(percentiles)
    ):
        msg = "Percentiles must be unique, increasing and inside (0,100)"
        raise ContractError(msg)
    order = np.argsort(values, kind="stable")
    cumulative = np.cumsum(weights[order])
    positions = np.searchsorted(cumulative, np.asarray(percentiles) / 100 * cumulative[-1], side="left")
    return tuple(float(v) for v in values[order][positions])


def assign_buckets(scores: list[float], policy: PercentilePolicy) -> list[int]:
    values = np.asarray(scores, dtype=float)
    if values.ndim != 1 or not np.isfinite(values).all():
        msg = "A missing or non-finite score cannot silently enter a quality bucket"
        raise ContractError(msg)
    return np.searchsorted(policy.thresholds, values, side="right").tolist()


def ensemble_max_buckets(buckets: list[list[int]]) -> list[int]:
    if not buckets or len({len(column) for column in buckets}) != 1:
        msg = "Ensemble columns must be non-empty aligned lists"
        raise ContractError(msg)
    if any(
        not isinstance(value, (int, np.integer)) or isinstance(value, bool) or value < 0
        for column in buckets
        for value in column
    ):
        msg = "Quality bucket IDs must be nonnegative integers"
        raise ContractError(msg)
    return np.max(np.asarray(buckets), axis=0).tolist()
