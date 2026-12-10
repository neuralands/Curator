# SPDX-License-Identifier: Apache-2.0
"""CLIMB-style initial proposals with explicit token-inventory constraints."""

from __future__ import annotations

import sys
from dataclasses import dataclass

import numpy as np

from curator_pretrain.core.contracts import ContractError

DOMAIN_COUNT = 20


@dataclass(frozen=True)
class DomainInventory:
    domain_ids: tuple[str, ...]
    qwen_tokens: tuple[int, ...]
    pool_artifact_id: str
    domain_mapping_artifact_id: str
    tokenizer_id: str
    tokenizer_revision: str

    def __post_init__(self) -> None:
        if (
            len(self.domain_ids) != DOMAIN_COUNT
            or len(set(self.domain_ids)) != DOMAIN_COUNT
            or len(self.qwen_tokens) != DOMAIN_COUNT
        ):
            msg = "A production domain inventory must contain exactly twenty distinct semantic domains"
            raise ContractError(msg)
        if any(not isinstance(value, int) or isinstance(value, bool) or value <= 0 for value in self.qwen_tokens):
            msg = "Each domain needs a positive real Qwen token inventory"
            raise ContractError(msg)
        if not all(
            (self.pool_artifact_id, self.domain_mapping_artifact_id, self.tokenizer_id, self.tokenizer_revision)
        ):
            msg = "Inventory references and tokenizer revision must be fixed"
            raise ContractError(msg)


def check_weights(
    weights: list[float], inventory: DomainInventory, budget: int, maximum_exposure: float
) -> list[float]:
    values = np.asarray(weights, dtype=float)
    if (
        not isinstance(budget, int)
        or isinstance(budget, bool)
        or budget <= 0
        or not np.isfinite(maximum_exposure)
        or maximum_exposure <= 0
        or values.shape != (DOMAIN_COUNT,)
        or not np.isfinite(values).all()
    ):
        msg = "Invalid mixture shape, budget or exposure limit"
        raise ContractError(msg)
    if (values < 0).any() or not np.isclose(values.sum(), 1.0, atol=1e-8, rtol=0):
        msg = "Mixture token weights must be nonnegative and sum to one"
        raise ContractError(msg)
    exposure = values * budget / np.asarray(inventory.qwen_tokens)
    if (exposure > maximum_exposure + 1e-10).any():
        msg = "Mixture exceeds a domain's token exposure allowance"
        raise ContractError(msg)
    return exposure.tolist()


def initial_mixtures(  # noqa: PLR0913
    inventory: DomainInventory,
    budget: int,
    count: int,
    *,
    seed: int = 42,
    temperature: float = 0.5,
    strengths: tuple[float, float] = (0.1, 5.0),
    maximum_exposure: float = 4.0,
) -> list[list[float]]:
    if (
        not isinstance(count, int)
        or count < 1
        or not np.isfinite([temperature, *strengths]).all()
        or temperature <= 0
        or strengths[0] <= 0
        or strengths[1] < strengths[0]
    ):
        msg = "Invalid CLIMB proposal parameters"
        raise ContractError(msg)
    prior = np.asarray(inventory.qwen_tokens, dtype=float) ** temperature
    prior /= prior.sum()
    rng = np.random.default_rng(seed)
    candidates, identities = [], set()
    for _ in range(count * 1000):
        strength = float(np.exp(rng.uniform(np.log(strengths[0]), np.log(strengths[1]))))
        weights = rng.dirichlet(prior * strength).tolist()
        try:
            check_weights(weights, inventory, budget, maximum_exposure)
        except ContractError:
            continue
        identity = tuple(round(value, 8) for value in weights)
        if identity in identities:
            continue
        identities.add(identity)
        candidates.append(weights)
        if len(candidates) == count:
            return candidates
    msg = "Not enough feasible distinct mixtures; review budget, prior and exposure limits"
    raise ContractError(msg)


# Old plugin imports resolve to this implementation without an eager package import.
sys.modules[__name__.replace(".s03_data_mix.", ".s04_data_mix.")] = sys.modules[__name__]
sys.modules[__name__.replace(".s04_data_mix.", ".s03_data_mix.")] = sys.modules[__name__]
