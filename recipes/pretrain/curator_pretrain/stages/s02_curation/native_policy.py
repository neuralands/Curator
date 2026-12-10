# SPDX-License-Identifier: Apache-2.0
"""NeMo fuzzy parameters, independent of the legacy Marin CPU oracle."""

from __future__ import annotations

from dataclasses import dataclass

from curator_pretrain.core.contracts import ContractError


@dataclass(frozen=True)
class NativeMinHashParams:
    char_ngrams: int = 24
    num_bands: int = 20
    minhashes_per_band: int = 13
    seed: int = 42
    use_64_bit_hash: bool = False
    normalize_text: bool = False
    bands_per_iteration: int = 5

    def __post_init__(self) -> None:
        for name in ("char_ngrams", "num_bands", "minhashes_per_band", "bands_per_iteration"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                msg = f"{name} must be a positive integer"
                raise ContractError(msg)
        if type(self.seed) is not int or not 0 <= self.seed < 2**32:
            msg = "seed must be an unsigned 32-bit integer"
            raise ContractError(msg)
        if type(self.use_64_bit_hash) is not bool or type(self.normalize_text) is not bool:
            msg = "Native hash width and normalization switches must be booleans"
            raise ContractError(msg)
        if self.bands_per_iteration > self.num_bands:
            msg = "bands_per_iteration cannot exceed num_bands"
            raise ContractError(msg)

    @property
    def num_perms(self) -> int:
        return self.num_bands * self.minhashes_per_band
