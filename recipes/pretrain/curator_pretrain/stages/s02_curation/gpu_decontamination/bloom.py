# SPDX-License-Identifier: MIT
# Bloom protocol adapted from lib/dupekit/rust/src/bloom.rs at Marin e19b2990.
# Copyright (c) 2023-2025 Kenan Hanke
# Copyright (c) 2023-2025 Zachary Dremann
# Copyright (c) 2023 Rory McNamara
# Copyright (c) 2024 Dan Lenski
# See NOTICE.md for the complete upstream license.
"""Marin Bloom payloads, with device-resident atomic construction and queries."""

from __future__ import annotations

import math
import struct
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import cupy as cp

from curator_pretrain.core.contracts import ContractError


def dimensions(capacity: int, probability: float) -> tuple[int, int]:
    if (
        type(capacity) is not int
        or not 0 < capacity < 2**64
        or not isinstance(probability, (int, float))
        or not 0 < probability < 1
    ):
        msg = "Invalid Bloom capacity or probability"
        raise ContractError(msg)
    bits = -capacity * math.log(probability) / math.log(2) ** 2
    if not math.isfinite(bits) or bits >= 2**64:
        msg = "Bloom size exceeds the supported uint64 protocol"
        raise ContractError(msg)
    byte_count = (int(bits) + 7) // 8
    k = int((bits / capacity) * math.log(2))
    if not byte_count or not k:
        msg = "CUDA Bloom requires at least one byte and one probe"
        raise ContractError(msg)
    return k, byte_count


class DeviceBloom:
    def __init__(self, k: int, payload: bytes) -> None:
        import cupy as cp
        import numpy as np

        if type(k) is not int or not 1 <= k < 2**64 or not payload:
            msg = "Unsupported Bloom dimensions"
            raise ContractError(msg)
        self.k, self.byte_count = k, len(payload)
        padded = payload + bytes((-len(payload)) % 4)
        self.words = cp.asarray(np.frombuffer(padded, dtype="<u4"))

    @classmethod
    def create(cls, capacity: int, probability: float) -> DeviceBloom:
        k, length = dimensions(capacity, probability)
        return cls(k, bytes(length))

    @classmethod
    def from_bytes(cls, payload: bytes) -> DeviceBloom:
        if len(payload) <= struct.calcsize("<Q"):
            msg = "Truncated Marin Bloom payload"
            raise ContractError(msg)
        return cls(struct.unpack_from("<Q", payload)[0], payload[8:])

    def to_bytes(self) -> bytes:
        import cupy as cp

        return (
            struct.pack("<Q", self.k) + cp.asnumpy(self.words).astype("<u4", copy=False).tobytes()[: self.byte_count]
        )

    def _run(self, hashes: cp.ndarray, *, insert: bool) -> cp.ndarray:
        import cupy as cp
        import numpy as np

        from curator_pretrain.stages.s02_curation.gpu_decontamination.kernels import module

        values = cp.asarray(hashes, dtype=cp.uint64)
        result = cp.empty(len(values), dtype=cp.uint8)
        if len(values):
            module().get_function("bloom_batch")(
                ((len(values) + 255) // 256,),
                (256,),
                (
                    values,
                    np.int64(len(values)),
                    self.words,
                    np.uint64(self.byte_count * 8),
                    np.uint64(self.k),
                    np.int32(insert),
                    result,
                ),
            )
        return result.astype(cp.bool_)

    def add(self, hashes: cp.ndarray) -> None:
        self._run(hashes, insert=True)

    def contains(self, hashes: cp.ndarray) -> cp.ndarray:
        return self._run(hashes, insert=False)
