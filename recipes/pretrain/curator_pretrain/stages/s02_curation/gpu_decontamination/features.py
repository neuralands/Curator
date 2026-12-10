# SPDX-License-Identifier: Apache-2.0
"""GPU token spans and bounded feature blocks; no normalized string expansion."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa

if TYPE_CHECKING:
    from collections.abc import Iterator

    import cudf

    from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s02_curation.gpu_decontamination.kernels import device_unicode, module


class DeviceFeatures:
    def __init__(self, texts: pa.ChunkedArray | pa.Array, settings: GPUSettings) -> None:
        import cupy as cp
        import numpy as np

        array = texts.combine_chunks() if isinstance(texts, pa.ChunkedArray) else texts
        array = array.cast(pa.large_string())
        if array.null_count:
            msg = "GPU decontamination requires non-null normalized text"
            raise ContractError(msg)
        self.settings, self.records = settings, len(array)
        raw_offsets = np.frombuffer(array.buffers()[1], dtype="int64")[array.offset : array.offset + len(array) + 1]
        first, last = int(raw_offsets[0]), int(raw_offsets[-1])
        if last - first > settings.batch_bytes:
            msg = "GPU text batch exceeds byte budget; split batches without truncating records"
            raise ContractError(msg)
        raw = (
            np.frombuffer(array.buffers()[2], dtype="uint8")[first:last]
            if last > first
            else np.zeros(0, dtype="uint8")
        )
        self.data = cp.asarray(raw)
        self.offsets = cp.asarray(raw_offsets - first)
        self.tc, self.pc = (cp.zeros(self.records, dtype=cp.int64) for _ in range(2))
        self.to = self.po = cp.zeros(self.records + 1, dtype=cp.int64)
        self.starts = self.ends = self.pf = self.pe = self.pd = cp.zeros(0, dtype=cp.int64)
        self.alpha = cp.zeros(0, dtype=cp.uint8)
        if not self.records:
            self.paragraphs, self.total = 0, 0
            return
        alpha, space = device_unicode()

        def tokenize(fill: bool) -> None:
            module().get_function("tokenize")(
                ((self.records + 127) // 128,),
                (128,),
                (
                    self.data,
                    self.offsets,
                    np.int64(self.records),
                    alpha,
                    np.int64(len(alpha)),
                    space,
                    np.int64(len(space)),
                    np.int32(fill),
                    self.tc,
                    self.pc,
                    self.to,
                    self.po,
                    self.starts,
                    self.ends,
                    self.alpha,
                    self.pf,
                    self.pe,
                    self.pd,
                ),
            )

        tokenize(False)
        self.to = cp.concatenate((cp.zeros(1, dtype=cp.int64), cp.cumsum(self.tc)))
        self.po = cp.concatenate((cp.zeros(1, dtype=cp.int64), cp.cumsum(self.pc)))
        tokens, self.paragraphs = int(self.to[-1].get()), int(self.po[-1].get())
        self.starts, self.ends = (cp.empty(tokens, dtype=cp.int64) for _ in range(2))
        self.alpha = cp.empty(tokens, dtype=cp.uint8)
        self.pf, self.pe, self.pd = (cp.empty(self.paragraphs, dtype=cp.int64) for _ in range(3))
        tokenize(True)
        self.ng = cp.zeros(self.records, dtype=cp.uint64)
        counts = cp.zeros(self.paragraphs + self.records, dtype=cp.int64)
        if self.paragraphs:
            module().get_function("paragraph_plan")(
                ((self.paragraphs + 127) // 128,),
                (128,),
                (np.int64(self.paragraphs), np.int32(13), self.pf, self.pe, self.pd, self.alpha, counts, self.ng),
            )
        module().get_function("record_plan")(
            ((self.records + 127) // 128,),
            (128,),
            (np.int64(self.records), np.int64(self.paragraphs), np.int32(13), self.tc, self.ng, counts),
        )
        self.feature_offsets = cp.concatenate((cp.zeros(1, dtype=cp.int64), cp.cumsum(counts)))
        self.total = int(self.feature_offsets[-1].get())
        if self.total > settings.max_batch_features:
            msg = "GPU feature expansion exceeds batch budget; lower the text batch, never truncate"
            raise ContractError(msg)

    def blocks(self, *, index_mode: bool) -> Iterator[cudf.DataFrame]:
        import cudf
        import cupy as cp
        import numpy as np

        for base in range(0, self.total, self.settings.feature_chunk_rows):
            size = min(self.settings.feature_chunk_rows, self.total - base)
            hashes = cp.empty(size, dtype=cp.uint64)
            records, groups = (cp.empty(size, dtype=cp.int64) for _ in range(2))
            fallback, ngram, valid = (cp.empty(size, dtype=cp.uint8) for _ in range(3))
            module().get_function("features")(
                ((size + 127) // 128,),
                (128,),
                (
                    self.data,
                    self.starts,
                    self.ends,
                    self.alpha,
                    self.to,
                    self.tc,
                    self.pf,
                    self.pe,
                    self.pd,
                    self.feature_offsets,
                    np.int64(self.paragraphs + self.records),
                    np.int64(self.paragraphs),
                    self.ng,
                    np.int32(13),
                    np.int64(base),
                    np.int64(size),
                    np.int32(index_mode),
                    hashes,
                    records,
                    groups,
                    fallback,
                    ngram,
                    valid,
                ),
            )
            frame = cudf.DataFrame(
                {
                    "hash": hashes,
                    "record": records,
                    "group": groups,
                    "fallback": fallback.astype(cp.bool_),
                    "ngram": ngram.astype(cp.bool_),
                }
            )
            yield frame[valid.astype(cp.bool_)]
