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


class FeatureBudgetError(ContractError):
    """The complete batch is too large. Only a record boundary is a legal split."""


class DeviceFeatures:
    def __init__(self, texts: pa.ChunkedArray | pa.Array, settings: GPUSettings, *, upload=None, span_window=0) -> None:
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
        if upload is None:
            self.data = cp.asarray(raw)
            self.offsets = cp.asarray(raw_offsets - first)
        else:
            self.data, self.offsets = upload(raw, raw_offsets - first)
        self.tc, self.pc = (cp.zeros(self.records, dtype=cp.int64) for _ in range(2))
        self.to = self.po = cp.zeros(self.records + 1, dtype=cp.int64)
        self.starts = self.ends = self.pf = self.pe = self.pd = cp.zeros(0, dtype=cp.int64)
        self.alpha = cp.zeros(0, dtype=cp.uint8)
        if not self.records:
            self.paragraphs, self.total = 0, 0
            return
        self._find_spans(span_window)
        self.paragraphs = len(self.pf)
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
            raise FeatureBudgetError(msg)

    def _find_spans(self, span_window) -> None:
        import cupy as cp
        import numpy as np

        size = self.data.size
        if not size:
            self.pf = self.pe = self.pd = self.starts = self.ends = cp.empty(0, dtype=cp.int64)
            self.alpha = cp.empty(0, dtype=cp.uint8)
            return
        alpha, space = device_unicode()
        flags = cp.empty(size, dtype=cp.uint8)
        threads = 256
        grid = ((size + threads - 1) // threads,)
        module().get_function("classify_bytes")(
            grid,
            (threads,),
            (self.data, np.int64(size), alpha, np.int64(len(alpha)), space, np.int64(len(space)), flags),
        )
        module().get_function("document_edges")(
            ((self.records + threads - 1) // threads,),
            (threads,),
            (self.offsets, np.int64(self.records), flags),
        )
        if span_window and size > span_window:
            # Retain document offsets and global token positions across all windows. The
            # feature planner below sees the entirety of each paragraph and DF document.
            starts, ends, paragraphs = [], [], []
            boundary = cp.empty(span_window, dtype=cp.uint8)
            for base in range(0, size, span_window):
                count = min(span_window, size - base)
                module().get_function("boundary_window")(
                    ((count + threads - 1) // threads,), (threads,),
                    (self.data, flags, np.int64(base), np.int64(count), boundary),
                )
                starts.append(cp.flatnonzero(boundary[:count] & 1) + base)
                ends.append(cp.flatnonzero(boundary[:count] & 2) + base + 1)
                paragraphs.append(cp.flatnonzero(boundary[:count] & 4) + base)
            del boundary
            self.starts = cp.concatenate(starts)
            del starts
            self.ends = cp.concatenate(ends)
            del ends
            paragraph_starts = cp.concatenate(paragraphs)
            del paragraphs
            if len(self.starts) != len(self.ends):
                raise ContractError("Windowed token boundary count changed")
            self.alpha = cp.empty(len(self.starts), dtype=cp.uint8)
            if len(self.starts):
                module().get_function("token_has_letter")(
                    ((len(self.starts) + 7) // 8,), (threads,),
                    (flags, self.starts, self.ends, np.int64(len(self.starts)), self.alpha),
                )
        else:
            boundary = cp.empty_like(flags)
            module().get_function("boundaries")(grid, (threads,), (self.data, flags, np.int64(size), boundary))
            self.starts = cp.flatnonzero(boundary & 1)
            self.ends = cp.flatnonzero(boundary & 2) + 1
            paragraph_starts = cp.flatnonzero(boundary & 4)
            del boundary
            # Unsigned prefix differences stay exact for any individual token <4 GiB.
            letters = cp.cumsum((flags & 2) != 0, dtype=cp.uint64 if size >= 2**32 else cp.uint32)
            before = letters[self.starts] - ((flags[self.starts] & 2) != 0)
            self.alpha = (letters[self.ends - 1] != before).astype(cp.uint8)
        del flags
        self.to = cp.searchsorted(self.starts, self.offsets)
        self.tc = cp.diff(self.to)
        self.po = cp.searchsorted(paragraph_starts, self.offsets)
        self.pc = cp.diff(self.po)
        self.pf = cp.searchsorted(self.starts, paragraph_starts)
        self.pe = (
            cp.concatenate((self.pf[1:], cp.asarray([len(self.starts)], dtype=cp.int64))) if len(self.pf) else self.pf
        )
        self.pd = cp.searchsorted(self.offsets, paragraph_starts, side="right") - 1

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
