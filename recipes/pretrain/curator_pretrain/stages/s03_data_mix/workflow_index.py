# SPDX-License-Identifier: Apache-2.0
"""CPU validation of the MMIDIDX v1 text indexes written by NeMo Curator."""

from __future__ import annotations

import os
import struct
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from curator_pretrain.core.contracts import ContractError

# Layout of nemo_curator.utils.merge_file_prefixes, including its two token dtypes.
_HEADER = struct.Struct("<9sQBQQ")
_TOKEN_DTYPES = {4: np.dtype("<i4"), 8: np.dtype("<u2")}
_CHUNK_SIZE = 65_536


@dataclass(frozen=True, eq=False)
class DomainIndex:
    """Read-only index views. Document boundaries are sequence indices, including both sentinels."""

    sequence_lengths: np.ndarray
    document_indices: np.ndarray
    sequence_byte_offsets: np.ndarray
    token_dtype: np.dtype
    token_count: int

    def document_token_offsets(self, start: int, end: int) -> np.ndarray:
        """Return absolute token offsets for each requested document boundary, including end."""
        boundaries = self.document_indices[start : end + 1]
        pointers = self.sequence_byte_offsets.take(boundaries, mode="clip") // self.token_dtype.itemsize
        return np.where(boundaries == len(self.sequence_lengths), self.token_count, pointers)


def _layout(index_path: Path) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.dtype]:
    with index_path.open("rb") as stream:
        header = stream.read(_HEADER.size)
        if len(header) != _HEADER.size:
            msg = f"Truncated Megatron index header in {index_path}"
            raise ContractError(msg)
        magic, version, code, sequences, boundaries = _HEADER.unpack(header)
        if magic != b"MMIDIDX\x00\x00" or version != 1:
            msg = f"Expected Megatron MMIDIDX version 1 in {index_path}"
            raise ContractError(msg)
        if code not in _TOKEN_DTYPES:
            msg = f"Unsupported Curator text token dtype code {code} in {index_path}"
            raise ContractError(msg)
        if not sequences or boundaries < 2:  # noqa: PLR2004
            msg = f"Expected a nonempty domain with document boundaries in {index_path}"
            raise ContractError(msg)
        pointers_offset = _HEADER.size + 4 * sequences
        documents_offset = pointers_offset + 8 * sequences
        if os.fstat(stream.fileno()).st_size != documents_offset + 8 * boundaries:
            msg = f"Index byte size disagrees with sequence/document counts in {index_path}"
            raise ContractError(msg)
        mapped = np.memmap(stream, dtype=np.uint8, mode="r")
    lengths = np.frombuffer(mapped, dtype="<i4", count=sequences, offset=_HEADER.size)
    pointers = np.frombuffer(mapped, dtype="<i8", count=sequences, offset=pointers_offset)
    documents = np.frombuffer(mapped, dtype="<i8", count=boundaries, offset=documents_offset)
    return lengths, pointers, documents, _TOKEN_DTYPES[code]


def _check_boundaries(documents: np.ndarray, sequences: int, prefix: Path, chunk_sequences: int) -> None:
    if documents[0] != 0 or documents[-1] != sequences:
        msg = f"Document boundaries must start at zero and end at sequence count in {prefix}.idx"
        raise ContractError(msg)
    for start in range(1, len(documents), chunk_sequences):
        end = min(start + chunk_sequences, len(documents))
        if np.any(documents[start:end] < documents[start - 1 : end - 1]):
            msg = f"Document boundaries must be nondecreasing in {prefix}.idx"
            raise ContractError(msg)


def read_domain_index(
    prefix: Path, expected_tokens: int | None = None, *, chunk_sequences: int | None = None
) -> DomainIndex:
    """Check a domain's token inventory and offsets without reading the token payload into memory."""
    chunk_sequences = _CHUNK_SIZE if chunk_sequences is None else chunk_sequences
    if type(chunk_sequences) is not int or chunk_sequences < 1:
        msg = "Index chunk_sequences must be a positive number of sequences"
        raise ContractError(msg)
    if expected_tokens is not None and (type(expected_tokens) is not int or expected_tokens <= 0):
        msg = f"Expected a positive integer token count for {prefix}"
        raise ContractError(msg)
    try:
        lengths, pointers, documents, dtype = _layout(Path(f"{prefix}.idx"))
        binary_size = Path(f"{prefix}.bin").stat().st_size
    except OSError as exc:
        msg = f"Cannot read Megatron index pair {prefix}: {exc}"
        raise ContractError(msg) from exc
    _check_boundaries(documents, len(lengths), prefix, chunk_sequences)
    if not binary_size or (expected_tokens is not None and binary_size != expected_tokens * dtype.itemsize):
        msg = f"Declared token count and dtype disagree with {prefix}.bin byte size"
        raise ContractError(msg)
    byte_offset = 0
    for start in range(0, len(lengths), chunk_sequences):
        block = lengths[start : start + chunk_sequences]
        if np.any(block < 0):
            msg = f"Negative sequence length in {prefix}.idx"
            raise ContractError(msg)
        # This chunk's cumulative int32 lengths fit in int64. Check its extent before adding a global offset.
        ends = np.cumsum(block, dtype=np.int64) * dtype.itemsize
        next_offset = byte_offset + int(ends[-1])
        if next_offset > binary_size:
            msg = f"Sequence lengths exceed {prefix}.bin byte size"
            raise ContractError(msg)
        offsets = pointers[start : start + len(block)]
        if offsets[0] != byte_offset or not np.array_equal(offsets[1:], byte_offset + ends[:-1]):
            msg = f"Invalid sequence byte pointers in {prefix}.idx"
            raise ContractError(msg)
        byte_offset = next_offset
    if byte_offset != binary_size:
        msg = f"Sequence lengths do not account for all tokens in {prefix}.bin"
        raise ContractError(msg)
    return DomainIndex(lengths, documents, pointers, dtype, byte_offset // dtype.itemsize)


# Old plugin imports resolve to this implementation without an eager package import.
sys.modules[__name__.replace(".s03_data_mix.", ".s04_data_mix.")] = sys.modules[__name__]
sys.modules[__name__.replace(".s04_data_mix.", ".s03_data_mix.")] = sys.modules[__name__]
