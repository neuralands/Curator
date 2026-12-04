# SPDX-License-Identifier: Apache-2.0
"""Separate byte-preserving L0 storage from the available normalization readers."""

from __future__ import annotations

from pathlib import Path

from curator_pretrain.core.contracts import ContractError

NORMALIZATION_FORMATS = frozenset({"parquet", "jsonl", "json", "html", "text", "warc", "archive"})
COMPRESSION_SUFFIXES = {".gz": "gzip", ".bz2": "bz2", ".xz": "xz", ".zst": "zstd", ".zstd": "zstd"}


def raw_layout(filename: str | Path) -> tuple[str, str | None]:
    name = Path(filename).name.lower()
    if name.endswith((".zip", ".tar", ".tgz", ".tbz2", ".txz")) or any(
        name.endswith(".tar" + suffix) for suffix in COMPRESSION_SUFFIXES
    ):
        return "archive", None
    compression = None
    for suffix, codec in COMPRESSION_SUFFIXES.items():
        if name.endswith(suffix):
            name, compression = name[: -len(suffix)], codec
            break
    kinds = {
        ".parquet": "parquet",
        ".jsonl": "jsonl",
        ".ndjson": "jsonl",
        ".json": "json",
        ".warc": "warc",
        ".arc": "warc",
        ".html": "html",
        ".htm": "html",
        ".txt": "text",
        ".md": "text",
        ".rst": "text",
    }
    return kinds.get(Path(name).suffix, "other"), compression


def raw_format(filename: str | Path) -> str:
    """Identify reader families without opening, decoding or rewriting an original."""
    return raw_layout(filename)[0]


def require_normalization_reader(filename: str | Path) -> str:
    kind = raw_format(filename)
    if kind not in NORMALIZATION_FORMATS:
        msg = (
            f"No normalization reader is wired for {filename!s} ({kind}). "
            "Preserve it as L0 with --until ingest. Supported text inputs are Parquet, JSONL/NDJSON, "
            "JSON, HTML, text and WARC, with gzip/bz2/xz/zstd and ZIP/TAR containers. Do not rename it as Parquet."
        )
        raise ContractError(msg)
    return kind
