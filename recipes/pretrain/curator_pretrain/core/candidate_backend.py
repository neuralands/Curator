# SPDX-License-Identifier: Apache-2.0
"""Candidate engine selection is independent of NeMo execution and CUDA decontamination."""

from curator_pretrain.core.contracts import ContractError

DEFAULT_BACKEND = "duckdb"
GPU_BACKEND = "cudf"
RESIDENT_ROWS = 10_000
DF_ROWS = 1_000_000


def resolve_backend(config: dict) -> str:
    """Resolve the single top-level selector for both logical L1 v2 plans."""
    value = config.get("candidate_backend", DEFAULT_BACKEND)
    if value not in (DEFAULT_BACKEND, GPU_BACKEND):
        msg = f"Unsupported candidate_backend={value!r}. Choose duckdb (default) or cudf (diagnostic)."
        raise ContractError(msg)
    return value


def require_release_backend(config: dict) -> None:
    """A persisted approval must explicitly bind the qualified engine."""
    if config.get("candidate_backend") != DEFAULT_BACKEND:
        msg = "Product release requires candidate_backend=duckdb. Use cudf only for diagnostics."
        raise ContractError(msg)
