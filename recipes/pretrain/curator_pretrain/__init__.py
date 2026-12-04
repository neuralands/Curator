# SPDX-License-Identifier: Apache-2.0
"""Project recipes; importing this package does not start Ray or load a model."""

__version__ = "0.15.0"

# Legacy imports share the canonical modules without duplicating implementations.
from pathlib import Path as _Path

__path__.append(str(_Path(__file__).resolve().parent / "_compat"))
