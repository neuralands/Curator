# SPDX-License-Identifier: Apache-2.0
"""Compatibility alias; edit the canonical implementation."""

import sys

from curator_pretrain.orchestration import reference_pipeline as _implementation

sys.modules[__name__] = _implementation
