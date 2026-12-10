# SPDX-License-Identifier: Apache-2.0
"""Compatibility alias; edit the canonical implementation."""

import sys

from curator_pretrain.stages.s03_data_mix import workflow_mapping as _implementation

sys.modules[__name__] = _implementation
