# SPDX-License-Identifier: Apache-2.0
"""Registration entry point for shared L0 → L1 DocumentFilter contributions."""

from curator_pretrain.stages.s01_normalize.rules import RuleSpec, register_rule

__all__ = ["RuleSpec", "register_rule"]
