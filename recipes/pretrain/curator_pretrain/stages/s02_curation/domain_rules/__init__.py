# SPDX-License-Identifier: Apache-2.0
"""Tracked domain DocumentFilter contributions; register via extensions.modules.

Each contribution declares a versioned RuleSpec, complete parameter definitions
and applicability. Execution and audit decisions remain in the native rule path.
"""

from curator_pretrain.stages.s02_curation.rules import RuleSpec, register_rule

__all__ = ["RuleSpec", "register_rule"]
