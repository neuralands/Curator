# SPDX-License-Identifier: Apache-2.0
"""Compatibility imports for rules moved into L0 → L1."""

from curator_pretrain.stages.s01_normalize.rules import (
    DECISION_FIELD,
    RULES,
    RuleDecision,
    RuleSpec,
    ScopedRuleScore,
    applies,
    build_rule_stages,
    decision_keep,
    decision_reason,
    register_rule,
    resolve_rules,
    rule_catalog,
    validate_rule_parameters,
)

__all__ = [
    "DECISION_FIELD",
    "RULES",
    "RuleDecision",
    "RuleSpec",
    "ScopedRuleScore",
    "applies",
    "build_rule_stages",
    "decision_keep",
    "decision_reason",
    "register_rule",
    "resolve_rules",
    "rule_catalog",
    "validate_rule_parameters",
]
