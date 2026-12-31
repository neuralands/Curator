# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: INP001
"""Synthetic Math contract checks. Run with recipes/pretrain on PYTHONPATH."""

import unittest

from curator_pretrain.domain_recipes.math import rules
from curator_pretrain.registry.domain_hooks import hooks, resolve_hooks
from curator_pretrain.streaming.verification import compare


class TestMathRules(unittest.TestCase):
    def setUp(self) -> None:
        self.policy = resolve_hooks({"resolved_domain_plan": {"recipes": {"math": {"overrides": {}}}}, "sources": []})[
            "math"
        ]
        self.body = "A complete mathematical explanation of the construction and its boundary cases. " * 8

    def test_registration(self) -> None:
        assert hooks("math", self.policy["source_sha256"]) is rules
        assert self.policy["minimum_containment"] == 0.75

    def test_normalization_preserves_layout(self) -> None:
        body = "    f(x) = x \u2212 1\r\n" + r"\[x^2\]" + "\r"
        result = rules.normalize("\ufeff" + body, {})
        assert result["text"] == body.replace("\r\n", "\n")
        assert result["keep"]

    def test_footer_only_at_end(self) -> None:
        assert rules.clean(self.body + "\nLeave Comment", {})["text"] == self.body
        for text in ["tiny\nLeave Comment", self.body + "\nLeave Comment\nx=1", self.body + "\n    Leave Comment"]:
            with self.subTest(text=text):
                assert rules.clean(text, {})["text"] == text

    def test_review_keeps_text(self) -> None:
        text = "We obtain . We get ."
        record = rules.clean(text, {})
        assert record["evidence"]["review"]["result_slot_watch"] == 2
        assert record["keep"]
        assert record["text"] == text

    def test_tex_examples(self) -> None:
        for text in [r"$\frac{a}{b}$", r"$$\sqrt{3}$$", r"$\mathrm{A}$", "~~~\nfrac{1}{2}\n~~~"]:
            with self.subTest(text=text):
                assert not rules.clean(text, {})["evidence"]["review"]
        split = rules.clean(r"\ sqrt{x}", {})
        assert split["evidence"]["review"]["split_tex_command_watch"] == 1

    def test_protected_cases(self) -> None:
        for left, right, action in [
            ("tan(60)", "tan(93)", "decline"),
            ("What is 1 + 2?", "What is 1 + 3?", "decline"),
            ("90 | 1 | -2", "90 | 1 | 2", "review"),
            ("Same statement", "Same statement", "propose_drop"),
        ]:
            with self.subTest(left=left, right=right):
                result = rules.verify({"text": left + "\n" + self.body}, {"text": right + "\n" + self.body}, 0.96)
                assert result[0] == action

    def test_lower_bound_change_and_formatting(self) -> None:
        first = r"x = \sum_{i=0}^n i" + "\n" + self.body
        changed = first.replace("i=0", "i=1")
        formatted = first.replace("_{i=0}", r"\limits_{i = 0}")
        for x, y in [(first, changed), (changed, first)]:
            assert rules.verify({"text": x}, {"text": y}, 0.96)[0] == "decline"
        assert rules._protected_content(first, formatted) is None

    def test_prefer_readable_formula(self) -> None:
        for left, right in [
            (r"Number $\sqrt2$", r"Number $sqrt2$"),
            ("$p(x-h)^2=a$", "$p<img src=$x-h)^2=a$"),
            (r"\bar{x} = b", "$x \u00c2\u00af$ = b"),
            ("Code\nCall Stream.readInteger now", "Code\nCall Stream.readIntege now"),
        ]:
            a, b = [s + "\n" + self.body for s in (left, right)]
            assert rules._protected_content(a, b) is not None
            assert rules._protected_content(b, a) is None

    def test_topic_and_full_body(self) -> None:
        left = "Hyperbolic tangent: introduction\n" + self.body
        right = "Tangent: introduction\n" + self.body
        assert rules.verify({"text": left}, {"text": right}, 0.95)[0] == "decline"
        base = "Geometry\n" + self.body + "\nConclusions"
        full = base + "\nIn the case $u=v$ the surface is circular."
        assert rules._protected_content(full, base) == "additional_condition"
        assert rules._protected_content(base, full) is None
        assert rules._protected_content(base + "\nLast edited 14:00", base) is None

    def test_distinct_api_headings_require_a_signature(self) -> None:
        for x, y in [
            ("BasisA\nclass lib.BasisA(x)", "BasisB\nclass lib.BasisB(x)"),
            ("Example\nmethodA\nx = methodA(a)", "Example\nmethodB\nx = methodB(a)"),
        ]:
            for a, b in [(x, y), (y, x)]:
                left, right = ({"text": h + "\n" + self.body} for h in (a, b))
                assert rules.verify(left, right, 0.92)[0] == "decline"
        assert rules._replacement_risk("AHeading\nSee examples", "Heading\nSee examples") is None

    def test_preserve_constraints_and_worked_examples(self) -> None:
        for evidence, reason in [
            ("Theorem 1 has condition n>=3 in the constructive proof.", "different_theorem_conditions"),
            ("Use a factor of 3x in the example with 10 mm.", "different_measured_example"),
            ("A common mistake is to add two negative numbers.", "missing_sign_explanation"),
            ("An upper bound for the norm, or no such relation exists.", "missing_relation_constraint"),
        ]:
            with self.subTest(reason=reason):
                x = self.body + "\n" + evidence
                assert rules._replacement_risk(x, self.body) == reason
                assert rules.verify({"text": x}, {"text": self.body}, 0.94)[0] != "propose_drop"

    def test_formula_replacement_is_directional(self) -> None:
        intact = r"V = \frac{a+b}{c+d}."
        damaged = intact.replace(r"\frac", "\\\nfrac")
        assert rules._replacement_risk(intact, damaged) == "split_formula_command"
        assert rules._replacement_risk(damaged, intact) is None
        assert rules._replacement_risk(damaged + " " + intact, damaged) is None
        assert rules._replacement_risk(intact, damaged.replace("a+b", "u+v")) is None
        derivative = r"\partial u^{j}}"
        assert rules._replacement_risk(derivative, r"\partial u^{j))") == "damaged_formula_index"

    def test_inconsistent_significance_level(self) -> None:
        x = r"Test the hypothesis at \alpha=0.02. Type I error \alpha=.02"
        y = x.replace("=.02", "=.04")
        assert rules._replacement_risk(x, y) == "inconsistent_significance_level"
        assert rules._replacement_risk(y, x) is None
        assert rules._replacement_risk(x, x.replace("=.02", "=0.020")) is None

    def test_shared_gate_and_optional_fields(self) -> None:
        from curator_pretrain._vendor.marin_cluster import ngram_hashes

        grams = ngram_hashes(self.body, 3)
        left = {"rid": "left", "version": "1", "domain": "math", "grams": grams, "fields": {"text": self.body}}
        right = {**left, "rid": "right", "fields": {"text": self.body}}
        assert compare(left, {**right, "grams": grams[:1]}, self.policy)["reason"] == "below_threshold"
        assert compare(left, right, self.policy)["verdict"] == "propose_drop"
        left["fields"]["problem"] = "1 + 2"
        assert compare(left, right, self.policy)["verdict"] == "review"
        right["fields"]["problem"] = "1 + 3"
        assert compare(left, right, self.policy)["verdict"] == "decline"


if __name__ == "__main__":
    unittest.main()
