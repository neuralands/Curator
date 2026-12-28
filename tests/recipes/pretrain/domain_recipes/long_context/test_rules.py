# Copyright (c) 2026 Neuraland AI
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for long_context domain rules: structure guard, cohesion profile, and Fuzzy verification."""

from __future__ import annotations

import json
import random

from curator_pretrain.domain_recipes.long_context import rules


def _filer(cik: str | int, name: str = "ACME CORP", address: str = "100 Main St") -> str:
    return json.dumps(
        {
            "company-data": {"cik": cik, "conformed-name": name},
            "business-address": {"street1": address},
        }
    )


def _varied_document(core_terms: tuple[str, ...], section_count: int = 4) -> str:
    """Build a realistic varied multi-section document sharing recurring domain concepts across sections."""
    rng = random.Random(42)  # noqa: S311
    vocab = [
        "laboratory",
        "observation",
        "instrument",
        "temperature",
        "pressure",
        "mirror",
        "detector",
        "spectrum",
        "calibration",
        "amplitude",
        "frequency",
        "boundary",
        "chamber",
        "velocity",
        "momentum",
        "phase",
        "crystal",
        "signal",
        "baseline",
        "residual",
        "variance",
        "convergence",
        "uncertainty",
        "precision",
        "gradient",
        "curvature",
        "stability",
        "equilibrium",
        "threshold",
        "aperture",
        "diffraction",
        "coherence",
        "emission",
        "absorption",
        "scattering",
        "reflection",
        "refraction",
        "dispersion",
        "resonance",
        "modulation",
        "coupling",
        "alignment",
        "symmetry",
        "invariance",
        "topology",
        "manifold",
        "operator",
        "eigenvalue",
        "harmonic",
        "oscillator",
        "transient",
        "steady",
        "asymptotic",
        "empirical",
        "numerical",
        "analytical",
        "systematic",
        "stochastic",
        "deterministic",
        "recursive",
    ]
    connectors = (
        "Subsequently",
        "Meanwhile",
        "In contrast",
        "Consequently",
        "Furthermore",
        "Nevertheless",
        "Specifically",
        "Overall",
    )
    sections = []
    for sec in range(1, section_count + 1):
        lines = [f"Section {sec}. Detailed study of {core_terms[0]} and {core_terms[1]}."]
        for idx in range(1, 24):
            words = rng.sample(vocab, 14)
            term_a, term_b = rng.sample(core_terms, 2)
            lead = connectors[(sec + idx) % len(connectors)]
            lines.append(
                f"{lead}, {words[0]} {words[1]} linked {term_a} with {words[2]} {words[3]} while {words[4]} "
                f"{words[5]} influenced {term_b} across {words[6]} {words[7]} near {words[8]} {words[9]} "
                f"(see Table {sec}.{idx} and {words[10]} {words[11]} under {words[12]} {words[13]})."
            )
        sections.append("\n\n".join(lines))
    return "\n\n".join(sections)


def test_guard_zones_protects_structure_without_locking_currency_prose() -> None:
    text = (
        "Revenue increased from $1,250 million to $2,400 million in 2024.\n"
        "Inline math $x^2 + y^2 = z^2$ must be protected.\n"
        "| ColA | ColB |\n"
        "```python\n"
        "def compute(x):\n"
        "    return x + 1\n"
        "```\n"
        "$$\n"
        "\\frac{a}{b} = c\n"
        "$$\n"
        "Plain prose line after structural blocks.\n"
    )
    zones = rules.guard_zones(text)
    guarded_lines = [text[a:b] for a, b in zones]
    assert not any("Revenue increased" in line for line in guarded_lines)
    assert not any("Plain prose line" in line for line in guarded_lines)
    assert any("Inline math" in line for line in guarded_lines)
    assert any("| ColA | ColB |" in line for line in guarded_lines)
    assert any("def compute(x):" in line for line in guarded_lines)
    assert any("\\frac{a}{b} = c" in line for line in guarded_lines)


def test_apply_guarded_edits_skips_protected_spans_only() -> None:
    text = "Plain   prose line.\n| col1   | col2 |\nAnother   prose line."
    first_space = text.index("   ")
    table_space = text.index("   ", first_space + 1)
    last_space = text.index("   ", table_space + 1)
    updated, applied = rules.apply_guarded_edits(
        text,
        [
            (first_space, first_space + 3, " "),
            (table_space, table_space + 3, " "),
            (last_space, last_space + 3, " "),
        ],
    )
    assert len(applied) == 2
    assert updated == "Plain prose line.\n| col1   | col2 |\nAnother prose line."


def test_long_context_profile_distinguishes_holistic_stitched_repetitive_and_truncated() -> None:
    holistic = _varied_document(("quantum", "entanglement", "photon", "interferometer", "wavefunction"), 4)
    prof_holistic = rules.long_context_profile(holistic, {"is_truncated": False})
    assert prof_holistic["structure_class"] == "holistic_long"
    assert prof_holistic["tail_closed"] is True
    assert prof_holistic["explicit_truncated"] is False
    assert prof_holistic["cross_ref_per_10k"] > 0

    topics = [
        ("quantum", "entanglement", "photon", "interferometer", "wavefunction"),
        ("medieval", "cathedral", "masonry", "buttress", "nave"),
        ("botanical", "chlorophyll", "photosynthesis", "stomata", "xylem"),
    ]
    stitched = "\n\n".join(
        " ".join(f"{w}{k}_{topic_idx}" for k in range(300) for w in words) + "."
        for topic_idx, words in enumerate(topics)
    )
    prof_stitched = rules.long_context_profile(stitched)
    assert prof_stitched["structure_class"] == "aggregated_or_stitched" or prof_stitched["topic_cliffs"] >= 1

    explicit_stitched = holistic[:5000] + "</s><s>" + holistic[5000:10000]
    assert rules.long_context_profile(explicit_stitched)["structure_class"] == "aggregated_or_stitched"

    repetitive = "This exact boilerplate line repeats forever without variation.\n" * 250
    assert rules.long_context_profile(repetitive)["structure_class"] == "degenerate_repetitive"

    truncated = holistic[:9003] + " unfinished_word"
    assert rules.long_context_profile(truncated)["tail_closed"] is False

    # Trailing standard EOS wrapper tags (e.g. </s>, <|endoftext|>) should inspect the prose before the tag.
    assert rules.long_context_profile("<s>Complete sentence ending cleanly.</s>")["tail_closed"] is True
    assert rules.long_context_profile("<s>Cut off mid sentence</s>")["tail_closed"] is False


def test_clean_is_non_destructive_and_json_safe() -> None:
    body = "Intro paragraph with $500 revenue.\n\n| A | B |\n| 1 | 2 |\n"
    result = rules.clean(body, {"is_truncated": False})
    assert set(result) == {"text", "keep", "reason", "evidence"}
    assert result["text"] == body
    assert result["keep"] is True
    assert result["reason"] == "long_context_diagnostics"
    encoded = json.dumps(result["evidence"], allow_nan=False)
    decoded = json.loads(encoded)
    assert decoded["profile"]["chars"] == len(body)
    assert decoded["structure_guard"]["sampled"] is False
    assert decoded["structure_guard"]["guarded_zone_count"] == 2

    long_body = ("Long narrative paragraph with steady prose and chapter references.\n" * 1500) + "| Col1 | Col2 |\n"
    long_result = rules.clean(long_body, {})
    assert long_result["text"] == long_body
    assert long_result["evidence"]["structure_guard"]["sampled"] is True
    assert long_result["evidence"]["structure_guard"]["sampled_chars"] <= 65_536


def test_verify_true_duplicate_protected_distinct_and_review_cases() -> None:
    body = "Consolidated operational report covering annual performance and liquidity metrics. " * 25

    action, reason, _ = rules.verify(
        {"text": body, "metadata_filer": _filer("0000000123", address="Addr A"), "metadata_period": "20241231"},
        {"text": body, "metadata_filer": _filer(123, address="Addr B"), "metadata_period": "20241231"},
        1.0,
    )
    assert (action, reason) == ("propose_drop", "direct_containment")

    action, reason, _ = rules.verify(
        {"text": body + " Revenue $100 million.", "metadata_filer": _filer("100"), "metadata_period": "20241231"},
        {"text": body + " Revenue $250 million.", "metadata_filer": _filer("200"), "metadata_period": "20241231"},
        0.95,
    )
    assert (action, reason) == ("decline", "distinct_sec_cik")

    action, reason, _ = rules.verify(
        {"text": body, "metadata_filer": _filer("100")},
        {"text": body, "metadata_filer": "not-json"},
        1.0,
    )
    assert (action, reason) == ("review", "missing_sec_cik")


def test_verify_cross_cik_invariant_triage_routes_surface_copy_to_review_and_rejects_numeric_diff() -> None:
    base = (
        "UNITED STATES SECURITIES AND EXCHANGE COMMISSION FORM 10-Q. "
        "For the quarterly period ended March 31, 2024. Revenue was $125.4 million and net income was $18.2 million. "
        + ("Operating expenses remained disciplined across regional segments and distribution centers. " * 20)
        + " /s/ Jane Doe, Chief Financial Officer."
    )
    punct_variant = base.replace("10-Q.", "10-Q \u2014").replace("segments and", "segments, and")
    action, reason, evidence = rules.verify(
        {"text": base, "metadata_filer": _filer("111"), "metadata_period": "20240331"},
        {"text": punct_variant, "metadata_filer": _filer("222"), "metadata_period": "20240331"},
        0.99,
    )
    assert (action, reason) == ("review", "potential_cross_cik_copy")
    assert evidence["signal"] == "invariant_punct_or_layout"

    num_variant = base.replace("$18.2 million", "$18.3 million")
    action_num, reason_num, _ = rules.verify(
        {"text": base, "metadata_filer": _filer("111"), "metadata_period": "20240331"},
        {"text": num_variant, "metadata_filer": _filer("222"), "metadata_period": "20240331"},
        0.99,
    )
    assert (action_num, reason_num) == ("decline", "distinct_sec_cik")


def test_verify_same_cik_period_series_and_cover_date_guards() -> None:
    base = "ANNUAL REPORT PURSUANT TO SECTION 13. " + ("Standard disclosure narrative. " * 40)

    assert rules.verify(
        {"text": base, "metadata_filer": _filer("555"), "metadata_period": "20221231"},
        {"text": base, "metadata_filer": _filer("555"), "metadata_period": "20231231"},
        1.0,
    )[:2] == ("decline", "distinct_sec_period")

    assert rules.verify(
        {"text": "ASSET TRUST SERIES 2021-A " + base, "metadata_filer": _filer("555")},
        {"text": "ASSET TRUST SERIES 2021-B " + base, "metadata_filer": _filer("555")},
        0.99,
    )[:2] == ("decline", "distinct_sec_series")

    assert rules.verify(
        {"text": "Filed March 15, 2023. " + base, "metadata_filer": _filer("555")},
        {"text": "Filed March 18, 2024. " + base, "metadata_filer": _filer("555")},
        0.99,
    )[:2] == ("review", "distinct_sec_cover_dates")


def test_verify_long_doc_guards_truncation_concat_and_500k_prefix_collision() -> None:
    assert rules.verify(
        {"text": "Complete book text. " * 50, "is_truncated": False},
        {"text": "Complete book text. " * 50, "is_truncated": True},
        1.0,
    )[:2] == ("decline", "truncated_rep_vs_intact_member")

    assert rules.verify(
        {"text": "Complete book text. " * 50, "is_truncated": True},
        {"text": "Complete book text. " * 50, "is_truncated": False},
        1.0,
    )[:2] == ("propose_drop", "direct_containment")

    standalone = "Standalone essay content about coastal geology and tides. " * 40
    stitched_rep = standalone + "</s><s>" + ("Unrelated astronomy manual chapter. " * 80)
    assert rules.verify({"text": standalone}, {"text": stitched_rep}, 1.0)[:2] == (
        "review",
        "concat_rep_vs_standalone_member",
    )

    shared_prefix = ("Shared introductory volume text describing classical mechanics and optics. " * 7600)[:520_000]
    tail_a = "Unique epilogue alpha detailing volcanic stratigraphy and basaltic plateaus. " * 1500
    tail_b = "Distinct appendix beta covering maritime navigation charts and chronometers. " * 1500
    action_diff, reason_diff, ev_diff = rules.verify(
        {"text": shared_prefix + tail_a},
        {"text": shared_prefix + tail_b},
        0.85,
    )
    assert (action_diff, reason_diff) == ("decline", "prefix_only_long_overlap")
    assert ev_diff["tail_cov"] < 0.50

    action_same, reason_same, _ = rules.verify(
        {"text": shared_prefix + tail_a},
        {"text": shared_prefix + tail_a + " Endnote."},
        0.99,
    )
    assert (action_same, reason_same) == ("propose_drop", "direct_containment")

    # Symmetric reverse length guard: a 2.5x shorter representative must not drop an intact long member.
    long_member = "Unique comprehensive treatise on atmospheric physics and radiative transfer. " * 200
    short_rep = long_member[: len(long_member) // 4]
    assert rules.verify({"text": long_member}, {"text": short_rep}, 0.90)[:2] == (
        "decline",
        "short_rep_vs_long_member",
    )


def test_verify_nested_metadata_language_normalization_and_explicit_keys() -> None:
    body = "Historical maritime expedition log documenting currents, soundings, and navigation. " * 20

    # ISO-639 normalization: Gutenberg 'en' and Pre1929 'eng' agree and allow dedup.
    assert rules.verify(
        {"text": body, "metadata": {"language": "en", "title": "Log"}},
        {"text": body, "metadata": {"language": "eng", "title": "Log"}},
        1.0,
    )[:2] == ("propose_drop", "direct_containment")

    # Distinct nested languages veto the pair.
    assert rules.verify(
        {"text": body, "metadata": {"language": "en"}},
        {"text": body, "metadata": {"language": "cy"}},
        0.95,
    )[:2] == ("decline", "distinct_language")

    # Explicit semantic keys inside nested metadata veto when both sides disagree.
    assert rules.verify(
        {"text": body, "metadata": {"edition": "1st"}},
        {"text": body, "metadata": {"edition": "2nd"}},
        0.95,
    )[:2] == ("decline", "distinct_edition")

    # Generic record URLs (e.g. different arXiv submission URLs bundling the same LaTeX template)
    # must NOT synthesize a per-row primary-key veto that disables intra-source dedup.
    assert rules.verify(
        {"text": body, "metadata": {"url": "https://arxiv.org/abs/2308.08473"}},
        {"text": body, "metadata": {"url": "https://arxiv.org/abs/2406.18087"}},
        0.95,
    )[:2] == ("propose_drop", "direct_containment")

    # Plain-text source without metadata dict does not falsely trigger missing-key review.
    assert rules.verify(
        {"text": body, "metadata": {"language": "en"}},
        {"text": body},
        1.0,
    )[:2] == ("propose_drop", "direct_containment")


def test_profile_dup_paragraphs_and_chinese_stopword_tail_support() -> None:
    repeated_para = (
        "Navigation footer repeated verbatim across every exported section of this archive document "
        "describing legal disclaimers and download terms."
    )
    unique_para = (
        "Substantive analytical discussion examining volcanic sediment layers, thermal gradients, "
        "and radiocarbon chronologies observed across the basin."
    )
    noisy = f"{unique_para}\n\n{repeated_para}\n\n{repeated_para}\n\n{repeated_para}\n\n| A | B |\n| 1 | 2 |"
    prof_noisy = rules.long_context_profile(noisy)
    assert prof_noisy["dup_para_count"] == 2
    assert prof_noisy["dup_para_char_frac"] > 0.3

    clean_varied = _varied_document(("quantum", "entanglement", "photon", "interferometer", "wavefunction"), 4)
    assert rules.long_context_profile(clean_varied)["dup_para_count"] == 0

    # Chinese natural closing markers and CJK stop-bigram filtering.
    assert rules.long_context_profile("本文系统分析了长上下文注意力机制的演进脉络。参考文献")["tail_closed"] is True
    assert rules.long_context_profile("本文系统分析了长上下文注意力机制\uff0c全书完")["tail_closed"] is True
    zh_terms = rules._chunk_terms("我们可以看到这个问题非常重要\uff0c量子纠缠实验揭示了光子干涉规律。")
    assert "我们" not in zh_terms
    assert "可以" not in zh_terms
    assert "量子" in zh_terms
