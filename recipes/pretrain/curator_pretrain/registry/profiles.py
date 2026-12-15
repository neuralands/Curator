# SPDX-License-Identifier: Apache-2.0
"""Versioned semantic policies; source names select policies only in configuration."""

from __future__ import annotations

import json
from copy import deepcopy
from typing import TYPE_CHECKING, Any

from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
from curator_pretrain._vendor.marin_decon import MIN_SHORT_EXACT_TOKENS
from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError, digest, file_sha256
from curator_pretrain.registry.stage_parameters import load_stage_parameters, marin_defaults
from curator_pretrain.shared.paths import RECIPE_DIR
from curator_pretrain.stages.s02_curation.dedup import MinHashParams
from curator_pretrain.stages.s02_curation.native_policy import NativeMinHashParams

if TYPE_CHECKING:
    from pathlib import Path

DEFAULT_PROFILES = RECIPE_DIR / "configs" / "sources" / "marin-profiles.json"


def _overlay(base: dict[str, Any], overrides: dict[str, Any]) -> dict[str, Any]:
    result = deepcopy(base)
    # Older frozen GPU profiles predate these optional engineering parameters.
    if {
        "batch_bytes",
        "feature_chunk_rows",
        "max_batch_features",
        "max_evidence_hashes",
        "worker_cpus",
    } <= base.keys():
        from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings

        for field in ("df_reader_rows", "mark_reduction", "df_reduction"):
            if field in overrides:
                result.setdefault(field, getattr(GPUSettings, field))
    for key, value in overrides.items():
        if key not in result:
            msg = f"Unknown processing-profile parameter: {key}"
            raise ContractError(msg)
        if isinstance(result[key], dict):
            if not isinstance(value, dict):
                msg = f"Profile section {key} must be an object"
                raise ContractError(msg)
            result[key] = _overlay(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _positive(value: object, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        msg = f"{name} must be a positive integer"
        raise ContractError(msg)


def _validate_policy_shape(policy: dict[str, Any]) -> None:
    expected = {
        "normalize": {
            "text_conversion",
            "max_whitespace_run_chars",
            "target_partition_bytes",
            "dedup_mode",
            "bare",
            "drop_fields",
        },
        "dedup": {"implementation", "minhash", "keep_fuzzy_duplicates"}
        if policy.get("dedup", {}).get("implementation") == "nemo"
        else {"minhash", "verification", "limits", "keep_fuzzy_duplicates"},
        "decontamination": {
            *({"backend", "gpu"} if "backend" in policy.get("decontamination", {}) else set()),
            "mode",
            "ngram_length",
            "stride",
            "paragraph_delimiter",
            "overlap_threshold",
            "min_matched_features",
            "min_short_exact_tokens",
            "feature_hash",
            "estimated_feature_count",
            "false_positive_rate",
            "common_features",
        },
    }
    if set(policy) != set(expected) or any(
        not isinstance(policy[key], dict) or set(policy[key]) != keys for key, keys in expected.items()
    ):
        msg = "Unknown or missing Marin semantic policy parameters"
        raise ContractError(msg)
    nested = (
        *(
            [(policy["dedup"]["limits"], {"maximum_document_chars", "maximum_cluster_chars", "max_cluster_size"})]
            if "limits" in policy["dedup"]
            else []
        ),
        (
            policy["decontamination"]["common_features"],
            {
                "source_sample_docs",
                "source_common_fraction",
                "source_common_min_abs",
                "global_sample_docs",
                "global_common_min_abs",
                "global_common_min_sources",
                "sample_order",
            },
        ),
    )
    if any(not isinstance(section, dict) or set(section) != keys for section, keys in nested):
        msg = "Unknown or missing Marin limits/common-feature parameters"
        raise ContractError(msg)


def validate_policy(policy: dict[str, Any]) -> None:
    _validate_policy_shape(policy)
    normalize = policy["normalize"]
    _positive(normalize["max_whitespace_run_chars"], "max_whitespace_run_chars")
    _positive(normalize["target_partition_bytes"], "target_partition_bytes")
    if (
        normalize["dedup_mode"] not in {"exact", "none"}
        or not isinstance(normalize["bare"], bool)
        or not isinstance(normalize["drop_fields"], list)
        or any(not isinstance(field, str) or not field for field in normalize["drop_fields"])
        or normalize["text_conversion"] != "utf8_replace_else_str"
    ):
        msg = "Invalid Marin normalization policy"
        raise ContractError(msg)
    dedup = policy["dedup"]
    if dedup.get("implementation") == "nemo":
        NativeMinHashParams(**dedup["minhash"])
    else:
        MinHashParams(**dedup["minhash"])
        ClusterDedupParams(**dedup["verification"])
        for name, value in dedup["limits"].items():
            _positive(value, name)
    if not isinstance(dedup["keep_fuzzy_duplicates"], bool):
        msg = "keep_fuzzy_duplicates must be a boolean"
        raise ContractError(msg)
    _validate_decontamination(policy["decontamination"])


def _validate_decontamination(decon: dict) -> None:
    if "backend" in decon:
        from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import validate_backend

        validate_backend(decon)
    for name in ("ngram_length", "min_matched_features", "estimated_feature_count", "min_short_exact_tokens"):
        _positive(decon[name], name)
    if (
        decon["mode"] != "word_ngram"
        or decon["min_short_exact_tokens"] != MIN_SHORT_EXACT_TOKENS
        or decon["feature_hash"] != "blake2b_64_big_endian"
        or decon["stride"] != 0
        or not isinstance(decon["paragraph_delimiter"], str)
        or not decon["paragraph_delimiter"]
        or not 0 < decon["false_positive_rate"] < 1
        or not 0 <= decon["overlap_threshold"] <= 1
    ):
        msg = "Unsupported decontamination feature semantics"
        raise ContractError(msg)
    df = decon["common_features"]
    for name, value in df.items():
        if name not in {"source_common_fraction", "sample_order"}:
            _positive(value, name)
    if df["sample_order"] != "normalized_shard_then_row":
        msg = "Marin common-feature samples consume sorted normalized shards in their stored row order"
        raise ContractError(msg)
    if not 0 <= df["source_common_fraction"] <= 1 or df["global_sample_docs"] < df["source_sample_docs"]:
        msg = "Invalid common-feature document-frequency policy"
        raise ContractError(msg)


def load_profiles(path: Path = DEFAULT_PROFILES, *, defaults: dict[str, Any] | None = None) -> dict[str, Any]:
    path = path.resolve(strict=True)
    blob = json.loads(path.read_text(encoding="utf-8"))
    expected = {"schema_version", "reference_commit", "default_profile", "profiles", "source_bindings"}
    legacy = isinstance(blob, dict) and blob.get("schema_version") == "1.0"
    if legacy:
        expected.add("defaults")
    if not isinstance(blob, dict) or set(blob) != expected or blob["schema_version"] not in {"1.0", "1.1"}:
        msg = "Invalid processing profiles schema"
        raise ContractError(msg)
    if blob["reference_commit"] != MARIN_COMMIT:
        msg = "Processing profiles must name the pinned Marin commit"
        raise ContractError(msg)
    baseline = defaults if defaults is not None else marin_defaults(load_stage_parameters())
    defaults = _overlay(baseline, defaults or {})
    if legacy:
        defaults = _overlay(defaults, blob["defaults"])
    validate_policy(defaults)
    resolved = {}
    for name, spec in blob["profiles"].items():
        if set(spec) != {"version", "description", "overrides"} or not spec["version"] or not spec["description"]:
            msg = "A processing profile needs version, description and overrides"
            raise ContractError(msg)
        policy = _overlay(defaults, spec["overrides"])
        validate_policy(policy)
        resolved[name] = {**spec, "policy": policy, "policy_sha256": digest(policy)}
    if blob["default_profile"] not in resolved or any(v not in resolved for v in blob["source_bindings"].values()):
        msg = "Source bindings and the default must reference defined processing profiles"
        raise ContractError(msg)
    return {
        **blob,
        "defaults": defaults,
        "legacy_defaults_override": legacy,
        "profiles": resolved,
        "file_sha256": file_sha256(path),
    }


def source_profile(config: dict[str, Any], source_id: str) -> dict[str, Any]:
    profiles = config.get("resolved_processing_profiles") or load_profiles()
    source = next((source for source in config.get("sources", []) if source["source_id"] == source_id), {})
    name = source.get("processing_profile") or profiles["source_bindings"].get(source_id, profiles["default_profile"])
    if name not in profiles["profiles"]:
        msg = f"Undefined processing profile: {name}"
        raise ContractError(msg)
    spec = profiles["profiles"][name]
    recipe = source.get("resolved_domain_recipe")
    policy = deepcopy(profiles["defaults"])
    from curator_pretrain.registry.domain_catalog import _leaves

    origins = dict.fromkeys(_leaves(policy), "stage_defaults")
    if recipe:
        from curator_pretrain.registry.domain_catalog import overlay

        policy = overlay(
            policy,
            {k: v for k, v in recipe["overrides"].items() if k in policy},
            origin="domain:" + recipe["name"] + "@" + recipe["version"],
            origins=origins,
        )
    policy = _overlay(policy, spec["overrides"])
    origins.update(dict.fromkeys(_leaves(spec["overrides"]), "source_profile:" + name + "@" + spec["version"]))
    source_recipe = source.get("resolved_source_recipe", {})
    policy = _overlay(policy, {"normalize": source_recipe.get("normalize", {})})
    origins.update({"normalize." + key: "source_recipe" for key in _leaves(source_recipe.get("normalize", {}))})
    if recipe:
        from curator_pretrain.registry.domain_catalog import overlay, permitted

        policy = overlay(
            policy,
            {k: v for k, v in source.get("domain_overrides", {}).items() if k in policy},
            origin="source:" + source_id,
            origins=origins,
        )
        changes = config.get("domain_overrides", {}).get(recipe["name"], {})
        permitted(changes, recipe["allowed_run_overrides"])
        policy = overlay(policy, {k: v for k, v in changes.items() if k in policy}, origin="run", origins=origins)
    validate_policy(policy)
    return {
        "name": name,
        "version": spec["version"],
        "policy_sha256": digest(policy),
        "policy": policy,
        "source_recipe_sha256": source_recipe.get("recipe_sha256"),
        **({"domain_recipe_sha256": recipe["sha256"], "parameter_origins": origins} if recipe else {}),
    }


def common_policy(config: dict[str, Any]) -> dict[str, Any]:
    """Require compatible methods inside an actual comparison task, not across independent tasks."""
    profiles = config.get("resolved_processing_profiles") or load_profiles()
    base = profiles["profiles"][profiles["default_profile"]]["policy"]
    sources = config.get("sources", [])
    if config.get("_comparison_sources") is not None:
        sources = [s for s in sources if s["source_id"] in config["_comparison_sources"]]
    elif config.get("resolved_domain_plan"):
        # Full-run methods are checked by comparison_plan; callers executing a
        # comparison use the scoped config assembled by DomainDispatch.
        return deepcopy(base)
    if sources:
        base = source_profile(config, sources[0]["source_id"])["policy"]
    for source in sources:
        policy = source_profile(config, source["source_id"])["policy"]
        left, right = deepcopy(base["dedup"]), deepcopy(policy["dedup"])
        left.pop("keep_fuzzy_duplicates")
        right.pop("keep_fuzzy_duplicates")
        if left != right or base["decontamination"] != policy["decontamination"]:
            msg = "A cross-source Pool must share MinHash, verification and decontamination parameters"
            raise ContractError(msg)
    return deepcopy(base)
