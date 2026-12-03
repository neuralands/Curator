# SPDX-License-Identifier: Apache-2.0
"""Resolve overridable model choices without downloading assets or claiming execution."""

from __future__ import annotations

from curator_pretrain.core.contracts import ContractError

SCORER_FIELDS = frozenset(
    {
        "name",
        "component",
        "model_id",
        "revision",
        "filename",
        "score_direction",
        "max_seq_length",
        "model_inference_batch_size",
        "autocast",
    }
)
HUB_COMMIT_LENGTH = 40


def _scorer(value: object) -> dict:
    if not isinstance(value, dict) or set(value) - SCORER_FIELDS:
        msg = "Unknown scorer configuration fields"
        raise ContractError(msg)
    for key in ("name", "component", "model_id", "revision"):
        if not isinstance(value.get(key), str) or not value[key]:
            msg = f"A scorer requires an explicit nonempty {key}"
            raise ContractError(msg)
    revision = value["revision"]
    if len(revision) != HUB_COMMIT_LENGTH or any(char not in "0123456789abcdef" for char in revision):
        msg = "Scorer revisions must use immutable full Hub commit IDs, not floating branches"
        raise ContractError(msg)
    if value.get("score_direction") not in {"higher_is_better", "lower_is_better"}:
        msg = "A scorer must declare its score direction"
        raise ContractError(msg)
    for key in ("max_seq_length", "model_inference_batch_size"):
        if key in value and (type(value[key]) is not int or value[key] < 1):
            msg = f"Scorer {key} must be a positive integer"
            raise ContractError(msg)
    if "autocast" in value and type(value["autocast"]) is not bool:
        msg = "Scorer autocast must be boolean"
        raise ContractError(msg)
    return value


def resolve_model_configuration(config: dict) -> None:
    quality = config["quality"]
    profiles = quality.get("scorer_profiles")
    if profiles is None:
        return
    if not isinstance(profiles, dict) or not profiles:
        msg = "scorer_profiles must declare at least one model profile"
        raise ContractError(msg)
    for profile, scorers in profiles.items():
        if not isinstance(profile, str) or not profile or not isinstance(scorers, list) or not scorers:
            msg = "Each scorer profile needs a name and nonempty model list"
            raise ContractError(msg)
        names = [_scorer(value)["name"] for value in scorers]
        if len(names) != len(set(names)):
            msg = "Scorer names must be unique within their profile"
            raise ContractError(msg)
    if quality.get("profile") not in profiles:
        msg = "Selected quality profile has no model configuration"
        raise ContractError(msg)
    selected = profiles[quality["profile"]]
    revisions = {value["name"]: {"model_id": value["model_id"], "revision": value["revision"]} for value in selected}
    declared = quality.get("scoring_model_revisions")
    if declared is not None and declared != revisions:
        msg = "scoring_model_revisions disagree with the selected scorer profile"
        raise ContractError(msg)
    quality["scoring_model_revisions"] = revisions
    for key in ("tokenizer_id", "tokenizer_revision"):
        if quality.get(key) != config["tokenization"].get(key):
            msg = "Qwen quality token counting and training tokenization must use the same fixed assets"
            raise ContractError(msg)


def model_choices(config: dict) -> dict:
    """Planning surface only: weights, hashes, policies and runtime remain independently checked."""
    return {
        "quality": config["quality"].get("scoring_model_revisions"),
        "embedding": {key: value for key, value in config["domains"].items() if key.startswith("embedding_")},
        "training_tokenizer": {
            key: config["tokenization"].get(key) for key in ("tokenizer_id", "tokenizer_revision", "eod_token_id")
        },
        "base_checkpoint": {key: config["mix"].get(key) for key in ("base_checkpoint", "base_checkpoint_revision")},
        "asset_bytes_verified": False,
        "model_execution_verified": False,
    }
