# SPDX-License-Identifier: Apache-2.0
"""Validation plans are explicit requirements, not fabricated passing results."""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any

from curator_pretrain.core.contracts import (
    LEVEL_SCHEMA_VERSION,
    LEVELS,
    ContractError,
    EvalPendingError,
    level_requirements,
    require_eval,
)
from curator_pretrain.registry.domain_eval import execution_scope
from curator_pretrain.registry.eval_catalog import catalog_status
from curator_pretrain.registry.extensions import ACTIVE_SLOTS, SLOTS
from curator_pretrain.stages.s01_normalize.raw_formats import NORMALIZATION_FORMATS, raw_format

CHECKS = {
    "infrastructure": [
        "frozen_semantic_baseline",
        "native_backend_integration",
        "bounded_io_and_peak_memory",
        "shard_and_channel_conservation",
        "deterministic_normalized_layout_and_df",
        "failure_injection_and_recovery",
        "concurrency_and_shared_storage_stress",
        "independent_trial_queue_and_failure_isolation",
        "measured_throughput_tail_latency_and_resources",
    ],
    "tracking": [
        "immutable_reruns",
        "source_row_roundtrip",
        "rejected_records",
        "split_merge_lineage",
        "failure_resume",
        "concurrent_commit",
        "empty_snapshot",
        "tamper_detection",
        "level_schema_compatibility",
        "level_transition_gates",
    ],
    "adapter": [
        "pinned_source_registry_branch_and_subset",
        "construction_before_nonempty_hash_and_local_exact",
        "source_predicates_and_complete_exclusion_reasons",
        "original_payload_separate_from_constructed_text",
        "same_question_different_solution_preservation",
        "transcript_vs_chat_branch_isolation",
        "field_mapping",
        "original_id_retention",
        "malformed_records",
        "source_bytes",
        "l0_to_l1_normalization",
        "schema_and_counts",
        "restart_roundtrip",
    ],
    "cleaning": [
        "contract_and_lineage",
        "native_rule_thresholds_and_scopes",
        "complete_rule_rejection_evidence",
        "empty_outputs_and_signal_reset",
        "single_change_ablation",
        "source_language_length_controls",
        "paired_proxy",
        "repeat_seed",
        "scale_confirmation",
    ],
    "dedup": [
        "reference_golden_vectors",
        "cross_source_exact",
        "candidate_chain",
        "containment_boundary",
        "representative_survival",
        "large_cluster_limits",
        "source_exemptions",
        "false_positive_false_negative_audit",
        "paired_proxy",
    ],
    "decontamination": [
        "sealed_eval_manifest",
        "reference_feature_views",
        "short_record_exceptions",
        "common_feature_df",
        "literal_match_evidence",
        "positive_injections",
        "hard_negatives",
        "per_mechanism_precision_recall",
    ],
    "quality_classifier": [
        "score_schema_and_missing_values",
        "domain_and_language_audit",
        "real_qwen_token_weights",
        "frozen_reference_percentiles",
        "tied_scores",
        "bucket_inventory",
        "paired_proxy",
        "repeat_seed",
        "scale_confirmation",
    ],
    "domain_clustering": [
        "embedding_contract",
        "spherical_kmeans_parity",
        "cosine_average_linkage",
        "exactly_twenty_domains",
        "stable_assignments",
        "source_quality_length_coverage",
        "paired_proxy",
    ],
    "tokenizer": [
        "pinned_qwen_assets",
        "special_tokens_and_eod",
        "bin_idx_roundtrip",
        "document_token_lineage",
        "effective_token_accounting",
    ],
    "data_mix_structure": [
        "frozen_pool_and_domain_axes",
        "feasible_token_weights",
        "exposure_limits",
        "fixed_base_and_budget",
        "paired_proxy",
        "predictor_holdout",
        "proposal_retraining",
        "repeat_seed",
        "scale_confirmation",
    ],
    "new_data": [
        "full_stages_one_two_three",
        "source_and_quality_audit",
        "cross_pool_dedup",
        "sealed_eval_decontamination",
        "l2_requires_dedup_and_decontamination",
        "l3_requires_scoring_and_clustering",
        "paired_inclusion_cpt",
        "repeat_seed",
        "admission_report",
    ],
    "specialized_data": [
        "complete_l3_input",
        "specialized_type_and_provenance",
        "task_correctness_and_format",
        "source_quality_length_coverage",
        "acceptance_criteria_preregistered",
        "paired_proxy",
        "nonregression",
        "repeat_seed",
    ],
}
EVAL_DEPENDENT = frozenset(
    {
        "cleaning",
        "dedup",
        "decontamination",
        "quality_classifier",
        "domain_clustering",
        "data_mix_structure",
        "new_data",
        "specialized_data",
    }
)


def validation_plan(kind: str, eval_manifest: str | None = None) -> dict[str, Any]:
    if kind not in CHECKS:
        msg = f"Unknown component kind: {kind}"
        raise ContractError(msg)
    status, reference = "validation_not_run", None
    if kind in EVAL_DEPENDENT:
        try:
            reference = require_eval(eval_manifest)
        except EvalPendingError:
            status = "eval_pending"
    return {
        "kind": kind,
        "status": status,
        "evaluation_manifest_sha256": reference["manifest_sha256"] if reference else None,
        "checks": [{"name": name, "status": "not_run"} for name in CHECKS[kind]],
        "promotion_allowed": False,
        "experiment_controls": [
            "input_artifact_ids",
            "candidate_change",
            "code_and_dependency_fingerprints",
            "source_recipes_and_stage_parameters",
            "normalized_layout_and_df",
            "resources_storage_and_concurrency",
            "failure_recovery_policy",
        ]
        if kind in {"infrastructure", "tracking", "adapter"}
        else [
            "input_artifact_ids",
            "candidate_change",
            "base_checkpoint_revision",
            "qwen_tokenizer_revision",
            "effective_token_budget",
            "background_mix",
            "seed",
            "evaluation_protocol",
        ],
    }


def main_pipeline_plan(
    config: dict[str, Any], *, input_artifacts: list[str] | None = None, raw_artifacts: list[str] | None = None
) -> dict[str, Any]:
    if config.get("pipeline_mode"):
        from curator_pretrain.orchestration.plans import describe
        return describe(config)
    eval_reference = None
    if config.get("eval_manifest"):
        with contextlib.suppress(EvalPendingError):
            eval_reference = require_eval(config["eval_manifest"], catalog_path=config.get("eval_catalog"))
    scope = execution_scope(config)
    independent = scope["decision_order"] == "independent"
    diagnostic = scope["eval_mode"] == "diagnostic"
    pending = "eval_pending" if eval_reference is None else "integration_pending"
    if "evaluation" in config:
        domains = config["resolved_domain_plan"]["recipes"]
        frozen = config["frozen_policy_files"]
        if domains and all("seal:" + domain in frozen for domain in domains):
            pending = "domain_eval_unchecked"
    dedup = {
        "stage": 2,
        "name": "independent_attributes" if independent else "global_exact_then_fuzzy",
        "output_level_until_decontamination": "L1",
        "implementation": (
            "shared_md5_and_domain_fuzzy"
            if independent
            else "selected_profile_exact_minhash_lsh_connected_components_and_selection"
        ),
        "state": "diagnostic_only" if independent else "linux_gpu_integration_validation_pending",
        "native_defaults_are_marin_equivalent": False,
    }
    if independent:
        dedup["branches"] = {
            "independent.exact": ["prepared.merge"],
            "fuzzy.<domain>": ["domain_source_l1", "reference_pool"],
            "mark.<domain>": ["prepared.merge", "merge", "domain_eval"],
        }
        dedup["candidate_view"] = "fixed_l1" if input_artifacts else "cleaned_before_source_selection"
        dedup["join"] = "build.attributes"
    return {
        **scope,
        "execution_framework": "nemo_curator",
        "level_schema_version": LEVEL_SCHEMA_VERSION,
        "level_requirements": {level: level_requirements(level) for level in sorted(LEVELS)},
        "l2_reference_scope": "frozen original dataset Pool and sealed user evaluation manifest",
        "executable_boundaries": {
            "ingest": "L0",
            "normalize": "L1",
            "clean": "deprecated_merged_L1_view",
            "dedup": "attributes_only" if independent else "L1",
            "decontam": "diagnostic_L1" if diagnostic else "L2_if_all_gates_complete",
        },
        "source_submission_format": "upstream_native",
        "data_storage_format": {"L0": "upstream_native", "L1-L4": "parquet"},
        "normalization_readers": sorted(NORMALIZATION_FORMATS),
        "source_formats_basis": "configured_paths_only; preflight resolves any fixed L0 inventory",
        "source_formats": {
            source["source_id"]: [
                {
                    "path": path,
                    "format": raw_format(path),
                    "normalization_reader_available": raw_format(path) in NORMALIZATION_FORMATS,
                }
                for path in source["files"]
            ]
            for source in config["sources"]
        },
        "main_entrypoint": "run",
        "reference_entrypoint": "run-reference",
        "cpu_fallback": False,
        "input_mode": "fixed_l0" if raw_artifacts else "fixed_l1" if input_artifacts else "sources",
        "raw_artifacts": raw_artifacts or [],
        "input_artifacts": input_artifacts or [],
        "extension_slots": {"active": sorted(ACTIVE_SLOTS), "reserved": sorted(SLOTS - ACTIVE_SLOTS)},
        "configured_extensions": config.get("extensions", {}),
        "source_preparation": {
            source["source_id"]: source.get("resolved_source_recipe") for source in config["sources"]
        },
        "evaluation_status": pending,
        "evaluation_catalog": catalog_status(Path(config["eval_catalog"])),
        "processing_profiles_sha256": config["resolved_processing_profiles"]["file_sha256"],
        "stages": [
            {
                "stage": 1,
                "name": "ingest_source_prepare_clean_select_order",
                "level_transition": "L0 -> L1",
                "implementation": "nemo_base_reader_with_source_adapter",
                "state": "linux_integration_validation_pending",
                "reuse": [
                    "FilePartitioningStage",
                    "BaseFileReader",
                    "Modify",
                    "DocumentFilter",
                    "ExactDuplicateIdentification",
                    "ParquetReaderStage",
                    "ParquetWriter",
                    "Pipeline",
                ],
            },
            dedup,
            {
                "stage": 2,
                "name": "independent_diagnostic_selection" if independent else "decontamination_and_final_selection",
                "level_transition": (
                    "L1 -> L1 (diagnostic only)"
                    if diagnostic
                    else "L1 -> L2 only after completed dedup and decontamination"
                ),
                "implementation": (
                    "join_exact_fuzzy_and_decontamination_attributes"
                    if independent
                    else "marin_feature_kernel_in_nemo_modify_score_filter_with_union_manifest_gate"
                ),
                "state": pending,
            },
            {
                "stage": 3,
                "name": "quality_scoring_and_percentiles",
                "output": "ungraded quality attributes referencing unchanged L2; corpus publication waits for clustering",
                "implementation": "percentile_math_ready_model_adapter_pending",
                "state": "blocked_by_stage_2",
                "reuse": ["FineWebNemotronEduClassifier", "FineWebMixtralEduClassifier", "Score", "Filter"],
            },
            {
                "stage": 3,
                "name": "domain20_clustering_and_l3_join",
                "level_transition": "unscored/unclustered L2 -> L3 only after both quality and domain attributes are joined",
                "implementation": "marin_clustering_and_attribute_join_integration_pending",
                "state": "blocked_by_quality_attributes",
                "reuse": ["EmbeddingCreatorStage"],
            },
            {
                "stage": 4,
                "name": "qwen_tokenization_and_climb_mix",
                "input_level": "L3",
                "representations": ["text_parquet", "qwen_tokenized_parquet"],
                "tokenization_boundary": "after_joint_scoring_and_clustering; preserve_text_parent",
                "implementation": "inventory_and_proposals_ready_training_adapters_pending",
                "state": "blocked_by_stage_3",
                "reuse": ["MegatronTokenizerWriter", "CLIMB steps 5-8"],
            },
        ],
        "validation_branches": ["new_data", "cleaning", "quality_classifier", "data_mix_structure", "infrastructure"],
        "reference_eval_materials_auto_loaded": False,
        "l4_publication": "specialized validation evidence required; no automatic promotion",
    }
