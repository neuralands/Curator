# SPDX-License-Identifier: Apache-2.0
"""Sealed policy and validation tables; a completed file is not a passing experiment."""

from __future__ import annotations

import math
import re
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import (
    L3_ATTRIBUTE_COLUMNS,
    LEVEL_SCHEMA_VERSION,
    PROTECTED_COLUMNS,
    ContractError,
)
from curator_pretrain.stages.s03_quality_domains.quality import PercentilePolicy

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot

REPORT_TYPES = frozenset({"quality_policy", "domain_mapping", "validation_protocol", "validation_result"})
DOMAIN_COUNT = 20
MINIMUM_VALIDATION_SEEDS = 2


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def report_rows(snapshot: Snapshot) -> list[dict[str, Any]]:
    return [
        row
        for path in sorted((snapshot.work / "reports").glob("*.parquet"))
        for row in pq.ParquetFile(path).read().to_pylist()
    ]


def resolve_report(
    store: ArtifactStore, identity: str, report_type: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    ref = store.resolve(identity)
    manifest = store.verify(ref)
    require(
        manifest["metadata"].get("artifact_kind") == "report"
        and manifest["metadata"].get("report_type") == report_type,
        f"Expected a sealed {report_type} report, not an unchecked artifact ID",
    )
    return manifest, store.read_rows(ref, "reports")


def quality_policies(metadata: dict[str, Any]) -> list[tuple[str, PercentilePolicy]]:
    scorers = metadata.get("scorers", [])
    require(
        isinstance(scorers, list) and bool(scorers),
        "A quality policy needs actual scorer identities and percentile policies",
    )
    policies = []
    for scorer in scorers:
        require(
            all(
                isinstance(scorer.get(key), str) and scorer[key]
                for key in ("model_id", "model_revision", "score_field")
            ),
            "Each quality scorer needs model ID, revision and its raw-score field",
        )
        require(
            scorer.get("score_direction") == "higher_is_better",
            "Bucket input scores must explicitly use a higher-is-better quality direction",
        )
        reserved = (
            PROTECTED_COLUMNS
            | L3_ATTRIBUTE_COLUMNS
            | {"text", "id", "data_types", "language", "input_ids", "token_count"}
        ) - {"quality_score"}
        require(
            scorer["score_field"] not in reserved and not scorer["score_field"].startswith("trace_"),
            "A raw quality score cannot overwrite identity, text, bucket, token or domain labels",
        )
        policies.append((scorer["score_field"], PercentilePolicy(**scorer["percentile_policy"])))
    require(all(policy.percentiles for _, policy in policies), "Quality policies need actual percentile cut points")
    require(len({field for field, _ in policies}) == len(policies), "Quality raw-score fields must be distinct")
    require(
        all(policy.percentiles == policies[0][1].percentiles for _, policy in policies),
        "Ensembled scorers must use the same percentile axes",
    )
    require(
        metadata.get("bucket_aggregation") == ("single" if len(policies) == 1 else "max"),
        "Quality aggregation must explicitly select one scorer or the max of comparable buckets",
    )
    require(
        all(policy.tokenizer_id.startswith("Qwen/") for _, policy in policies),
        "Percentile token weighting must use the fixed Qwen counting tokenizer",
    )
    return policies


def domain_mapping(metadata: dict[str, Any], rows: list[dict[str, Any]]) -> dict[int, str]:
    domains, fine = metadata.get("domain_ids", []), metadata.get("fine_clusters")
    require(
        isinstance(domains, list)
        and len(domains) == DOMAIN_COUNT
        and len(set(domains)) == DOMAIN_COUNT
        and all(isinstance(value, str) and value for value in domains),
        "Domain mapping must declare exactly twenty distinct semantic domain IDs",
    )
    require(
        isinstance(fine, int) and not isinstance(fine, bool) and fine >= len(domains),
        "Domain mapping must declare its fine-cluster count",
    )
    require(
        all(
            isinstance(row.get("cluster_id"), int)
            and not isinstance(row["cluster_id"], bool)
            and row.get("domain_id") in domains
            for row in rows
        ),
        "Invalid fine-cluster/domain mapping rows",
    )
    mapping = {row["cluster_id"]: row["domain_id"] for row in rows}
    require(
        len(mapping) == len(rows) and set(mapping) == set(range(fine)) and set(mapping.values()) == set(domains),
        "Every fine cluster must map once, covering all twenty domains",
    )
    require(
        all(
            isinstance(metadata.get(key), str) and metadata[key]
            for key in ("embedding_model_id", "embedding_model_revision", "mapping_version")
        ),
        "Domain mapping must freeze encoder and mapping versions",
    )
    require(
        metadata.get("method") == "marin_spherical_kmeans_cosine_average_linkage"
        and bool(metadata.get("clustering_parameters")),
        "Domain mapping must freeze Marin method and effective parameters",
    )
    return mapping


def _validate_protocol(
    metadata: dict[str, Any], rows: list[dict[str, Any]], parents: dict[str, dict[str, Any]]
) -> None:
    if metadata.get("protocol_status") == "draft":
        return
    require(metadata.get("protocol_status") == "sealed", "A validation protocol is draft or sealed")
    seeds = metadata.get("seeds", [])
    require(
        isinstance(seeds, list)
        and len(seeds) >= MINIMUM_VALIDATION_SEEDS
        and len(set(seeds)) == len(seeds)
        and all(isinstance(seed, int) and not isinstance(seed, bool) for seed in seeds),
        "Acceptance requires at least two preregistered independent seeds",
    )
    budget = metadata.get("effective_token_budget")
    require(
        isinstance(budget, int) and not isinstance(budget, bool) and budget > 0,
        "A sealed validation protocol needs a positive effective token budget",
    )
    require(
        all(
            isinstance(metadata.get(key), str) and metadata[key]
            for key in (
                "base_checkpoint_id",
                "base_checkpoint_revision",
                "qwen_tokenizer_id",
                "qwen_tokenizer_revision",
            )
        ),
        "Acceptance must freeze the base checkpoint and Qwen tokenizer",
    )
    require(metadata["qwen_tokenizer_id"].startswith("Qwen/"), "Validation token accounting must use Qwen")
    require(
        bool(rows) and len({row.get("metric_id") for row in rows}) == len(rows),
        "Acceptance criteria need distinct metric IDs",
    )
    for row in rows:
        require(
            isinstance(row.get("metric_id"), str)
            and bool(row["metric_id"])
            and row.get("operator") in {">=", "<="}
            and row.get("criterion_role") in {"target_gain", "regression_guardrail"}
            and isinstance(row.get("unit"), str)
            and bool(row["unit"])
            and isinstance(row.get("threshold"), (int, float))
            and not isinstance(row["threshold"], bool)
            and math.isfinite(row["threshold"]),
            "Every criterion needs a defined metric, direction, finite threshold, role and unit",
        )
    require(
        {row["criterion_role"] for row in rows} == {"target_gain", "regression_guardrail"},
        "Acceptance must preregister target gains and regression tolerances",
    )
    _validate_eval_scope(metadata, parents)


def _validate_eval_scope(metadata: dict[str, Any], parents: dict[str, dict[str, Any]]) -> None:
    checksum = metadata.get("evaluation_manifest_sha256")
    require(
        isinstance(checksum, str) and re.fullmatch(r"[a-f0-9]{64}", checksum) is not None,
        "Passing evaluation needs the consumed sealed eval-manifest SHA-256",
    )
    for identity in metadata["subject_artifact_ids"]:
        subject = parents[identity]["metadata"]
        require(
            subject.get("artifact_kind", "corpus") == "corpus"
            and subject.get("level") in {"L3", "L4"}
            and subject.get("evaluation_manifest_sha256") == checksum,
            "Model validation subjects must be the actual L3/L4 cohorts under the same eval version",
        )


def _validate_result(
    snapshot: Snapshot, metadata: dict[str, Any], rows: list[dict[str, Any]], parents: dict[str, dict[str, Any]]
) -> None:
    from curator_pretrain.core.validation import CHECKS

    status, kind = metadata.get("validation_status"), metadata.get("validation_kind")
    require(
        status in {"not_run", "eval_pending", "failed", "passed"} and kind in CHECKS,
        "Unknown validation status or kind",
    )
    if status != "passed":
        return
    protocol_id = metadata.get("validation_protocol_artifact_id")
    require(protocol_id in parents, "A passing result must consume its sealed preregistered protocol")
    protocol, criteria = resolve_report(snapshot.store, protocol_id, "validation_protocol")
    policy = protocol["metadata"]
    require(
        policy.get("protocol_status") == "sealed"
        and policy.get("validation_kind") == kind
        and set(policy["subject_artifact_ids"]) == set(metadata["subject_artifact_ids"]),
        "Result and protocol must cover the same validation kind and frozen subjects",
    )
    require(
        metadata.get("evaluation_manifest_sha256") == policy.get("evaluation_manifest_sha256"),
        "Validation eval version changed",
    )
    _validate_eval_scope(metadata, parents)
    checks = [row for row in rows if row.get("row_type") == "check"]
    require(
        len({row.get("check_id") for row in checks}) == len(checks)
        and set(CHECKS[kind]) <= {row.get("check_id") for row in checks}
        and all(row.get("status") == "passed" for row in checks),
        "Every required validation check must actually pass",
    )
    measurements = [row for row in rows if row.get("row_type") == "metric"]
    actual = {(row.get("metric_id"), row.get("seed")): row for row in measurements}
    expected = {(criterion["metric_id"], seed) for criterion in criteria for seed in policy["seeds"]}
    require(
        len(actual) == len(measurements) and set(actual) == expected,
        "Every preregistered metric must have one observation per seed",
    )
    for criterion in criteria:
        for seed in policy["seeds"]:
            row = actual[criterion["metric_id"], seed]
            value = row.get("observed")
            require(
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
                and row.get("unit") == criterion["unit"],
                "Validation observations must be finite with declared units",
            )
            passed = (
                value >= criterion["threshold"] if criterion["operator"] == ">=" else value <= criterion["threshold"]
            )
            require(passed, "A recorded metric violates its preregistered acceptance threshold")


def validate_report(snapshot: Snapshot, metadata: dict[str, Any]) -> None:
    require(
        metadata.get("level_schema_version") == LEVEL_SCHEMA_VERSION
        and metadata.get("level") is None
        and metadata.get("report_schema_version") == "1.0"
        and metadata.get("report_type") in REPORT_TYPES,
        "Reports are ungraded artifacts with an explicit report schema and type",
    )
    require(
        not (snapshot.work / "data").exists()
        and not (snapshot.work / "raw").exists()
        and (snapshot.work / "reports").is_dir(),
        "Reports store Parquet result tables, not a retagged corpus",
    )
    parents = {ref.artifact_id: snapshot.store.verify(ref) for ref in snapshot.application.inputs}
    subjects = metadata.get("subject_artifact_ids", [])
    require(
        isinstance(subjects, list)
        and bool(subjects)
        and len(set(subjects)) == len(subjects)
        and set(subjects) <= set(parents),
        "Reports must consume all their named frozen subjects",
    )
    rows = report_rows(snapshot)
    kind = metadata["report_type"]
    if kind == "quality_policy":
        policies = quality_policies(metadata)
        expected = [
            (scorer["model_id"], p, t)
            for scorer, (_, policy) in zip(metadata["scorers"], policies, strict=True)
            for p, t in zip(policy.percentiles, policy.thresholds, strict=True)
        ]
        require(
            sorted((row["model_id"], row["percentile"], row["threshold"]) for row in rows) == sorted(expected),
            "Quality policy tables must contain the actual frozen percentile thresholds",
        )
        require(
            all(
                policy.reference_artifact_id in parents
                and parents[policy.reference_artifact_id]["metadata"].get("level") == "L2"
                for _, policy in policies
            ),
            "Quality reference Pools must be actual consumed L2 corpora",
        )
    elif kind == "domain_mapping":
        domain_mapping(metadata, rows)
    elif kind == "validation_protocol":
        _validate_protocol(metadata, rows, parents)
    else:
        _validate_result(snapshot, metadata, rows, parents)
