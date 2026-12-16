# SPDX-License-Identifier: Apache-2.0
"""Bounded CPU reference for golden comparisons; never the main NeMo executor."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
from curator_pretrain.core.contracts import MARIN_COMMIT, ArtifactRef, ContractError
from curator_pretrain.core.labels import decision_record
from curator_pretrain.orchestration.tracked_run import TrackedRun
from curator_pretrain.registry.profiles import common_policy, source_profile
from curator_pretrain.stages.s01_normalize.source_adapter import (
    normalize_records,
    require_normalization_partition,
    require_normalized_output,
)
from curator_pretrain.stages.s01_normalize.source_adapter import read_raw_records as _read_raw
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory as _source_inventory
from curator_pretrain.stages.s01_normalize.source_readers import ReaderOptions
from curator_pretrain.stages.s02_curation.dedup import (
    MinHashParams,
    cluster_candidates,
    mark_exact,
    minhash_attributes,
    select_dedup_preview,
    verify_candidates,
)

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot


def _lineage(snapshot: Snapshot, input_ref: ArtifactRef, rows: list[dict[str, Any]], role: str = "data") -> None:
    snapshot.write_rows(
        "lineage",
        [
            {
                "input_artifact_id": input_ref.artifact_id,
                "input_manifest_sha256": input_ref.manifest_sha256,
                "input_record_id": row["trace_record_id"],
                "output_artifact_id": snapshot.application.artifact_id,
                "output_record_id": row["trace_record_id"],
                "output_role": role,
                "application_id": snapshot.application.application_id,
                "relation": "derived_from",
            }
            for row in rows
        ],
    )


def _merge_attributes(rows: list[dict[str, Any]], attributes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    mapping = {a["trace_record_id"]: a for a in attributes}
    if (
        len(attributes) != len(rows)
        or len(mapping) != len(rows)
        or set(mapping) != {r["trace_record_id"] for r in rows}
    ):
        msg = "Attributes are not a complete keyed mapping of the input records"
        raise ContractError(msg)
    return [{**row, **mapping[row["trace_record_id"]]} for row in rows]


class ReferencePipeline(TrackedRun):
    def __init__(self, config: dict[str, Any], *, resume_run_id: str | None = None):
        if any(config.get("extensions", {}).values()) or any(
            any(entry["settings"]["extensions"].values())
            for entry in config["resolved_domain_plan"]["effective_execution"].values()
        ):
            msg = "Contributor extensions use the NeMo main pipeline; run-reference supports the built-in CPU profile only"
            raise ContractError(msg)
        super().__init__(config, execution_mode="cpu_reference", resume_run_id=resume_run_id)

    def _normalize(self, source: dict[str, Any], raw: ArtifactRef) -> ArtifactRef:
        from curator_pretrain.registry.source_recipes import require_source_recipe, validate_source_scope
        from curator_pretrain.stages.s01_normalize.source_preparation import SourcePrepareFunction

        raw_manifest = self.store.verify(raw)
        provenance = raw_manifest["metadata"]
        profile = source_profile(self.config, source["source_id"])
        recipe = require_source_recipe(source)
        validate_source_scope(source, provenance["files"])
        if recipe["transform"].get("name") != "marin_source_preparation":
            msg = "Custom source components require the native NeMo pipeline, not run-reference"
            raise ContractError(msg)
        prepare = SourcePrepareFunction(recipe["transform"]["parameters"])
        require_normalization_partition(
            sum(item["bytes"] for item in provenance["files"]),
            profile["policy"]["normalize"]["target_partition_bytes"],
        )

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            rows, errors = normalize_records(
                (
                    (locator, prepare(payload, issue), None)
                    for locator, payload, issue in _read_raw(
                        self.store.root / raw.relative_path,
                        provenance["files"],
                        source=source,
                        options=ReaderOptions(snapshot.work.parent / "reader-cache"),
                    )
                ),
                source,
                provenance,
                self.max_records,
                policy=profile["policy"]["normalize"],
                profile=profile,
            )
            excluded = [row for row in errors if row["normalization_outcome"] == "reject"]
            errors = [row for row in errors if row["normalization_outcome"] == "error"]
            if profile["policy"]["normalize"]["dedup_mode"] == "exact":
                marks = {row["trace_record_id"]: row for row in mark_exact(rows)}
                excluded.extend(
                    {**row, "level": "L0", "reason_code": "normalize_exact_duplicate"}
                    for row in rows
                    if marks[row["trace_record_id"]]["exact_duplicate"]
                )
                rows = [row for row in rows if not marks[row["trace_record_id"]]["exact_duplicate"]]
            rows.sort(key=lambda row: (row["trace_content_hash"], row["trace_record_id"]))
            snapshot.write_rows("data", rows)
            snapshot.write_rows("errors", errors)
            snapshot.write_rows("rejected", excluded)
            if errors:
                msg = (
                    "Source parsing/construction errors prevent L1 publication; evidence remains in the failed attempt"
                )
                raise ContractError(msg)
            decisions = [decision_record(r, raw, "keep", "source_record_accepted") for r in rows]
            decisions += [decision_record(r, raw, "reject", r["reason_code"]) for r in excluded]
            decisions = [{**row, "level": "L0", "id": None, "trace_content_hash": None} for row in decisions]
            snapshot.write_rows("decisions", decisions)
            _lineage(snapshot, raw, rows)
            _lineage(snapshot, raw, errors, "errors")
            _lineage(snapshot, raw, excluded, "rejected")
            _lineage(snapshot, raw, decisions, "decisions")
            require_normalized_output(
                len(rows) + len(errors) + len(excluded), len(rows), source.get("text_field", "text")
            )
            return {
                "level": "L1",
                "normalization_status": "completed",
                "input_records": len(rows) + len(errors) + len(excluded),
                "error_records": len(errors),
                "source_id": source["source_id"],
                "raw_parent_artifact_id": raw.artifact_id,
                "processing_profile": profile,
                "normalization_order_status": "completed",
            }

        parameters = {
            key: source.get(key) for key in ("source_id", "text_field", "id_field", "language", "data_types")
        }
        parameters["processing_profile"] = profile
        parameters["reader"] = source["reader"]
        parameters["source_recipe"] = source["resolved_source_recipe"]
        parameters["sublabel_policy"] = source["resolved_sublabel_profile"]
        return self._execute("normalize:" + source["source_id"], parameters, (raw,), apply)

    def _run(self, until: str) -> dict[str, Any]:
        if until not in {"ingest", "normalize", "exact", "verify"}:
            msg = "The executable boundary is ingest/normalize/exact/verify; downstream execution is gated"
            raise ContractError(msg)
        input_bytes = sum(Path(name).stat().st_size for source in self.config["sources"] for name in source["files"])
        if input_bytes > self.max_input_bytes:
            msg = "Bounded byte limit exceeded; use the distributed deployment path"
            raise ContractError(msg)
        inventories = [_source_inventory(source) for source in self.config["sources"]]
        if sum(item["bytes"] for items in inventories for item in items) > self.max_input_bytes:
            msg = "Bounded byte limit exceeded; use the distributed deployment path"
            raise ContractError(msg)
        raw_refs, normalized = [], []
        for source, inventory in zip(self.config["sources"], inventories, strict=True):
            raw = self._ingest(source, inventory)
            raw_refs.append(raw)
            if until == "ingest":
                continue
            normalized.append(self._normalize(source, raw))
        if until == "ingest":
            return self._finish(raw_refs, "stopped_after_ingest")
        if until == "normalize":
            return self._finish(normalized, "stopped_after_normalize")

        def merge(snapshot: Snapshot) -> dict[str, Any]:
            count = 0
            for ref in normalized:
                rows = self.store.read_rows(ref)
                count += len(rows)
                if count > self.max_records:
                    msg = "Combined sources exceed the bounded record limit"
                    raise ContractError(msg)
                snapshot.write_rows("data", rows)
                _lineage(snapshot, ref, rows)
            return {"level": "L1", "normalization_status": "completed", "decontamination_status": "eval_pending"}

        union = self._execute(
            "merge_sources",
            {"source_order": sorted(s["source_id"] for s in self.config["sources"])},
            tuple(normalized),
            merge,
        )

        def exact(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(union)
            attrs = mark_exact(rows, normalized_order=True)
            snapshot.write_rows("data", _merge_attributes(rows, attrs))
            snapshot.write_rows("attributes", attrs)
            _lineage(snapshot, union, rows)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "reference_commit": MARIN_COMMIT,
                "decontamination_status": "eval_pending",
            }

        exact_ref = self._execute(
            "exact_mark",
            {"canonical_order": ["source_name", "normalized_content_id", "trace_record_id"]},
            (union,),
            exact,
        )
        if until == "exact":
            return self._finish([exact_ref], "stopped_after_exact")
        params = MinHashParams(**common_policy(self.config)["dedup"]["minhash"])

        def minhash(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(exact_ref)
            attrs = minhash_attributes(rows, params)
            snapshot.write_rows("data", _merge_attributes(rows, attrs))
            snapshot.write_rows("attributes", attrs)
            _lineage(snapshot, exact_ref, rows)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "reference_commit": MARIN_COMMIT,
                "decontamination_status": "eval_pending",
            }

        signature_ref = self._execute("minhash_lsh", asdict(params), (exact_ref,), minhash)

        def fuzzy(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(signature_ref)
            attrs = cluster_candidates(rows, self.store.read_rows(signature_ref, "attributes"))
            snapshot.write_rows("data", _merge_attributes(rows, attrs))
            snapshot.write_rows("attributes", attrs)
            _lineage(snapshot, signature_ref, rows)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "reference_commit": MARIN_COMMIT,
                "decontamination_status": "eval_pending",
                "cc_backend": "bounded_union_find",
            }

        candidate_ref = self._execute(
            "fuzzy_candidates", {"cc_backend": "bounded_union_find"}, (signature_ref,), fuzzy
        )
        verify_policy = common_policy(self.config)["dedup"]
        verify_params = ClusterDedupParams(**verify_policy["verification"])

        def verify(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(candidate_ref)
            attrs = verify_candidates(
                rows, self.store.read_rows(candidate_ref, "attributes"), verify_params, **verify_policy["limits"]
            )
            snapshot.write_rows("data", _merge_attributes(rows, attrs))
            snapshot.write_rows("attributes", attrs)
            _lineage(snapshot, candidate_ref, rows)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "reference_commit": MARIN_COMMIT,
                "decontamination_status": "eval_pending",
            }

        verified = self._execute(
            "fuzzy_verify",
            {"verification": verify_params.model_dump(), "limits": verify_policy["limits"]},
            (candidate_ref,),
            verify,
        )

        def preview(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(verified)
            kept, rejected, decisions = select_dedup_preview(rows)
            by_id = {row["trace_record_id"]: row for row in rows}
            decisions = [
                decision_record(by_id[row["trace_record_id"]], verified, row["decision"], row["reason_code"])
                for row in decisions
            ]
            snapshot.write_rows("data", kept)
            snapshot.write_rows("rejected", rejected)
            snapshot.write_rows("decisions", decisions)
            _lineage(snapshot, verified, kept)
            _lineage(snapshot, verified, rejected, "rejected")
            _lineage(snapshot, verified, decisions, "decisions")
            return {
                "level": "L1",
                "normalization_status": "completed",
                "decontamination_status": "eval_pending",
                "eligible_for_training": False,
                "policy": "marin_fuzzy_exemptions_v1",
            }

        result = self._execute("dedup_preview", {"policy": "marin_fuzzy_exemptions_v1"}, (verified,), preview)
        return self._finish([result], "eval_pending")
