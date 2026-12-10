# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ArtifactRef, ContractError, require_eval
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.registry.profiles import common_policy, source_profile
from curator_pretrain.stages.s01_normalize.source_adapter import (
    cleaned_level,
    nonempty_text,
)

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot


class CurationOperations:
    """Compose the existing native stages at this boundary."""

    def _clean(self, source: dict[str, Any], parent: ArtifactRef) -> ArtifactRef:
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from curator_pretrain.core.labels import KEEP_FIELD
        from curator_pretrain.stages.s02_curation.cleaning_stages import ClearRuleSignals
        from curator_pretrain.stages.s02_curation.dedup import content_id

        cleaner = self.components["cleaner"][0]
        if not self.config.get("extensions", {}).get("cleaner"):
            profile = self.store.verify(parent)["metadata"].get("processing_profile") or source_profile(
                self.config, source["source_id"]
            )
            cleaner = replace(
                cleaner,
                parameters={"max_whitespace_run_chars": profile["policy"]["normalize"]["max_whitespace_run_chars"]},
            )
        namespace = f"{source['source_id']}:{parent.artifact_id}"
        changed = self._map(
            "nemo_clean_transform:" + namespace,
            parent,
            [
                ClearRuleSignals(),
                *cleaner.build(),
                Score(score_fn=content_id, score_field="id"),
                Modify(modifier_fn=str, input_fields="id", output_fields="trace_content_hash"),
                Modify(modifier_fn=cleaned_level, input_fields="level"),
            ],
            {"component": cleaner.describe()},
        )
        for index, component in enumerate(self.components["after_clean"]):
            changed = self._map(
                f"nemo_after_clean:{namespace}:{index}:{component.spec.name}@{component.spec.version}",
                changed,
                [
                    *component.build(),
                    Score(score_fn=content_id, score_field="id"),
                    Modify(modifier_fn=str, input_fields="id", output_fields="trace_content_hash"),
                    Modify(modifier_fn=cleaned_level, input_fields="level"),
                ],
                {"component": component.describe()},
            )
        rules = self.components["rules"]
        if rules:
            changed = self._map(
                "nemo_clean_rules:" + namespace, changed, rules[0].build(), {"component": rules[0].describe()}
            )
            from curator_pretrain.stages.s02_curation.rules import DECISION_FIELD, decision_keep, decision_reason

            mark_stages = [
                Score(
                    score_fn=[decision_keep, decision_reason],
                    text_field=[DECISION_FIELD, DECISION_FIELD],
                    score_field=[KEEP_FIELD, "trace_selection_reason"],
                )
            ]
        else:
            mark_stages = [Modify(modifier_fn=nonempty_text, input_fields="text", output_fields=KEEP_FIELD)]
        policy = {"rule": "nonempty_text", "rules": rules[0].describe() if rules else None}
        marked = self._map(
            "nemo_clean_mark:" + namespace,
            changed,
            mark_stages,
            policy,
        )
        return self._select(
            "nemo_clean_select:" + namespace,
            marked,
            policy,
            {
                "source_id": source["source_id"],
                "deduplication_status": "not_run",
                "decontamination_status": "eval_pending",
                "rule_policy": policy,
            },
            reason_field="trace_selection_reason" if rules else None,
        )

    def _exact(self, parent: ArtifactRef, namespace: str) -> ArtifactRef:
        from curator_pretrain.stages.s02_curation.file_detection import (
            EXACT_SCHEMA,
            DetectionIndex,
            exact_attributes,
            native_exact,
        )

        native = common_policy(self.config)["dedup"].get("implementation") == "nemo"

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            settings = partitioned_settings(self.config["execution"])
            index = DetectionIndex(
                snapshot.work.parent / "scratch" / "exact",
                cache_kib=self.config["artifact_io"]["sqlite_cache_kib"],
                quota_bytes=settings["spill_quota_bytes"],
            )
            try:
                index.prepare(
                    self.store,
                    parent,
                    normalized=False,
                    source_priority=tuple(self.config.get("dedup", {}).get("source_priority", [])),
                )
                native_exact(
                    index,
                    target_bytes=settings["batch_decoded_bytes"],
                    shard_rows=self.config["artifact_io"]["partition_shard_rows"],
                    precomputed=not native,
                )
                index.add_attributes(exact_attributes(index))
                self._join_detection_files(snapshot, parent, index.export(snapshot, EXACT_SCHEMA))
            finally:
                index.close()
            return {
                "level": "L1",
                "normalization_status": "completed",
                "eligible_for_training": False,
                "processing_role": "exact_detection",
                "selection_status": "pending",
            }

        return self._execute(
            namespace,
            {
                "hash": "md5" if native else "xxh3_128",
                "canonical_order": ["source_id", "file_order", "row_group", "row_index", "trace_record_id"],
            },
            (parent,),
            apply,
        )

    def _dedup(self, parent: ArtifactRef, reference: ArtifactRef) -> ArtifactRef:
        from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
        from curator_pretrain.stages.s02_curation.dedup import MinHashParams, verify_candidates

        policy = common_policy(self.config)["dedup"]
        global_evidence = self.store.verify(parent)["metadata"].get("global_exact_evidence_artifact_id")
        if self.config.get("resolved_domain_plan") and not global_evidence:
            msg = "Domain Fuzzy requires the completed common Global Exact selection"
            raise ContractError(msg)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            if (
                policy.get("implementation") == "nemo"
                or partitioned_settings(self.config["execution"])["data_mode"] == "partitioned"
            ):
                self._file_dedup(snapshot, parent, policy)
                return {
                    "level": "L1",
                    "normalization_status": "completed",
                    "deduplication_status": "completed",
                    "dedup_reference_pool_artifact_id": reference.artifact_id,
                    "processing_role": "dedup_detection",
                    "selection_status": "pending",
                    "decontamination_status": "eval_pending",
                    "eligible_for_training": False,
                    "detection_storage": "copartitioned_dense_occurrence_attributes",
                }
            from curator_pretrain.stages.s02_curation.marin_nemo import candidate_attributes, exact_attributes

            rows = self.store.read_rows(parent)
            exact = {
                a["trace_record_id"]: a
                for a in exact_attributes(
                    rows, snapshot.work.parent / "scratch" / "native-exact", normalized_order=True
                )
            }
            candidates = candidate_attributes(
                rows, snapshot.work.parent / "scratch" / "native-fuzzy", MinHashParams(**policy["minhash"])
            )
            verified = verify_candidates(
                rows, candidates, ClusterDedupParams(**policy["verification"]), **policy["limits"]
            )
            rows_by_id = {row["trace_record_id"]: row for row in rows}
            attributes = []
            for value in verified:
                identity = value["trace_record_id"]
                value.update(exact[identity])
                row = rows_by_id[identity]
                keep_fuzzy = row.get("trace_keep_fuzzy_duplicates")
                if keep_fuzzy is None:
                    keep_fuzzy = source_profile(self.config, row["trace_source_id"])["policy"]["dedup"][
                        "keep_fuzzy_duplicates"
                    ]
                reason = (
                    "exact_duplicate"
                    if value["exact_duplicate"]
                    else (
                        "fuzzy_duplicate"
                        if value["fuzzy_duplicate"] and not keep_fuzzy
                        else "fuzzy_retained_by_profile"
                        if value["fuzzy_duplicate"]
                        else "not_marked_duplicate"
                    )
                )
                value.update(
                    {
                        "trace_clean_keep": reason not in {"exact_duplicate", "fuzzy_duplicate"},
                        "trace_selection_reason": reason,
                        "fuzzy_retained_by_profile": bool(keep_fuzzy),
                    }
                )
                attributes.append(value)
            self._join_detection(snapshot, parent, attributes)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "deduplication_status": "completed",
                "dedup_reference_pool_artifact_id": reference.artifact_id,
                "processing_role": "dedup_detection",
                "selection_status": "pending",
                "decontamination_status": "eval_pending",
                "eligible_for_training": False,
            }

        dedup_name = "nemo_native_dedup" if policy.get("implementation") == "nemo" else "nemo_marin_dedup"
        marked = self._execute(
            dedup_name,
            {
                "policy": policy,
                "reference_pool": reference.to_dict(),
                "exact_order": "source_normalized_content_trace",
            },
            (parent,),
            apply,
        )
        if self.components.get("substring"):
            from curator_pretrain.stages.s02_curation.substring_contract import SubstringBoundary

            component = self.components["substring"][0]
            marked = self._map(
                "nemo_substring_map",
                marked,
                [SubstringBoundary(), *component.build(), SubstringBoundary(finalize=True)],
                {"component": component.describe()},
                metadata={
                    "processing_role": "dedup_detection",
                    "deduplication_status": "completed",
                    "dedup_reference_pool_artifact_id": reference.artifact_id,
                },
            )
        return self._select(
            dedup_name + "_select",
            marked,
            {"policy": policy},
            {
                "deduplication_status": "completed",
                "dedup_reference_pool_artifact_id": reference.artifact_id,
                "dedup_evidence_artifact_id": marked.artifact_id,
                **({"global_exact_evidence_artifact_id": global_evidence} if global_evidence else {}),
                "decontamination_status": "eval_pending",
            },
            reason_field="trace_selection_reason",
        )

    def _file_dedup(self, snapshot: Snapshot, parent: ArtifactRef, policy: dict[str, Any]) -> None:
        from curator_pretrain.stages.s02_curation.file_detection import (
            FUZZY_SCHEMA,
            DetectionIndex,
            legacy_fuzzy,
            native_exact,
            verify_file_clusters,
        )

        settings = partitioned_settings(self.config["execution"])
        index = DetectionIndex(
            snapshot.work.parent / "scratch" / "dedup",
            cache_kib=self.config["artifact_io"]["sqlite_cache_kib"],
            quota_bytes=settings["spill_quota_bytes"],
        )
        profiles = {}

        def keep_fuzzy(row: dict) -> bool:
            value = row.get("trace_keep_fuzzy_duplicates")
            if value is not None:
                return bool(value)
            source = row["trace_source_id"]
            if source not in profiles:
                profiles[source] = source_profile(self.config, source)["policy"]["dedup"]["keep_fuzzy_duplicates"]
            return profiles[source]

        try:
            arguments = {
                "target_bytes": settings["batch_decoded_bytes"],
                "shard_rows": self.config["artifact_io"]["partition_shard_rows"],
            }
            if policy.get("implementation") == "nemo":
                from curator_pretrain.stages.s02_curation.native_dedup import (
                    NATIVE_SCHEMA,
                    native_attributes,
                    native_fuzzy,
                )

                index.prepare(
                    self.store,
                    parent,
                    normalized=True,
                    source_priority=tuple(self.config.get("dedup", {}).get("source_priority", [])),
                )
                native_exact(index, **arguments)
                native_fuzzy(index, policy, **arguments)
                native_attributes(index, keep_fuzzy)
                schema = NATIVE_SCHEMA
            else:
                cap, verification = policy["minhash"]["text_cap_chars"], policy["limits"]["maximum_document_chars"]
                index.prepare(
                    self.store,
                    parent,
                    normalized=True,
                    include_text=True,
                    text_cap=max(cap, verification) if cap is not None else None,
                    verification_chars=verification,
                )
                native_exact(index, precomputed=True, **arguments)
                legacy_fuzzy(index, policy, **arguments)
                verify_file_clusters(index, policy, keep_fuzzy)
                schema = FUZZY_SCHEMA
            self._join_detection_files(snapshot, parent, index.export(snapshot, schema))
        finally:
            index.close()

    def _decontam(self, parent: ArtifactRef, sample: ArtifactRef, reference: ArtifactRef) -> ArtifactRef:  # noqa: PLR0915
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from curator_pretrain.core.contracts import file_sha256
        from curator_pretrain.stages.s02_curation.decontamination import (
            build_eval_index,
            common_feature_drop_sets,
            contamination_reason,
            keep_uncontaminated,
            load_bloom,
            marker,
            normalized_df_inputs,
            normalized_df_sample,
        )

        evaluation = require_eval(self.config.get("eval_manifest"), catalog_path=self.config.get("eval_catalog"))
        if evaluation["catalog_sha256"] != self.config["eval_catalog_sha256"]:
            msg = "Evaluation catalog changed after configuration was frozen"
            raise ContractError(msg)
        if evaluation["manifest_sha256"] != self.config.get("eval_manifest_sha256"):
            msg = "Evaluation manifest changed after configuration was frozen"
            raise ContractError(msg)
        policy = common_policy(self.config)["decontamination"]
        dedup_evidence = self.store.verify(parent)["metadata"]["dedup_evidence_artifact_id"]
        global_evidence = self.store.verify(parent)["metadata"].get("global_exact_evidence_artifact_id")
        df_sources = normalized_df_inputs(self.store, sample)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            cache = build_eval_index(
                evaluation,
                snapshot.work / "eval-index",
                policy,
                self._executor(),
                batch_rows=self.config["resolved_stage_parameters"]["parameters"]["eval_reference"]["batch_rows"],
            )
            samples = normalized_df_sample(self.store, df_sources, policy["common_features"]["global_sample_docs"])
            settings = partitioned_settings(self.config["execution"])
            if policy.get("backend", "cpu") == "cuda":
                from curator_pretrain.stages.s02_curation.gpu_decontamination.df import build_df

                drops = build_df(self.store, df_sources, cache, policy, snapshot)
            elif settings["data_mode"] == "partitioned":
                from nemo_curator.stages.text.io.writer.parquet import ParquetWriter

                from curator_pretrain.infra.external_sort import table_batches
                from curator_pretrain.stages.s02_curation.file_common_features import (
                    EVIDENCE_SCHEMA,
                    CommonFeatureIndex,
                )

                counter = CommonFeatureIndex(
                    snapshot.work.parent / "scratch" / "common-features",
                    policy,
                    cache_kib=self.config["artifact_io"]["sqlite_cache_kib"],
                    quota_bytes=settings["spill_quota_bytes"],
                )
                try:
                    counter.build(samples, load_bloom(str(cache), file_sha256(cache)))
                    drops = counter.drop_files()
                    path = counter.folder / "common-feature-evidence.parquet"
                    ParquetWriter(path=str(counter.folder), write_kwargs={"compression": "zstd"}).write_batches(
                        table_batches(
                            counter.evidence(), EVIDENCE_SCHEMA, self.config["artifact_io"]["parquet_batch_rows"]
                        ),
                        str(path),
                        schema=EVIDENCE_SCHEMA,
                    )
                    snapshot.import_parquet("attributes", path, file_sha256(path))
                finally:
                    counter.close()
            else:
                drops, evidence = common_feature_drop_sets(samples, load_bloom(str(cache), file_sha256(cache)), policy)
                snapshot.write_rows("attributes", evidence)
            if policy.get("backend", "cpu") == "cuda":
                from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import GPUDecontaminationStage

                computations = [GPUDecontaminationStage(str(cache), file_sha256(cache), policy, drops)]
            else:
                computations = [
                    Modify(
                        modifier_fn=marker(cache, policy, drops),
                        input_fields=[["text", "trace_source_id"]],
                        output_fields="trace_decon_result",
                    ),
                    Score(
                        score_fn=[keep_uncontaminated, contamination_reason],
                        text_field=["trace_decon_result", "trace_decon_result"],
                        score_field=["trace_clean_keep", "trace_selection_reason"],
                    ),
                ]
            stages = self._frame_stages(snapshot, parent, [*computations, self._writer(snapshot, parent.artifact_id)])
            outputs = self._run_tasks(snapshot, self._artifact_tasks((parent,)), stages)
            if policy.get("backend", "cpu") == "cuda":
                kernels = {
                    str(task._metadata.get("gpu_decontamination_kernel")): task._metadata.get(
                        "gpu_decontamination_kernel"
                    )
                    for task in outputs
                }
                snapshot.write_rows(
                    "reports",
                    [
                        {"backend": "cuda", "kernel": value, "validation_status": "executed_not_acceptance"}
                        for value in kernels.values()
                        if value
                    ],
                )
            if snapshot.counts["data"] != self.store.verify(parent)["counts"]["data"]:
                msg = "Decontamination must emit a result for every deduplicated input"
                raise ContractError(msg)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "deduplication_status": "completed",
                "decontamination_status": "detected",
                "decontamination_backend": policy.get("backend", "cpu"),
                "processing_role": "decontamination_detection",
                "df_normalized_source_artifact_ids": [ref.artifact_id for ref in df_sources],
                "selection_status": "pending",
                "eligible_for_training": False,
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
            }

        marked = self._execute(
            "nemo_marin_decontamination",
            {
                "policy": policy,
                "eval_manifest": evaluation,
                "sample_pool": sample.to_dict(),
                "reference_pool": reference.to_dict(),
                "df_normalized_source_artifact_ids": [ref.artifact_id for ref in df_sources],
            },
            tuple({ref.artifact_id: ref for ref in (parent, sample, *df_sources)}.values()),
            apply,
        )
        return self._select(
            "nemo_marin_decontamination_select",
            marked,
            {"policy": policy},
            {
                "deduplication_status": "completed",
                "decontamination_status": "completed",
                "quality_scoring_status": "not_run",
                "clustering_status": "not_run",
                "dedup_reference_pool_artifact_id": reference.artifact_id,
                "dedup_evidence_artifact_id": dedup_evidence,
                "dedup_result_artifact_id": parent.artifact_id,
                "decontamination_evidence_artifact_id": marked.artifact_id,
                **({"global_exact_evidence_artifact_id": global_evidence} if global_evidence else {}),
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
            },
            reason_field="trace_selection_reason",
            output_level="L2",
        )
