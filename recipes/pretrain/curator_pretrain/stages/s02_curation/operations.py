# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ArtifactRef, ContractError, require_eval
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.registry.profiles import common_policy, source_profile

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot


class CurationOperations:
    """Compose the existing native stages at this boundary."""

    def _exact(self, parent: ArtifactRef, namespace: str, *, shared_md5: bool = False) -> ArtifactRef:
        from curator_pretrain.stages.s02_curation.file_detection import (
            EXACT_PROTECTION_SCHEMA,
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
                    shared_md5=shared_md5,
                    source_priority=tuple(self.config.get("dedup", {}).get("source_priority", [])),
                )
                native_exact(
                    index,
                    target_bytes=settings["batch_decoded_bytes"],
                    shard_rows=self.config["artifact_io"]["partition_shard_rows"],
                    precomputed=not native,
                    shared_md5=shared_md5,
                    compact_work_bytes=settings["compact_work_bytes"],
                    shuffle_pool_bytes=settings["native_shuffle_pool_bytes"],
                    session=self.native_session,
                )
                index.add_attributes(exact_attributes(index))
                self._join_detection_files(snapshot, parent, index.export(snapshot, EXACT_PROTECTION_SCHEMA))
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
                **({"native_keys": "sealed_finalized_text"} if shared_md5 else {}),
                "canonical_order": ["source_id", "file_order", "row_group", "row_index", "trace_record_id"],
            },
            (parent,),
            apply,
        )

    def _dedup(self, parent: ArtifactRef, reference: ArtifactRef, *, fuzzy_only: bool = False) -> ArtifactRef:
        from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
        from curator_pretrain.stages.s02_curation.dedup import MinHashParams, verify_candidates

        policy = common_policy(self.config)["dedup"]
        global_evidence = self.store.verify(parent)["metadata"].get("global_exact_evidence_artifact_id")
        if fuzzy_only and policy.get("implementation") != "nemo":
            raise ContractError("Independent Domain Fuzzy requires the native NeMo occurrence workflow")
        if self.config.get("resolved_domain_plan") and not global_evidence and not fuzzy_only:
            msg = "Domain Fuzzy requires the completed common Global Exact selection"
            raise ContractError(msg)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            if (
                policy.get("implementation") == "nemo"
                or partitioned_settings(self.config["execution"])["data_mode"] == "partitioned"
            ):
                self._file_dedup(snapshot, parent, policy, exact_selected=bool(global_evidence), fuzzy_only=fuzzy_only)
                return {
                    "level": "L1",
                    "normalization_status": "completed",
                    "deduplication_status": "completed",
                    "dedup_comparison_pool_artifact_id": reference.artifact_id,
                    "processing_role": "dedup_detection",
                    **({"independent_fuzzy": True} if fuzzy_only else {}),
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
                "dedup_comparison_pool_artifact_id": reference.artifact_id,
                "processing_role": "dedup_detection",
                "selection_status": "pending",
                "decontamination_status": "eval_pending",
                "eligible_for_training": False,
            }

        dedup_name = "nemo_native_dedup" if policy.get("implementation") == "nemo" else "nemo_marin_dedup"
        marked = self._execute(
            "nemo_domain_fuzzy_attributes" if fuzzy_only else dedup_name,
            {
                "policy": policy,
                "reference_pool": reference.to_dict(),
                "exact_order": "source_normalized_content_trace",
                **({"attributes": "fuzzy_without_global_exact_mask"} if fuzzy_only else {}),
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
                [
                    SubstringBoundary(independent=fuzzy_only),
                    *component.build(),
                    SubstringBoundary(finalize=True, independent=fuzzy_only),
                ],
                {"component": component.describe()},
                metadata={
                    "processing_role": "dedup_detection",
                    **({"independent_fuzzy": True} if fuzzy_only else {}),
                    "deduplication_status": "completed",
                    "dedup_comparison_pool_artifact_id": reference.artifact_id,
                },
            )
        if fuzzy_only:
            return marked
        return self._select(
            dedup_name + "_select",
            marked,
            {"policy": policy},
            {
                "deduplication_status": "completed",
                "dedup_comparison_pool_artifact_id": reference.artifact_id,
                "dedup_evidence_artifact_id": marked.artifact_id,
                **({"global_exact_evidence_artifact_id": global_evidence} if global_evidence else {}),
                "decontamination_status": "eval_pending",
            },
            reason_field="trace_selection_reason",
        )

    def _file_dedup(
        self,
        snapshot: Snapshot,
        parent: ArtifactRef,
        policy: dict[str, Any],
        *,
        exact_selected: bool = False,
        fuzzy_only: bool = False,
    ) -> None:
        from curator_pretrain.stages.s02_curation.file_detection import (
            FUZZY_SCHEMA,
            DetectionIndex,
            legacy_fuzzy,
            native_exact,
            selected_exact,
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
                    DOMAIN_FUZZY_SCHEMA,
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
                if exact_selected:
                    selected_exact(index)
                elif not fuzzy_only:
                    native_exact(index, shuffle_pool_bytes=settings["native_shuffle_pool_bytes"], **arguments)
                loading = native_fuzzy(
                    index,
                    policy,
                    input_mode=settings["minhash_input_mode"],
                    batch_bytes=settings["minhash_batch_bytes"],
                    task_window=settings["minhash_tasks_per_call"],
                    shuffle_pool_bytes=settings["native_shuffle_pool_bytes"],
                    **arguments,
                )
                self.store.event(self.run_id, "native_minhash_loading", input=parent.to_dict(), **loading)
                native_attributes(index, keep_fuzzy, fuzzy_only=fuzzy_only)
                schema = DOMAIN_FUZZY_SCHEMA if fuzzy_only else NATIVE_SCHEMA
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
                native_exact(
                    index, precomputed=True, shuffle_pool_bytes=settings["native_shuffle_pool_bytes"], **arguments
                )
                legacy_fuzzy(index, policy, **arguments)
                verify_file_clusters(index, policy, keep_fuzzy)
                schema = FUZZY_SCHEMA
            self._join_detection_files(snapshot, parent, index.export(snapshot, schema))
        finally:
            index.close()

    def _mark_tasks(self, snapshot: Snapshot, parent: ArtifactRef, stages: list, policy: dict) -> None:
        from time import perf_counter

        mark_started = perf_counter()
        outputs = self._run_tasks(snapshot, self._artifact_tasks((parent,)), stages)
        if policy.get("backend", "cpu") == "cuda":
            self.store.event(
                self.run_id,
                "gpu_mark_with_io",
                application=snapshot.application.application_id,
                wall_s=perf_counter() - mark_started,
                observed_batches=sum((t._metadata.get("mark_batches") or {}).get("batches", 0) for t in outputs),
                splits={
                    k: sum((t._metadata.get("mark_batches") or {}).get(k, 0) for t in outputs)
                    for k in ("feature_splits", "allocation_splits")
                },
            )
            kernels = {
                str(task._metadata.get("gpu_decontamination_kernel")): task._metadata.get("gpu_decontamination_kernel")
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

    def _decontam(
        self, parent: ArtifactRef, sample: ArtifactRef, reference: ArtifactRef, *, attributes_only: bool = False
    ) -> ArtifactRef:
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

        evaluation = getattr(self, "scoped_evaluation", None) or require_eval(
            self.config.get("eval_manifest"), catalog_path=self.config.get("eval_catalog")
        )
        domain_eval = evaluation.get("kind") == "domain_eval_union"
        diagnostic = domain_eval and evaluation["status"] == "partial"
        if evaluation["catalog_sha256"] != self.config["eval_catalog_sha256"]:
            msg = "Evaluation catalog changed after configuration was frozen"
            raise ContractError(msg)
        if not domain_eval and evaluation["manifest_sha256"] != self.config.get("eval_manifest_sha256"):
            msg = "Evaluation manifest changed after configuration was frozen"
            raise ContractError(msg)
        policy = common_policy(self.config)["decontamination"]
        dedup_evidence = (
            None if attributes_only else self.store.verify(parent)["metadata"]["dedup_evidence_artifact_id"]
        )
        global_evidence = self.store.verify(parent)["metadata"].get("global_exact_evidence_artifact_id")
        df_sources = normalized_df_inputs(self.store, sample, pipeline=self)

        reference_batch_rows = self.config["resolved_stage_parameters"]["parameters"]["eval_reference"]["batch_rows"]
        from time import perf_counter

        shared = getattr(self, "gpu_eval_material", None)
        key, donor, promise = None, None, None
        if shared is not None and policy.get("backend") == "cuda":
            from curator_pretrain.stages.s02_curation.gpu_decontamination.prepared import material_key

            key = material_key(evaluation, policy, df_sources, reference_batch_rows)
            from concurrent.futures import Future

            # All callers share one dictionary scoped to the current DAG. Only
            # the owner may publish a donor; readers never see the staging path.
            candidate = Future()
            active = shared.setdefault(key, candidate)
            if active is candidate:
                promise = candidate
            else:
                waiting = perf_counter()
                donor = active.result()
                self.store.event(
                    self.run_id,
                    "gpu_eval_material_reused",
                    material_key=key,
                    wait_s=perf_counter() - waiting,
                    donor=donor.artifact_id,
                )

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            if donor is not None:
                from curator_pretrain.stages.s02_curation.gpu_decontamination.prepared import copy_prepared

                cache, drops = copy_prepared(self.store, donor, snapshot, key)
            else:
                cache = build_eval_index(
                    evaluation,
                    snapshot.work / "eval-index",
                    policy,
                    self._executor(),
                    session=self.native_session,
                    batch_rows=reference_batch_rows,
                )
            samples = normalized_df_sample(self.store, df_sources, policy["common_features"]["global_sample_docs"])
            settings = partitioned_settings(self.config["execution"])
            if policy.get("backend", "cpu") == "cuda":
                if donor is None:
                    from curator_pretrain.stages.s02_curation.gpu_decontamination.df import build_df

                    shuffle_pool_bytes = settings["native_shuffle_pool_bytes"]
                    df_started = perf_counter()
                    if self.automation["reuse_df_driver"]:
                        from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor

                        with RayActorPoolExecutor().driver_session() as executor:
                            drops = build_df(
                                self.store,
                                df_sources,
                                cache,
                                policy,
                                snapshot,
                                executor=executor,
                                shuffle_pool_bytes=shuffle_pool_bytes,
                            )
                    else:
                        drops = build_df(
                            self.store,
                            df_sources,
                            cache,
                            policy,
                            snapshot,
                            shuffle_pool_bytes=shuffle_pool_bytes,
                        )
                    self.store.event(
                        self.run_id,
                        "gpu_build_df",
                        application=snapshot.application.application_id,
                        wall_s=perf_counter() - df_started,
                        material_key=key,
                    )
                    if key is not None:
                        from curator_pretrain.stages.s02_curation.gpu_decontamination.prepared import (
                            save_drop_locations,
                        )

                        save_drop_locations(snapshot.work / "df-assets", drops)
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
            self._mark_tasks(snapshot, parent, stages, policy)
            if snapshot.counts["data"] != self.store.verify(parent)["counts"]["data"]:
                msg = "Decontamination must emit a result for every deduplicated input"
                raise ContractError(msg)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "deduplication_status": "completed",
                "decontamination_status": "detected",
                **({"deduplication_status": "independent_attributes_pending"} if attributes_only else {}),
                "decontamination_backend": policy.get("backend", "cpu"),
                **(
                    {"gpu_eval_material_key": key, "gpu_eval_material_origin": donor.to_dict() if donor else None}
                    if key is not None
                    else {}
                ),
                "processing_role": "decontamination_detection",
                "df_normalized_source_artifact_ids": [ref.artifact_id for ref in df_sources],
                "selection_status": "pending",
                "eligible_for_training": False,
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
            }

        try:
            material_parent = donor.to_dict() if donor is not None else None
            inputs = (parent, sample, *df_sources) + ((donor,) if donor is not None else ())
            marked = self._execute(
                "nemo_independent_decontamination" if attributes_only else "nemo_marin_decontamination",
                {
                    "policy": policy,
                    "eval_manifest": evaluation,
                    **(
                        {"gpu_eval_material_key": key, "gpu_eval_material_parent": material_parent}
                        if key is not None
                        else {}
                    ),
                    "sample_pool": sample.to_dict(),
                    "reference_pool": reference.to_dict(),
                    "df_normalized_source_artifact_ids": [ref.artifact_id for ref in df_sources],
                },
                tuple(dict.fromkeys(inputs)),
                apply,
            )
        except BaseException as error:
            if promise is not None:
                promise.set_exception(error)
                shared.pop(key, None)
            raise
        if promise is not None:
            promise.set_result(marked)
        if attributes_only:
            return marked
        return self._select(
            "nemo_marin_decontamination_select",
            marked,
            {"policy": policy},
            {
                "deduplication_status": "completed",
                "decontamination_status": "diagnostic_only" if diagnostic else "completed",
                "diagnostic_only": diagnostic,
                "protection_domains": sorted(evaluation.get("domain_manifests", {})),
                "quality_scoring_status": "not_run",
                "clustering_status": "not_run",
                "dedup_comparison_pool_artifact_id": reference.artifact_id,
                "dedup_evidence_artifact_id": dedup_evidence,
                "dedup_result_artifact_id": parent.artifact_id,
                "decontamination_evidence_artifact_id": marked.artifact_id,
                **({"global_exact_evidence_artifact_id": global_evidence} if global_evidence else {}),
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
            },
            reason_field="trace_selection_reason",
            output_level="L1" if diagnostic else "L2",
        )
