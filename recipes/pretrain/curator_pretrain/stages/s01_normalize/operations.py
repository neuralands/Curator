# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest
from curator_pretrain.core.normalization import normalization_layout
from curator_pretrain.infra.fragments import adopt_fragments
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
from curator_pretrain.stages.s01_normalize.source_adapter import (
    require_normalization_partition,
    require_normalized_output,
)

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot


class NormalizeOperations:
    """Compose the existing native stages at this boundary."""

    def _normalize(self, source: dict[str, Any], raw: ArtifactRef, *, prepare_only: bool = False) -> ArtifactRef:
        from curator_pretrain.registry.l1_plan import describe_l1
        from curator_pretrain.registry.source_recipes import source_binding, validate_source_scope
        from curator_pretrain.stages.s01_normalize.native_stages import (
            FinalizeSourceNormalization,
            SourceNormalizationReader,
        )

        provenance = self.store.verify(raw)["metadata"]
        if provenance.get("role", "training") != "training" or source.get("role", "training") != "training":
            msg = "Evaluation references cannot be normalized into the training Pool"
            raise ContractError(msg)
        root = self.store.root / raw.relative_path
        profile = source_profile(self.config, source["source_id"])
        preparation = source_binding(source)
        validate_source_scope(source, provenance["files"])
        settings = partitioned_settings(self.config.get("execution", {}))
        l1_plan = describe_l1(source, profile, self.components, settings["data_mode"])
        df_only = getattr(self, "df_only", False)
        if not df_only and l1_plan != self.config["resolved_domain_plan"]["source_l1"][source["source_id"]]:
            msg = "Source cleaning bindings changed after planning"
            raise ContractError(msg)
        if settings["data_mode"] == "bounded":
            require_normalization_partition(
                sum(item["bytes"] for item in provenance["files"]),
                profile["policy"]["normalize"]["target_partition_bytes"],
            )
        files = {str(raw_file_path(root, item, provenance)): raw.artifact_id for item in provenance["files"]}

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            tasks = (
                self._raw_tasks(files) if settings["data_mode"] == "partitioned" else self._tasks(list(files), files)
            )
            adapter = SourceNormalizationReader(
                source=source,
                provenance=provenance,
                raw_root=str(root),
                context=self._context(snapshot, raw.artifact_id),
                maximum_records=self.max_records,
                profile=profile,
                defer_preparation=True,
                batch_rows=self.config.get("execution", {}).get("parquet_batch_rows", 1024),
                arrow_use_threads=self.config.get("execution", {}).get("arrow_use_threads", False),
                stream_file=settings["data_mode"] == "partitioned",
            )
            route_stages = {}
            if source.get("record_recipes") and not df_only:
                from curator_pretrain.registry.extensions import resolve_extensions
                from curator_pretrain.shared.paths import RECIPE_DIR

                for domain, recipe in source["record_recipes"].items():
                    bindings = resolve_extensions(
                        {"extensions": recipe["extensions"]},
                        RECIPE_DIR,
                        whitespace_cap=profile["policy"]["normalize"]["max_whitespace_run_chars"],
                    )
                    route_stages[domain] = (
                        [s for b in (*bindings["cleaner"], *bindings["after_clean"]) for s in b.build()],
                        [s for b in bindings["rules"] for s in b.build()],
                    )
            stages = [
                *preparation.build(),
                FinalizeSourceNormalization(
                    adapter,
                    modifiers=[
                        stage
                        for binding in (*self.components["cleaner"], *self.components["after_clean"])
                        for stage in binding.build()
                    ],
                    rules=[stage for binding in self.components["rules"] for stage in binding.build()],
                    route_stages=route_stages,
                ),
                self._writer(snapshot, raw.artifact_id),
            ]
            if settings["data_mode"] == "partitioned":
                from curator_pretrain.stages.s01_normalize.streaming import StreamingSourceNormalize

                stages = [
                    StreamingSourceNormalize(
                        adapter=adapter, stages=stages, batch_rows=adapter.batch_rows, settings=settings
                    )
                ]
            else:
                stages = [adapter, *stages]
            outputs = self._run_tasks(
                snapshot,
                tasks,
                stages,
                source_normalization=True,
                required_channels=("data", "errors", "rejected", "decisions"),
            )
            plan = {task._metadata["project_partition_id"] for task in tasks}
            for channel in ("errors", "rejected", "decisions"):
                receipts = [Path(task._metadata[f"project_{channel}_receipt"]) for task in outputs]
                adopt_fragments(snapshot, receipts, plan, channel, source_normalization=True)
            total = snapshot.counts["data"] + snapshot.counts["errors"] + snapshot.counts["rejected"]
            extra_variants = 0
            if route_stages:
                import pyarrow.compute as pc
                import pyarrow.parquet as pq

                for path in (snapshot.work / "decisions").glob("*.parquet"):
                    with pq.ParquetFile(path) as parquet:
                        if "trace_route_variant" in parquet.schema_arrow.names:
                            for batch in parquet.iter_batches(columns=["trace_route_variant"], batch_size=8192):
                                extra_variants += pc.sum(pc.equal(batch.column(0), "long_context")).as_py() or 0
            if total - extra_variants > self.max_records:
                msg = "Source exceeds the current coordinator record bound; distributed tracking joins are pending"
                raise ContractError(msg)
            if snapshot.counts["errors"]:
                msg = "Source parsing/construction has errors; preserve this failed attempt and repair the source contract before publishing L1"
                raise ContractError(msg)
            require_normalized_output(total, snapshot.counts["data"], source.get("text_field", "text"))
            return {
                "level": "L1",
                "normalization_status": "completed",
                "source_id": source["source_id"],
                "raw_parent_artifact_id": raw.artifact_id,
                "normalization_order_status": "pending",
                "input_records": total - extra_variants,
                "processing_subjects": total,
                "non_document_files": source.get("resolved_l0_labels", {}).get("files_without_body", []),
                "additional_route_variants": extra_variants,
                "error_records": snapshot.counts["errors"],
                "rejected_records": snapshot.counts["rejected"],
                "l1_plan": l1_plan,
                "l1_usage": "df_only" if df_only else "source",
                "eligible_for_training": False,
                "processing_profile": profile,
                "processing_domain": source["processing_domain"],
                "domain_recipe": source["resolved_domain_recipe"],
                "reader": source["reader"],
                "source_recipe": source["resolved_source_recipe"],
                "source_local_exact_status": "pending"
                if profile["policy"]["normalize"]["dedup_mode"] == "exact"
                else "disabled_by_profile",
            }

        parameters = {
            key: source.get(key) for key in ("source_id", "text_field", "id_field", "language", "data_types")
        }
        parameters["processing_profile"] = profile
        parameters["reader"] = source["reader"]
        parameters["source_recipe"] = source["resolved_source_recipe"]
        parameters["sublabel_policy"] = source["resolved_sublabel_profile"]
        parameters["l1_plan"] = l1_plan
        mapped = self._execute("nemo_normalize:" + source["source_id"], parameters, (raw,), apply)
        if prepare_only:
            return mapped
        return self._finish_normalization(source, mapped)

    def _finish_normalization(self, source: dict, mapped: ArtifactRef) -> ArtifactRef:
        from curator_pretrain.registry.domain_catalog import execute_step

        meta = self.store.verify(mapped)["metadata"]
        profile = source_profile(self.config, source["source_id"])
        raw = self.store.resolve(meta["raw_parent_artifact_id"])
        provenance = self.store.verify(raw)["metadata"]
        l1_plan = meta["l1_plan"]
        settings = partitioned_settings(self.config.get("execution", {}))
        fuse = (
            settings["data_mode"] == "partitioned"
            and settings["source_local_selection"] == "fused"
            and profile["policy"]["normalize"]["dedup_mode"] == "exact"
        )
        selected = execute_step(
            self,
            source["resolved_domain_recipe"],
            "source_exact",
            source=source,
            parent=mapped,
            profile=profile,
            **({"mark_only": True} if fuse else {}),
        )
        result = (
            self._normalize_order_partitioned(
                source, selected, normalization_layout(provenance, profile), select_marked=fuse
            )
            if settings["data_mode"] == "partitioned"
            else self._normalize_order(source, selected)
        )
        if l1_plan["sha256"] == l1_plan["df_baseline_sha256"]:
            from curator_pretrain.stages.s01_normalize.df_views import register_baseline

            register_baseline(self.store, result)
        return result

    def _source_exact(
        self, source: dict[str, Any], parent: ArtifactRef, profile: dict, *, mark_only: bool = False
    ) -> ArtifactRef:
        selected = parent
        if profile["policy"]["normalize"]["dedup_mode"] == "exact":
            shared_md5 = self.store.verify(parent)["metadata"].get("processing_role") == "source_exact_keys"
            marked = self._exact(parent, "normalize_local_exact:" + source["source_id"], shared_md5=shared_md5)
            if mark_only:
                return marked
            selected = self._select(
                "normalize_local_select:" + source["source_id"],
                marked,
                {"processing_profile": profile},
                {
                    **self.store.verify(parent)["metadata"],
                    "source_local_exact_status": "completed",
                    "normalization_order_status": "pending",
                },
                reason_field="trace_selection_reason",
            )
        return selected

    def _normalize_order_partitioned(
        self, source: dict[str, Any], parent: ArtifactRef, layout: dict[str, Any], *, select_marked: bool = False
    ) -> ArtifactRef:
        from pathlib import Path

        from nemo_curator.stages.file_partitioning import FilePartitioningStage
        from nemo_curator.tasks import EmptyTask, FileGroupTask

        from curator_pretrain.infra.fragment_recovery import recover_tasks
        from curator_pretrain.stages.s01_normalize.layout_stages import SourceLayoutStage

        settings = partitioned_settings(self.config["execution"])
        manifest = self.store.verify(parent)
        source_meta = manifest["metadata"]
        if select_marked:
            if source_meta.get("processing_role") != "exact_detection" or len(manifest["inputs"]) != 1:
                raise ContractError("Fused source ordering requires the sealed source Exact marks")
            mapped = ArtifactRef(**manifest["inputs"][0])
            source_meta = self.store.verify(mapped)["metadata"]
        metadata = dict(source_meta)
        metadata.pop("selection_parent_artifact_id", None)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            files = [str(path) for path in sorted((self.store.root / parent.relative_path / "data").glob("*.parquet"))]
            planned = [
                FileGroupTask(
                    dataset_name="normalized_partition",
                    data=[parent.relative_path],
                    _metadata={
                        "project_partition_id": digest(
                            {"parent": parent.to_dict(), "layout": layout["layout_sha256"], "partition": part}
                        ),
                        "project_input_artifact_id": parent.artifact_id,
                        "project_output_order": part,
                        "project_logical_partition": part,
                        "project_source_layout_sha256": layout["layout_sha256"],
                    },
                )
                for part in range(layout["partitions"])
            ]
            channels = ("data", "rejected", "decisions") if select_marked else ("data",)
            pending, recovered = recover_tasks(snapshot, planned, channels)
            outputs = list(recovered)
            if pending:
                outputs.extend(
                    self._execute_tasks(
                        name="marin_source_layout",
                        input_bytes=sum(Path(path).stat().st_size for path in files),
                        tasks=[EmptyTask()],
                        stages=[
                            FilePartitioningStage(
                                file_paths=files, files_per_partition=len(files), file_extensions=[".parquet"]
                            ),
                            SourceLayoutStage(
                                context=self._context(snapshot, parent.artifact_id),
                                select_marked=select_marked,
                                layout=layout,
                                partitions={
                                    task._metadata["project_logical_partition"]: task._metadata for task in pending
                                },
                                batch_rows=self.config["execution"].get("parquet_batch_rows", 1024),
                                buffer_bytes=settings["sort_buffer_bytes"],
                                merge_fan_in=settings["sort_merge_fan_in"],
                                spill_quota_bytes=settings["spill_quota_bytes"],
                            ),
                        ],
                    )
                )
            task_ids = {task._metadata["project_partition_id"] for task in planned}
            for channel in channels:
                key = "project_fragment_receipt" if channel == "data" else f"project_{channel}_receipt"
                adopt_fragments(snapshot, [Path(task._metadata[key]) for task in outputs], task_ids, channel)
            return {
                **metadata,
                "processing_role": "normalization_order",
                "normalization_parent_artifact_id": parent.artifact_id,
                "normalization_order_status": "completed",
                "normalization_layout": layout,
                **(
                    {
                        "source_local_selection": "fused",
                        "source_local_exact_status": "completed",
                        "selection_parent_artifact_id": parent.artifact_id,
                    }
                    if select_marked
                    else {}
                ),
                "selection_status": "completed",
            }

        return self._execute(
            "nemo_normalization_order:" + source["source_id"],
            {
                "order_by": ["id", "trace_record_id"],
                "normalization_layout": layout,
                **({"source_local_selection": "fused"} if select_marked else {}),
            },
            (parent,),
            apply,
        )

    def _normalize_order(self, source: dict[str, Any], parent: ArtifactRef) -> ArtifactRef:
        from nemo_curator.tasks import FileGroupTask

        from curator_pretrain.stages.s01_normalize.native_stages import MarinNormalizationOrderStage

        metadata = dict(self.store.verify(parent)["metadata"])
        metadata.pop("selection_parent_artifact_id", None)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            files = [str(path) for path in sorted((self.store.root / parent.relative_path / "data").glob("*.parquet"))]
            task = FileGroupTask(
                dataset_name="marin_normalized_source",
                data=files,
                _metadata={
                    "project_partition_id": digest({"input": parent.artifact_id, "operation": "normalization_order"}),
                    "project_input_artifact_id": parent.artifact_id,
                },
            )
            self._run_tasks(
                snapshot,
                [task],
                [
                    self._reader(),
                    MarinNormalizationOrderStage(),
                    self._writer(snapshot, parent.artifact_id),
                ],
            )
            return {
                **metadata,
                "processing_role": "normalization_order",
                "normalization_parent_artifact_id": parent.artifact_id,
                "normalization_order_status": "completed",
                "selection_status": "completed",
            }

        return self._execute(
            "nemo_normalization_order:" + source["source_id"],
            {"order_by": ["id", "trace_record_id"], "normalized_partitions": 1},
            (parent,),
            apply,
        )
