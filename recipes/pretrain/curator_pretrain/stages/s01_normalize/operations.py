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

    def _normalize(self, source: dict[str, Any], raw: ArtifactRef) -> ArtifactRef:
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from curator_pretrain.registry.source_recipes import source_binding, validate_source_scope
        from curator_pretrain.stages.s01_normalize.native_stages import (
            FinalizeSourceNormalization,
            SourceNormalizationReader,
        )
        from curator_pretrain.stages.s02_curation.cleaning_stages import MarinWhitespaceModifier
        from curator_pretrain.stages.s02_curation.dedup import content_id

        provenance = self.store.verify(raw)["metadata"]
        if provenance.get("role", "training") != "training" or source.get("role", "training") != "training":
            msg = "Evaluation references cannot be normalized into the training Pool"
            raise ContractError(msg)
        root = self.store.root / raw.relative_path
        profile = source_profile(self.config, source["source_id"])
        preparation = source_binding(source)
        validate_source_scope(source, provenance["files"])
        settings = partitioned_settings(self.config.get("execution", {}))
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
                batch_rows=min(
                    self.config.get("execution", {}).get("parquet_batch_rows", 1024),
                    max(1, settings["batch_decoded_bytes"] // source["reader"]["max_record_bytes"]),
                )
                if settings["data_mode"] == "partitioned"
                else self.config.get("execution", {}).get("parquet_batch_rows", 1024),
                arrow_use_threads=self.config.get("execution", {}).get("arrow_use_threads", False),
                stream_file=settings["data_mode"] == "partitioned",
            )
            stages = [
                *preparation.build(),
                FinalizeSourceNormalization(adapter),
                Modify(
                    modifier_fn=MarinWhitespaceModifier(profile["policy"]["normalize"]["max_whitespace_run_chars"])
                ),
                Score(score_fn=content_id, score_field="id"),
                Modify(modifier_fn=str, input_fields="id", output_fields="trace_content_hash"),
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
            if total > self.max_records:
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
                "input_records": total,
                "error_records": snapshot.counts["errors"],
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
        parameters["source_preparation_component"] = preparation.describe()
        mapped = self._execute("nemo_normalize:" + source["source_id"], parameters, (raw,), apply)
        from curator_pretrain.registry.domain_catalog import execute_step

        selected = execute_step(
            self, source["resolved_domain_recipe"], "source_exact", source=source, parent=mapped, profile=profile
        )
        return (
            self._normalize_order_partitioned(source, selected, normalization_layout(provenance, profile))
            if settings["data_mode"] == "partitioned"
            else self._normalize_order(source, selected)
        )

    def _source_exact(self, source: dict[str, Any], parent: ArtifactRef, profile: dict) -> ArtifactRef:
        selected = parent
        if profile["policy"]["normalize"]["dedup_mode"] == "exact":
            marked = self._exact(parent, "normalize_local_exact:" + source["source_id"])
            selected = self._select(
                "normalize_local_select:" + source["source_id"],
                marked,
                {"processing_profile": profile},
                {
                    "source_id": source["source_id"],
                    "processing_profile": profile,
                    "source_local_exact_status": "completed",
                    "normalization_order_status": "pending",
                },
                reason_field="trace_selection_reason",
            )
        return selected

    def _normalize_order_partitioned(
        self, source: dict[str, Any], parent: ArtifactRef, layout: dict[str, Any]
    ) -> ArtifactRef:
        from nemo_curator.pipeline import Pipeline
        from nemo_curator.stages.file_partitioning import FilePartitioningStage
        from nemo_curator.tasks import EmptyTask, FileGroupTask

        from curator_pretrain.infra.fragment_recovery import recover_tasks
        from curator_pretrain.stages.s01_normalize.layout_stages import SourceLayoutStage

        settings = partitioned_settings(self.config["execution"])
        metadata = dict(self.store.verify(parent)["metadata"])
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
            pending, recovered = recover_tasks(snapshot, planned, ("data",))
            outputs = list(recovered)
            if pending:
                outputs.extend(
                    Pipeline(
                        name="marin_source_layout",
                        stages=[
                            FilePartitioningStage(
                                file_paths=files, files_per_partition=len(files), file_extensions=[".parquet"]
                            ),
                            SourceLayoutStage(
                                context=self._context(snapshot, parent.artifact_id),
                                layout=layout,
                                partitions={
                                    task._metadata["project_logical_partition"]: task._metadata for task in pending
                                },
                                batch_rows=min(
                                    self.config["execution"].get("parquet_batch_rows", 1024),
                                    max(1, settings["batch_decoded_bytes"] // source["reader"]["max_record_bytes"]),
                                ),
                                buffer_bytes=settings["sort_buffer_bytes"],
                                merge_fan_in=settings["sort_merge_fan_in"],
                                spill_quota_bytes=settings["spill_quota_bytes"],
                            ),
                        ],
                    ).run(executor=self._executor(), initial_tasks=[EmptyTask()])
                    or []
                )
            adopt_fragments(
                snapshot,
                [Path(task._metadata["project_fragment_receipt"]) for task in outputs],
                {task._metadata["project_partition_id"] for task in planned},
            )
            return {
                **metadata,
                "processing_role": "normalization_order",
                "normalization_parent_artifact_id": parent.artifact_id,
                "normalization_order_status": "completed",
                "normalization_layout": layout,
                "selection_status": "completed",
            }

        return self._execute(
            "nemo_normalization_order:" + source["source_id"],
            {"order_by": ["id", "trace_record_id"], "normalization_layout": layout},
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
