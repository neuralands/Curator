# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

import sys
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .artifacts import ArtifactStore
from .config import RECIPE_DIR, REPOSITORY
from .contracts import ArtifactRef, ContractError, digest, require_eval
from .extensions import ACTIVE_SLOTS, resolve_extensions
from .fragments import FragmentContext, adopt_fragments
from .inputs import resolve_l0_inputs, resolve_l1_inputs
from .profiles import common_policy, source_profile
from .raw_objects import raw_file_path
from .source_adapter import (
    cleaned_level,
    nonempty_text,
    require_normalization_partition,
    require_normalized_output,
)
from .tracking import TrackedRun

if TYPE_CHECKING:
    from nemo_curator.backends.base import BaseExecutor
    from nemo_curator.stages.base import ProcessingStage
    from nemo_curator.tasks import FileGroupTask

    from .artifacts import Snapshot
    from .curator_stages import TrackedParquetShardWriter


def restart_at_l1(level: str) -> str:
    if level not in {"L1", "L2"}:
        msg = "Only normalized, unscored L1/L2 can enter the dedup comparison Pool"
        raise ContractError(msg)
    return "L1"


def completed_l2(level: str) -> str:
    if level != "L1":
        msg = "Decontamination publication consumes the completed L1 dedup result"
        raise ContractError(msg)
    return "L2"


class MainPipeline(TrackedRun):
    def __init__(
        self,
        config: dict[str, Any],
        *,
        resume_run_id: str | None = None,
        input_artifacts: list[str] | None = None,
        raw_artifacts: list[str] | None = None,
        source_update_snapshot: dict[str, Any] | None = None,
    ):
        if input_artifacts and raw_artifacts:
            msg = "Select fixed L0 or fixed L1 inputs, not both"
            raise ContractError(msg)
        if sys.platform != "linux":
            msg = (
                "The main pipeline requires the Linux NeMo environment. CPU comparisons use run-reference explicitly."
            )
            raise ContractError(msg)
        try:
            import nemo_curator

            from . import curator_stages  # noqa: F401
        except ImportError as exc:
            msg = (
                f"NeMo CPU imports failed ({getattr(exc, 'name', None) or type(exc).__name__}); "
                "repair this fork's declared dependencies in the existing Linux environment before running. "
                "Use preflight to inspect versions; do not replace missing regex with the standard-library re module."
            )
            raise ContractError(msg) from exc
        if Path(nemo_curator.__file__).resolve().parent != REPOSITORY / "nemo_curator":
            msg = "NeMo Curator and this editable recipe must use the same fork checkout"
            raise ContractError(msg)
        self.backend = config.get("execution", {}).get("backend", "xenna")
        from .runtime import ray_state_controls

        self.ray_state_controls = ray_state_controls(config.get("execution", {}))
        self.source_update_snapshot = deepcopy(source_update_snapshot)
        if Path(config["tracking_root"]).resolve().is_relative_to(REPOSITORY):
            msg = "Contributor outputs must stay outside the source repository"
            raise ContractError(msg)
        self.components = resolve_extensions(config, RECIPE_DIR)
        store = ArtifactStore(config["tracking_root"])
        self.l0_refs = resolve_l0_inputs(
            store, raw_artifacts or [], {source["source_id"] for source in config["sources"]}
        )
        self.l1_refs = (
            resolve_l1_inputs(
                ArtifactStore(config["tracking_root"]),
                input_artifacts,
                maximum_records=config.get("limits", {}).get("max_records", 5000),
                maximum_input_bytes=config.get("limits", {}).get("max_input_bytes", 67_108_864),
            )
            if input_artifacts
            else ()
        )
        context = {
            "ray_state_controls": self.ray_state_controls,
            "source_update_snapshot": source_update_snapshot,
            "input_artifacts": [ref.to_dict() for ref in self.l1_refs],
            "raw_artifacts": [ref.to_dict() for ref in self.l0_refs],
            "components": {
                slot: [binding.describe() for binding in self.components[slot]] for slot in sorted(self.components)
            },
        }
        super().__init__(
            config, execution_mode=f"nemo_{self.backend}", resume_run_id=resume_run_id, execution_context=context
        )

    def run(self, until: str = "clean") -> dict[str, Any]:
        from .preflight import preflight

        report = preflight(
            self.config,
            until="clean" if until in {"dedup", "decontam"} else until,
            input_artifacts=[ref.artifact_id for ref in self.l1_refs],
            raw_artifacts=[ref.artifact_id for ref in self.l0_refs],
        )
        self.store.event(self.run_id, "preflight_checked", report=report)
        if report["errors"]:
            msg = "Preflight blocked before execution: " + "; ".join(report["errors"])
            raise ContractError(msg)
        return super().run(until)

    def _executor(self) -> BaseExecutor:
        settings = deepcopy(self.config.get("execution", {}).get("executor_config", {}))
        if self.backend == "xenna":
            from nemo_curator.backends.xenna import XennaExecutor

            return XennaExecutor(config=settings)
        from nemo_curator.backends.ray_data import RayDataExecutor

        return RayDataExecutor(config=settings)

    @staticmethod
    def _tasks(paths: list[str], parent_artifacts: dict[str, str]) -> list[FileGroupTask]:
        from nemo_curator.backends.base import BaseStageAdapter
        from nemo_curator.stages.file_partitioning import FilePartitioningStage
        from nemo_curator.tasks import EmptyTask

        planner = FilePartitioningStage(
            file_paths=paths,
            files_per_partition=1,
            file_extensions=sorted({Path(path).suffix for path in paths}),
            filter_by_extension=False,
            include_file_size=True,
        )
        tasks = BaseStageAdapter(planner).process_batch([EmptyTask()])
        found = {str(Path(task.data[0]).resolve()) for task in tasks if len(task.data) == 1}
        if found != {str(Path(path).resolve()) for path in paths} or len(tasks) != len(paths):
            msg = "Native file planning must cover each sealed input exactly once"
            raise ContractError(msg)
        for task in tasks:
            name = str(Path(task.data[0]).resolve())
            task._metadata = {
                **task._metadata,
                "project_partition_id": digest({"file": name, "input_artifact_id": parent_artifacts[name]}),
                "project_input_artifact_id": parent_artifacts[name],
            }
        return sorted(tasks, key=lambda task: (-(task._metadata.get("task_weight") or 0), task.data[0]))

    def _reader(self) -> ProcessingStage:
        from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

        return ParquetReaderStage(
            allow_empty=True,
            read_kwargs={"use_threads": self.config.get("execution", {}).get("arrow_use_threads", False)},
        )

    def _artifact_tasks(self, refs: tuple[ArtifactRef, ...]) -> list[FileGroupTask]:
        files = {}
        for ref in refs:
            self.store.verify(ref)
            files.update(
                {
                    str(path.resolve()): ref.artifact_id
                    for path in sorted((self.store.root / ref.relative_path / "data").glob("*.parquet"))
                }
            )
        return self._tasks(list(files), files)

    @staticmethod
    def _writer(snapshot: Snapshot, input_id: str = "", channel: str = "data") -> TrackedParquetShardWriter:
        from .curator_stages import TrackedParquetShardWriter

        return TrackedParquetShardWriter(
            attempt_root=str(snapshot.work.parent),
            application_id=snapshot.application.application_id,
            attempt_id=snapshot.attempt_id,
            input_artifact_id=input_id,
            channel=channel,
        )

    @staticmethod
    def _context(snapshot: Snapshot, parent_id: str, channel: str = "data") -> FragmentContext:
        return FragmentContext(
            snapshot.work.parent,
            snapshot.application.application_id,
            snapshot.attempt_id,
            parent_id,
            channel,
            next((ref.manifest_sha256 for ref in snapshot.application.inputs if ref.artifact_id == parent_id), None),
        )

    def _run_tasks(  # noqa: PLR0913
        self,
        snapshot: Snapshot,
        tasks: list[FileGroupTask],
        stages: list[ProcessingStage],
        *,
        channel: str = "data",
        source_normalization: bool = False,
        required_channels: tuple[str, ...] = ("data",),
    ) -> list[FileGroupTask]:
        from nemo_curator.pipeline import Pipeline
        from nemo_curator.tasks import FileGroupTask

        from .fragment_recovery import recover_tasks

        plan = {task._metadata["project_partition_id"] for task in tasks}
        pending, recovered = recover_tasks(snapshot, tasks, required_channels)
        result = (
            Pipeline(name=snapshot.application.operation + ":" + channel, stages=stages).run(
                executor=self._executor(),
                initial_tasks=pending,
            )
            if pending
            else []
        )
        outputs = [*recovered, *(result or [])]
        if len(outputs) != len(tasks) or any(not isinstance(task, FileGroupTask) for task in outputs):
            msg = "NeMo did not return every planned partition; failed or incomplete tasks cannot be published"
            raise ContractError(msg)
        receipts = [Path(task._metadata["project_fragment_receipt"]) for task in outputs]
        adopt_fragments(snapshot, receipts, plan, channel, source_normalization=source_normalization)
        return outputs

    def _normalize(self, source: dict[str, Any], raw: ArtifactRef) -> ArtifactRef:
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from .curator_stages import FinalizeSourceNormalization, MarinWhitespaceModifier, SourceNormalizationReader
        from .dedup import content_id
        from .source_recipes import source_binding, validate_source_scope

        provenance = self.store.verify(raw)["metadata"]
        if provenance.get("role", "training") != "training" or source.get("role", "training") != "training":
            msg = "Evaluation references cannot be normalized into the training Pool"
            raise ContractError(msg)
        root = self.store.root / raw.relative_path
        profile = source_profile(self.config, source["source_id"])
        preparation = source_binding(source)
        validate_source_scope(source, provenance["files"])
        require_normalization_partition(
            sum(item["bytes"] for item in provenance["files"]),
            profile["policy"]["normalize"]["target_partition_bytes"],
        )
        files = {str(raw_file_path(root, item, provenance)): raw.artifact_id for item in provenance["files"]}

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            tasks = self._tasks(list(files), files)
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
            )
            outputs = self._run_tasks(
                snapshot,
                tasks,
                [
                    adapter,
                    *preparation.build(),
                    FinalizeSourceNormalization(adapter),
                    Modify(
                        modifier_fn=MarinWhitespaceModifier(profile["policy"]["normalize"]["max_whitespace_run_chars"])
                    ),
                    Score(score_fn=content_id, score_field="id"),
                    Modify(modifier_fn=str, input_fields="id", output_fields="trace_content_hash"),
                    self._writer(snapshot, raw.artifact_id),
                ],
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
        selected = mapped
        if profile["policy"]["normalize"]["dedup_mode"] == "exact":
            marked = self._exact(mapped, "normalize_local_exact:" + source["source_id"])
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
        return self._normalize_order(source, selected)

    def _normalize_order(self, source: dict[str, Any], parent: ArtifactRef) -> ArtifactRef:
        from nemo_curator.tasks import FileGroupTask

        from .curator_stages import MarinNormalizationOrderStage

        metadata = self.store.verify(parent)["metadata"]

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

    def _map(
        self, name: str, parent: ArtifactRef, stages: list[ProcessingStage], parameters: dict[str, Any]
    ) -> ArtifactRef:
        def apply(snapshot: Snapshot) -> dict[str, Any]:
            self._run_tasks(
                snapshot,
                self._artifact_tasks((parent,)),
                [
                    self._reader(),
                    *stages,
                    self._writer(snapshot, parent.artifact_id),
                ],
            )
            if snapshot.counts["data"] != self.store.verify(parent)["counts"]["data"]:
                msg = "Map extensions must retain every record ID; use explicit rejection or split/merge contracts"
                raise ContractError(msg)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "eligible_for_training": False,
                "decontamination_status": "eval_pending",
                "processing_role": "record_map",
                "map_parent_artifact_id": parent.artifact_id,
                "selection_status": "pending",
            }

        return self._execute(name, parameters, (parent,), apply)

    def _clean(self, source: dict[str, Any], parent: ArtifactRef) -> ArtifactRef:
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from .curator_stages import KEEP_FIELD, ClearRuleSignals
        from .dedup import content_id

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
            from .rules import DECISION_FIELD, decision_keep, decision_reason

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

    def _select(  # noqa: PLR0913
        self,
        name: str,
        marked: ArtifactRef,
        parameters: dict[str, Any],
        metadata: dict[str, Any],
        *,
        reason_field: str | None = None,
        output_level: str = "L1",
    ) -> ArtifactRef:
        from .curator_stages import TrackedSelectionStage

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            tasks = self._artifact_tasks((marked,))
            outputs = self._run_tasks(
                snapshot,
                tasks,
                [
                    self._reader(),
                    TrackedSelectionStage(
                        context=self._context(snapshot, marked.artifact_id),
                        retained_level_fn=completed_l2 if output_level == "L2" else restart_at_l1,
                        rejected_level_fn=restart_at_l1,
                        reason_field=reason_field,
                    ),
                ],
                required_channels=("data", "rejected", "decisions"),
            )
            plan = {task._metadata["project_partition_id"] for task in tasks}
            for channel in ("rejected", "decisions"):
                receipts = [Path(task._metadata[f"project_{channel}_receipt"]) for task in outputs]
                adopt_fragments(snapshot, receipts, plan, channel)
            expected = self.store.verify(marked)["counts"]["data"]
            if (
                snapshot.counts["data"] + snapshot.counts["rejected"] != expected
                or snapshot.counts["decisions"] != expected
            ):
                msg = "Cleaning must account for every input record in retained, rejected and decision channels"
                raise ContractError(msg)
            return {
                "level": output_level,
                "normalization_status": "completed",
                "eligible_for_training": False,
                "selection_status": "completed",
                "selection_parent_artifact_id": marked.artifact_id,
                **metadata,
            }

        return self._execute(name, parameters, (marked,), apply)

    def _join_detection(
        self,
        snapshot: Snapshot,
        parent: ArtifactRef,
        attributes: list[dict[str, Any]],
    ) -> None:
        from .curator_stages import AttributeJoinStage

        expected = self.store.verify(parent)["counts"]["data"]
        if len(attributes) != expected:
            msg = "Detection attributes must cover every input document"
            raise ContractError(msg)
        self._run_tasks(
            snapshot,
            self._artifact_tasks((parent,)),
            [
                self._reader(),
                AttributeJoinStage(attributes=attributes),
                self._writer(snapshot, parent.artifact_id),
            ],
        )
        snapshot.write_rows("attributes", attributes)

    def _exact(self, parent: ArtifactRef, namespace: str) -> ArtifactRef:
        from .marin_nemo import exact_attributes

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(parent)
            attributes = exact_attributes(rows, snapshot.work / "native-exact")
            for value in attributes:
                value.update(
                    {
                        "trace_clean_keep": not value["exact_duplicate"],
                        "trace_selection_reason": "exact_duplicate"
                        if value["exact_duplicate"]
                        else "exact_representative",
                    }
                )
            self._join_detection(snapshot, parent, attributes)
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
                "hash": "xxh3_128",
                "canonical_order": ["source_id", "file_order", "row_group", "row_index", "trace_record_id"],
            },
            (parent,),
            apply,
        )

    def _dedup(self, parent: ArtifactRef, reference: ArtifactRef) -> ArtifactRef:
        from ._vendor.marin_cluster import ClusterDedupParams
        from .dedup import MinHashParams, verify_candidates
        from .marin_nemo import candidate_attributes, exact_attributes

        policy = common_policy(self.config)["dedup"]

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            rows = self.store.read_rows(parent)
            exact = {
                a["trace_record_id"]: a
                for a in exact_attributes(rows, snapshot.work / "native-exact", normalized_order=True)
            }
            candidates = candidate_attributes(rows, snapshot.work / "native-fuzzy", MinHashParams(**policy["minhash"]))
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

        marked = self._execute(
            "nemo_marin_dedup",
            {
                "policy": policy,
                "reference_pool": reference.to_dict(),
                "exact_order": "source_normalized_content_trace",
            },
            (parent,),
            apply,
        )
        return self._select(
            "nemo_marin_dedup_select",
            marked,
            {"policy": policy},
            {
                "deduplication_status": "completed",
                "dedup_reference_pool_artifact_id": reference.artifact_id,
                "dedup_evidence_artifact_id": marked.artifact_id,
                "decontamination_status": "eval_pending",
            },
            reason_field="trace_selection_reason",
        )

    def _decontam(self, parent: ArtifactRef, sample: ArtifactRef, reference: ArtifactRef) -> ArtifactRef:
        from nemo_curator.stages.text.filters.score_filter import Score
        from nemo_curator.stages.text.modifiers.modifier import Modify

        from .contracts import file_sha256
        from .decontamination import (
            build_eval_index,
            common_feature_drop_sets,
            contamination_reason,
            keep_uncontaminated,
            load_bloom,
            marker,
            normalized_df_inputs,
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
        df_sources = normalized_df_inputs(self.store, sample)

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            cache = build_eval_index(
                evaluation,
                snapshot.work / "eval-index",
                policy,
                self._executor(),
                batch_rows=self.config["resolved_stage_parameters"]["parameters"]["eval_reference"]["batch_rows"],
            )
            drops, evidence = common_feature_drop_sets(
                (
                    row
                    for ref in df_sources
                    for row in self.store.iter_rows(ref, columns=["trace_record_id", "trace_source_id", "text"])
                ),
                load_bloom(str(cache), file_sha256(cache)),
                policy,
            )
            snapshot.write_rows("attributes", evidence)
            stages = [
                self._reader(),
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
                self._writer(snapshot, parent.artifact_id),
            ]
            self._run_tasks(snapshot, self._artifact_tasks((parent,)), stages)
            if snapshot.counts["data"] != self.store.verify(parent)["counts"]["data"]:
                msg = "Decontamination must emit a result for every deduplicated input"
                raise ContractError(msg)
            return {
                "level": "L1",
                "normalization_status": "completed",
                "deduplication_status": "completed",
                "decontamination_status": "detected",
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
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
            },
            reason_field="trace_selection_reason",
            output_level="L2",
        )

    def _merge(self, refs: tuple[ArtifactRef, ...]) -> ArtifactRef:
        from nemo_curator.stages.text.modifiers.modifier import Modify

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            if sum(self.store.verify(ref)["counts"]["data"] for ref in refs) > self.max_records:
                msg = "Combined corpus exceeds the current tracking coordinator bound"
                raise ContractError(msg)
            from .record_index import EvidenceIndex

            with EvidenceIndex(cache_kib=self.config["artifact_io"]["sqlite_cache_kib"]) as identities:
                identities.add(
                    "merged",
                    (
                        (row["trace_record_id"], "", None)
                        for ref in refs
                        for row in self.store.iter_rows(ref, columns=["trace_record_id"])
                    ),
                )
            self._run_tasks(
                snapshot,
                self._artifact_tasks(refs),
                [
                    self._reader(),
                    Modify(modifier_fn=restart_at_l1, input_fields="level"),
                    self._writer(snapshot),
                ],
            )
            return {
                "level": "L1",
                "normalization_status": "completed",
                "eligible_for_training": False,
                "deduplication_status": "integration_pending",
                "decontamination_status": "eval_pending",
            }

        return self._execute(
            "nemo_merge_sources:" + digest([ref.artifact_id for ref in refs])[:16],
            {"input_artifact_ids": [ref.artifact_id for ref in refs]},
            refs,
            apply,
        )

    def _reference_input(self, until: str) -> ArtifactRef | None:
        if until not in {"dedup", "decontam"}:
            return None
        identity = self.config.get("dedup", {}).get("reference_pool_artifact_id")
        if not identity:
            msg = "Dedup requires an explicit sealed original reference Pool; it cannot silently compare only the new source"
            raise ContractError(msg)
        return resolve_l1_inputs(
            self.store,
            [identity],
            maximum_records=self.max_records,
            maximum_input_bytes=self.max_input_bytes,
            allowed_levels=frozenset({"L1", "L2"}),
        )[0]

    def _source_inputs(
        self, reference: ArtifactRef | None = None
    ) -> tuple[list[dict[str, Any]], list[ArtifactRef], int]:
        sources = [] if self.l1_refs else self.config["sources"]
        if self.l0_refs:
            by_id = {source["source_id"]: source for source in sources}
            sources = [by_id[self.store.verify(ref)["metadata"]["source_id"]] for ref in self.l0_refs]
            input_bytes = sum(
                item["bytes"] for ref in self.l0_refs for item in self.store.verify(ref)["metadata"]["files"]
            )
        else:
            input_bytes = sum(Path(name).stat().st_size for source in sources for name in source["files"])
        for ref in (*self.l1_refs, *((reference,) if reference else ())):
            input_bytes += sum(
                path.stat().st_size for path in (self.store.root / ref.relative_path / "data").glob("*.parquet")
            )
        if input_bytes > self.max_input_bytes:
            msg = "Candidate and reference inputs exceed the current coordinator byte bound"
            raise ContractError(msg)
        return sources, list(self.l0_refs), input_bytes

    def _run(self, until: str) -> dict[str, Any]:
        from nemo_curator.core.client import RayClient

        from .pipeline_graph import MainGraph

        if until not in {"ingest", "normalize", "clean", "dedup", "decontam"}:
            msg = "The NeMo composition supports ingest/normalize/clean/dedup/decontam"
            raise ContractError(msg)
        reached_slots = (
            {"dedup", "decontamination"} if until == "decontam" else {"dedup"} if until == "dedup" else set()
        )
        if any(self.components[slot] for slot in reached_slots):
            msg = "This global-workflow extension slot is registration-only; a selected replacement cannot be silently replaced by the builtin workflow"
            raise ContractError(msg)
        if self.l1_refs and until == "ingest":
            msg = "Fixed L1 inputs are already normalized; use normalize or clean, not the L0 ingest boundary"
            raise ContractError(msg)
        if until == "ingest":
            return MainGraph(self, until).execute()
        from .runtime import prepare_ray_state

        prepare_ray_state(self.ray_state_controls)
        with RayClient(include_dashboard=False):
            if self.backend == "xenna":
                from ray.util.state import list_actors
                from ray.util.state.exception import RayStateApiException

                from .execution_journal import ExecutionBlockedError
                from .runtime import XENNA_STATE_API_ROWS

                try:
                    list_actors(
                        filters=[("name", "=", "curator_preflight_" + self.run_id)],
                        limit=XENNA_STATE_API_ROWS,
                        timeout=10,
                    )
                except RayStateApiException as exc:
                    msg = "resource_unavailable: Xenna needs a live dashboard State API with limit >=40000; configure the existing Ray cluster before execution"
                    raise ExecutionBlockedError(msg) from exc
            result = MainGraph(self, until).execute()
        return {
            **result,
            "eligible_for_training": False,
            "next_stage": {
                "normalize": "clean",
                "clean": "dedup",
                "dedup": "decontam",
                "decontam": "quality_scoring_and_domains",
            }[until],
            "pending_extensions": {
                slot: [f"{binding.spec.name}@{binding.spec.version}" for binding in bindings]
                for slot, bindings in self.components.items()
                if slot not in ACTIVE_SLOTS and bindings
            },
        }
