# SPDX-License-Identifier: Apache-2.0
"""Main workflow: compose NeMo stages; the CPU reference is a separate entry point."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import (
    ArtifactRef,
    ContractError,
    completed_l2,
    digest,
    restart_at_l1,
)
from curator_pretrain.infra.fragments import adopt_fragments

if TYPE_CHECKING:
    from nemo_curator.stages.base import ProcessingStage

    from curator_pretrain.core.artifacts import Snapshot


class DocumentOperations:
    """Compose the existing native stages at this boundary."""

    def _map(
        self,
        name: str,
        parent: ArtifactRef,
        stages: list[ProcessingStage],
        parameters: dict[str, Any],
        *,
        metadata: dict[str, Any] | None = None,
    ) -> ArtifactRef:
        def apply(snapshot: Snapshot) -> dict[str, Any]:
            self._run_tasks(
                snapshot,
                self._artifact_tasks((parent,)),
                self._frame_stages(snapshot, parent, [*stages, self._writer(snapshot, parent.artifact_id)]),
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
                **(metadata or {}),
            }

        return self._execute(name, parameters, (parent,), apply)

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
        from curator_pretrain.stages.common.selection import TrackedSelectionStage

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            tasks = self._artifact_tasks((marked,))
            outputs = self._run_tasks(
                snapshot,
                tasks,
                self._frame_stages(
                    snapshot,
                    marked,
                    [
                        TrackedSelectionStage(
                            context=self._context(snapshot, marked.artifact_id),
                            retained_level_fn=completed_l2 if output_level == "L2" else restart_at_l1,
                            rejected_level_fn=restart_at_l1,
                            reason_field=reason_field,
                        ),
                    ],
                    ("data", "rejected", "decisions"),
                ),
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
        from curator_pretrain.stages.common.selection import AttributeJoinStage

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

    def _join_detection_files(self, snapshot: Snapshot, parent: ArtifactRef, manifest_path: Path) -> None:
        import json

        import pyarrow.parquet as pq

        from curator_pretrain.core.contracts import file_sha256
        from curator_pretrain.stages.common.file_selection import CopartitionedAttributeJoin

        manifest = json.loads(manifest_path.read_text())
        files = sorted((self.store.root / parent.relative_path / "data").glob("*.parquet"))
        if set(manifest) != {str(path.resolve()) for path in files}:
            msg = "Detection must provide one completed attribute shard per input, including empty shards"
            raise ContractError(msg)

        def check() -> None:
            for source, proof in manifest.items():
                if (
                    pq.ParquetFile(source).metadata.num_rows != proof["rows"]
                    or file_sha256(Path(proof["path"])) != proof["sha256"]
                ):
                    msg = "Copartitioned detection manifest does not match its input/payload"
                    raise ContractError(msg)

        check()
        self._run_tasks(
            snapshot,
            self._artifact_tasks((parent,)),
            self._frame_stages(
                snapshot,
                parent,
                [
                    CopartitionedAttributeJoin(str(manifest_path), file_sha256(manifest_path)),
                    self._writer(snapshot, parent.artifact_id),
                ],
            ),
        )
        check()

    def _merge(self, refs: tuple[ArtifactRef, ...]) -> ArtifactRef:
        from nemo_curator.stages.text.modifiers.modifier import Modify

        def apply(snapshot: Snapshot) -> dict[str, Any]:
            if sum(self.store.verify(ref)["counts"]["data"] for ref in refs) > self.max_records:
                msg = "Combined corpus exceeds the current tracking coordinator bound"
                raise ContractError(msg)
            from curator_pretrain.core.record_index import EvidenceIndex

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
                self._frame_stages(
                    snapshot,
                    None,
                    [
                        Modify(modifier_fn=restart_at_l1, input_fields="level"),
                        self._writer(snapshot),
                    ],
                ),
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
