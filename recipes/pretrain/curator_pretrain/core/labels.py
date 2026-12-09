# SPDX-License-Identifier: Apache-2.0
"""Source labels and decisions retain their exact subject and parent version."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import PROTECTED_COLUMNS, ArtifactRef
from curator_pretrain.core.sublabel_contract import LABEL_FIELDS as SUBLABEL_FIELDS

if TYPE_CHECKING:
    from pathlib import Path

    from curator_pretrain.core.artifacts import Snapshot

KEEP_FIELD = "trace_clean_keep"

POLICY_LABEL_FIELDS = frozenset(
    {"trace_processing_profile", "trace_processing_profile_sha256", "trace_keep_fuzzy_duplicates"}
)
BASE_LABEL_FIELDS = (
    PROTECTED_COLUMNS
    | POLICY_LABEL_FIELDS
    | SUBLABEL_FIELDS
    | frozenset(
        {
            "id",
            "trace_source_locator",
            "trace_reader_policy_sha256",
            "trace_source_record_id",
            "trace_source_revision",
            "data_types",
            "language",
        }
    )
)


def decision_record(row: dict[str, Any], parent: ArtifactRef, decision: str, reason: str) -> dict[str, Any]:
    return {
        **{key: row.get(key) for key in BASE_LABEL_FIELDS},
        "parent_artifact_id": parent.artifact_id,
        "parent_manifest_sha256": parent.manifest_sha256,
        "decision": decision,
        "reason_code": reason,
    }


def write_lineage(snapshot: Snapshot, parent: ArtifactRef, rows: list[dict], role: str = "data") -> None:
    """Bind emitted rows to their actual immutable input and producing application."""
    snapshot.write_rows(
        "lineage",
        [
            {
                "input_artifact_id": parent.artifact_id,
                "input_manifest_sha256": parent.manifest_sha256,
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


L0_LABEL_SCHEMA = "source-file-labels-v1"


def source_file_labels(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        {
            **entry,
            "level": "L0",
            "level_schema_version": metadata["level_schema_version"],
            "trace_source_id": metadata["source_id"],
            "trace_source_snapshot_id": metadata["source_snapshot_id"],
            "trace_source_revision": metadata.get("revision"),
            "data_types": metadata["data_types"],
            "language": metadata.get("language"),
        }
        for entry in metadata["files"]
    ]


def validate_source_file_labels(folder: Path, metadata: dict[str, Any]) -> None:
    import pyarrow.parquet as pq

    from curator_pretrain.core.contracts import ContractError

    if metadata.get("source_label_schema_version") != L0_LABEL_SCHEMA or pq.read_table(
        folder / "source_labels.parquet"
    ).to_pylist() != source_file_labels(metadata):
        msg = "L0 file labels do not match the sealed source, revision, inventory and declared labels"
        raise ContractError(msg)


def write_source_file_labels(folder: Path, metadata: dict[str, Any]) -> None:
    import pyarrow.parquet as pq

    from curator_pretrain.core.artifacts import table_from_rows

    path = folder / "source_labels.parquet"
    if not path.exists():
        with path.open("xb") as output:
            pq.write_table(table_from_rows(source_file_labels(metadata)), output, compression="zstd")
    validate_source_file_labels(folder, metadata)
