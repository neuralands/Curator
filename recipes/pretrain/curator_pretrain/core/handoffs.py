# SPDX-License-Identifier: Apache-2.0
"""Ungraded Parquet handoffs cannot grant corpus levels or training admission."""

from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import ContractError, canonical_json

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot
    from curator_pretrain.core.contracts import ArtifactRef

WORKFLOWS = frozenset(
    {
        "pool",
        "pool_identity_validation",
        "source_partitions",
        "domain_documents",
        "indexed_documents",
        "external_import_evidence",
        "evaluation",
        "admission",
        "decision",
    }
)
AUTOMATIC_FIELDS = frozenset(
    {
        "artifact_kind",
        "handoff_schema_version",
        "level_schema_version",
        "publication_schema_version",
        "file_label_schema_version",
        "execution_mode",
    }
)


def control_payload(metadata: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in metadata.items() if key not in AUTOMATIC_FIELDS}


def row_fingerprint(row: dict) -> str:
    def tagged(value: object) -> object:
        if isinstance(value, dict):
            return ["dict", sorted((str(key), tagged(item)) for key, item in value.items())]
        if isinstance(value, (list, tuple)):
            return [type(value).__name__, [tagged(item) for item in value]]
        if isinstance(value, bytes):
            return ["bytes", value.hex()]
        return [f"{type(value).__module__}.{type(value).__qualname__}", str(value)]

    return hashlib.sha256(canonical_json(tagged(row))).hexdigest()


def publish_control(snapshot: Snapshot, metadata: dict[str, Any]) -> dict[str, Any]:
    payload = {**control_payload(metadata), "eligible_for_training": False}
    if payload.get("workflow_kind") not in WORKFLOWS or payload.get("level") is not None:
        msg = "A handoff needs a supported workflow kind and cannot assign a corpus level"
        raise ContractError(msg)
    snapshot.write_rows("reports", [{"payload_json": canonical_json(payload).decode("utf-8")}])
    return {**payload, "artifact_kind": "handoff", "handoff_schema_version": "1.0"}


def validate_handoff(snapshot: Snapshot, metadata: dict[str, Any]) -> None:
    from curator_pretrain.core.reports import report_rows

    payload = control_payload(metadata)
    rows = report_rows(snapshot)
    if (
        metadata.get("handoff_schema_version") != "1.0"
        or payload.get("workflow_kind") not in WORKFLOWS
        or payload.get("level") is not None
        or payload.get("eligible_for_training") is not False
        or (snapshot.work / "raw").exists()
        or (snapshot.work / "data").exists()
        or len(rows) != 1
        or json.loads(rows[0].get("payload_json", "null")) != payload
    ):
        msg = "Handoffs require one matching Parquet control table, no corpus/raw data and no admission"
        raise ContractError(msg)


def read_control(store: ArtifactStore, ref: ArtifactRef) -> dict[str, Any]:
    manifest = store.verify(ref)
    metadata = manifest["metadata"]
    rows = store.read_rows(ref, "reports")
    if (
        metadata.get("artifact_kind") != "handoff"
        or metadata.get("handoff_schema_version") != "1.0"
        or len(rows) != 1
        or json.loads(rows[0].get("payload_json", "null")) != control_payload(metadata)
        or metadata.get("eligible_for_training") is not False
    ):
        msg = "Expected a sealed current-schema Parquet handoff"
        raise ContractError(msg)
    return control_payload(metadata)


def require_corpus(store: ArtifactStore, ref: ArtifactRef, *, minimum_level: str = "L2") -> dict[str, Any]:
    from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION

    metadata = store.verify(ref)["metadata"]
    if (
        metadata.get("artifact_kind", "corpus") != "corpus"
        or metadata.get("publication_schema_version") != PUBLICATION_SCHEMA_VERSION
        or metadata.get("level") not in {"L1", "L2", "L3", "L4"}
        or metadata["level"] < minimum_level
    ):
        msg = "A legacy approval or handoff cannot replace a corpus admitted through current layer gates"
        raise ContractError(msg)
    return metadata


def source_view_metadata(store: ArtifactStore, parent: ArtifactRef, source_id: str) -> dict[str, Any]:
    metadata = require_corpus(store, parent, minimum_level="L1")
    if metadata.get("representation", "text") != "text":
        msg = "Source partitioning consumes the untokenized corpus representation"
        raise ContractError(msg)
    return {
        **metadata,
        "source_id": source_id,
        "processing_role": "corpus_view",
        "view_parent_artifact_id": parent.artifact_id,
        "view_source_id": source_id,
        "eligible_for_training": False,
    }
