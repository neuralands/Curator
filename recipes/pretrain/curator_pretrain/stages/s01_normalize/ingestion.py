# SPDX-License-Identifier: Apache-2.0
"""Seal original assets through the common artifact transaction."""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any

from curator_pretrain.core.contracts import LEVEL_SCHEMA_VERSION, ArtifactRef, digest

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.orchestration.tracked_run import TrackedRun


def ingest_source(run: TrackedRun, source: dict[str, Any], inventory: list[dict[str, Any]]) -> ArtifactRef:
    snapshot_id = "snapshot_" + digest(
        {"source": source["source_id"], "revision": source.get("revision"), "files": inventory}
    )
    parameters = {
        "source_id": source["source_id"],
        "revision": source.get("revision"),
        "files": inventory,
        "data_types": source.get("data_types", ["other"]),
        "language": source.get("language"),
        "role": source.get("role", "training"),
        "upstream_level": source.get("upstream_level"),
        **({"processing_domain": source["processing_domain"]} if source.get("processing_domain") else {}),
    }

    def apply(snapshot: Snapshot) -> dict[str, Any]:
        for item, filename in zip(inventory, sorted(source["files"]), strict=True):
            snapshot.copy_raw(Path(filename), f"{item['file_order']:06d}-{item['name']}", item["sha256"])
        provenance = {
            **parameters,
            "source_snapshot_id": snapshot_id,
            "actual_input_paths": source["files"],
            "upstream_level": source.get("upstream_level"),
            "role": source.get("role", "training"),
            "data_types": source.get("data_types", ["other"]),
            "language": source.get("language"),
            "level": "L0",
            "level_schema_version": LEVEL_SCHEMA_VERSION,
        }
        (snapshot.work / ".provenance.json").write_text(json.dumps(provenance, ensure_ascii=False, indent=2) + "\n")
        return provenance

    return run._execute(
        "ingest:" + source["source_id"], parameters, (), apply, "source_" + digest(source["source_id"])[:16]
    )
