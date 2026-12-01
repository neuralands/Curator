# SPDX-License-Identifier: Apache-2.0
"""Queries read committed evidence, including records in rejected/error channels."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .contracts import ArtifactRef, ContractError

if TYPE_CHECKING:
    from .artifacts import ArtifactStore


def _matching_rows(
    store: ArtifactStore, ref: ArtifactRef, channel: str, identity_column: str, identity: str
) -> list[dict[str, Any]]:
    """Read matches between the caller's initial and final artifact verification."""
    rows = []
    for path in sorted((store.root / ref.relative_path / channel).glob("*.parquet")):
        parquet = pq.ParquetFile(path)
        if identity_column not in parquet.schema_arrow.names:
            continue
        for batch in parquet.iter_batches(batch_size=1024):
            identities = batch[identity_column]
            identity_type = identities.type
            if pa.types.is_dictionary(identity_type):
                identity_type = identity_type.value_type
            if isinstance(identity, str) and (
                pa.types.is_string(identity_type)
                or pa.types.is_large_string(identity_type)
                or pa.types.is_string_view(identity_type)
            ):
                mask = pc.equal(identities, identity)
            else:
                # Auxiliary channels need not have string IDs; preserve Python equality.
                mask = pa.array([value == identity for value in identities.to_pylist()], type=pa.bool_())
            rows.extend(batch.filter(mask).to_pylist())
    return rows


def trace_record(store: ArtifactStore, artifact_id: str, record_id: str) -> dict[str, Any]:
    visited: set[tuple[str, str]] = set()

    def walk(ref: ArtifactRef, identity: str) -> dict[str, Any]:
        key = (ref.artifact_id, identity)
        if key in visited:
            return {"artifact_id": ref.artifact_id, "record_id": identity, "already_visited": True}
        visited.add(key)
        manifest = store.verify(ref)
        records = {
            channel: _matching_rows(store, ref, channel, "trace_record_id", identity)
            for channel in ("data", "rejected", "errors", "attributes", "decisions")
        }
        parents = {item["artifact_id"]: ArtifactRef(**item) for item in manifest["inputs"]}
        edges = _matching_rows(store, ref, "lineage", "output_record_id", identity)
        store.verify(ref)
        if any(edge["input_artifact_id"] not in parents for edge in edges):
            msg = "Lineage refers to an undeclared input artifact"
            raise ContractError(msg)
        return {
            "artifact_id": ref.artifact_id,
            "record_id": identity,
            "operation": manifest["operation"],
            "metadata": manifest["metadata"],
            "records": records,
            "relations": edges,
            "parents": [walk(parents[edge["input_artifact_id"]], edge["input_record_id"]) for edge in edges],
        }

    return walk(store.resolve(artifact_id), record_id)


def compare_artifacts(store: ArtifactStore, left_id: str, right_id: str) -> dict[str, Any]:
    left_ref, right_ref = store.resolve(left_id), store.resolve(right_id)
    if any(store.verify(ref)["metadata"].get("artifact_kind", "corpus") != "corpus" for ref in (left_ref, right_ref)):
        msg = "Record comparison consumes corpus artifacts; inspect report/attribute tables separately"
        raise ContractError(msg)
    left = {r["trace_record_id"]: r for r in store.read_rows(left_ref)}
    right = {r["trace_record_id"]: r for r in store.read_rows(right_ref)}
    return {
        "left": left_ref.to_dict(),
        "right": right_ref.to_dict(),
        "added_record_ids": sorted(right.keys() - left.keys()),
        "removed_record_ids": sorted(left.keys() - right.keys()),
        "changed_record_ids": sorted(key for key in left.keys() & right.keys() if left[key] != right[key]),
        "evaluation_status": "not_an_effectiveness_evaluation",
    }
