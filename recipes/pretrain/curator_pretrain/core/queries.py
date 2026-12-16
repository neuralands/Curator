# SPDX-License-Identifier: Apache-2.0
"""Queries read committed evidence, including records in rejected/error channels."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ArtifactRef, ContractError

if TYPE_CHECKING:
    from curator_pretrain.core.artifacts import ArtifactStore


def _matching_rows(  # noqa: PLR0913
    store: ArtifactStore,
    ref: ArtifactRef,
    channel: str,
    identity_column: str,
    identity: str,
    *,
    matched_files: set[str] | None = None,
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
            matches = batch.filter(mask)
            if matches.num_rows and matched_files is not None:
                matched_files.add(path.relative_to(store.root / ref.relative_path).as_posix())
            rows.extend(matches.to_pylist())
    return rows


def trace_record(store: ArtifactStore, artifact_id: str, record_id: str) -> dict[str, Any]:
    visited: dict[tuple[str, str, str | None], bool] = {}

    def walk(ref: ArtifactRef, identity: str, raw_locator: str | None = None) -> dict[str, Any]:
        key = (ref.artifact_id, identity, raw_locator)
        if key in visited:
            return {
                "artifact_id": ref.artifact_id,
                "record_id": identity,
                "already_visited": True,
                "found": visited[key],
            }
        visited[key] = False
        manifest = store.verify(ref)
        matched_files = set()
        records = {
            channel: _matching_rows(store, ref, channel, "trace_record_id", identity, matched_files=matched_files)
            for channel in ("data", "rejected", "errors", "attributes", "decisions")
        }
        parents = {item["artifact_id"]: ArtifactRef(**item) for item in manifest["inputs"]}
        edges = _matching_rows(store, ref, "lineage", "output_record_id", identity, matched_files=matched_files)
        from curator_pretrain.core.file_labels import SCHEMA as FILE_LABEL_SCHEMA
        from curator_pretrain.core.file_labels import label_links, label_path

        file_labels = label_links(store.root / ref.relative_path, manifest, matched_files)
        store.verify(ref)
        if any(edge["input_artifact_id"] not in parents for edge in edges):
            msg = "Lineage refers to an undeclared input artifact"
            raise ContractError(msg)
        locator = next(
            (
                row.get("trace_source_locator")
                for values in records.values()
                for row in values
                if row.get("trace_source_locator")
            ),
            raw_locator,
        )
        raw_origin = None
        if manifest["metadata"].get("level") == "L0" and locator is not None:
            from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path

            position = json.loads(locator)
            metadata = manifest["metadata"]
            entry = next(
                (
                    item
                    for item in metadata["files"]
                    if item["file_order"] == position.get("file_order") and item["name"] == position.get("file")
                ),
                None,
            )
            if entry is None:
                msg = "Trace locator is absent from its declared raw parent"
                raise ContractError(msg)
            raw_origin = {
                "artifact": ref.to_dict(),
                "source_snapshot_id": metadata["source_snapshot_id"],
                "original_file": str(raw_file_path(store.root / ref.relative_path, entry, metadata)),
                "original_sha256": entry["sha256"],
                "locator": position,
                "source_label_table": str(store.root / ref.relative_path / "source_labels.parquet")
                if metadata.get("source_label_schema_version")
                else None,
                "source_file_label": str(
                    store.root / ref.relative_path / label_path(f"raw/{entry['file_order']:06d}-{entry['name']}")
                )
                if metadata.get("file_label_schema_version") == FILE_LABEL_SCHEMA
                else None,
            }
            if binding := metadata.get("upstream_binding"):
                from curator_pretrain.registry.l0_annotations import cached_store, file_identity, record_identity

                subject = file_identity(metadata, metadata, entry)
                annotations = cached_store(binding)
                accepted = annotations.require_file(subject)
                inherited = "inheritance" in accepted
                export = ({"path": accepted["certificate"]["labels_path"],
                           "sha256": accepted["certificate"]["labels_sha256"]}
                          if inherited else accepted["manifest"]["exports"]["labels"])
                raw_origin.update(
                    source_file_label=str(annotations.local(export["path"])),
                    labels_sha256=export["sha256"],
                    certificate_sha256=accepted["certificate_sha256"],
                    trace_l0_record_id=None if inherited else record_identity(subject, position),
                    label_scope="file" if inherited else "record",
                )
        parent_results = [walk(parents[edge["input_artifact_id"]], edge["input_record_id"], locator) for edge in edges]
        if not edges and not any(records.values()):
            parent_results = [walk(parent, identity, locator) for parent in parents.values()]
            parent_results = [result for result in parent_results if result.get("found")]
        found = bool(any(records.values()) or raw_origin or any(result.get("found") for result in parent_results))
        visited[key] = found
        return {
            "artifact_id": ref.artifact_id,
            "record_id": identity,
            "operation": manifest["operation"],
            "metadata": manifest["metadata"],
            "records": records,
            "file_labels": file_labels,
            "relations": edges,
            "raw_origin": raw_origin,
            "found": found,
            "found_in_output": bool(any(records.values())),
            "parents": parent_results,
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
