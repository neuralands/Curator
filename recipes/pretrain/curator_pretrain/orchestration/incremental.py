# SPDX-License-Identifier: Apache-2.0
"""Read-only source update planning; no artifact or stage reuse is authorized here."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from curator_pretrain.core.contracts import ContractError, assert_level, digest
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

_VERSION = "2.0"
_NORMALIZATION_DEFAULTS = {
    "text_field": "text",
    "id_field": "id",
    "language": None,
    "data_types": ["other"],
    "upstream_level": None,
}
_SOURCE_KEYS = {"source_id", "revision", "normalization", "files"}
_FILE_KEYS = {"path", "file_order", "name", "bytes", "sha256"}
_STATUSES = ("new", "unchanged", "append", "changed", "removed")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ContractError(message)


def _optional_text(value: object) -> bool:
    return value is None or (isinstance(value, str) and bool(value))


def _normalization(source: dict[str, Any]) -> dict[str, Any]:
    fields = {key: source.get(key, default) for key, default in _NORMALIZATION_DEFAULTS.items()}
    _require(isinstance(fields["text_field"], str) and bool(fields["text_field"]), "Invalid source text_field")
    _require(
        all(_optional_text(fields[key]) for key in ("id_field", "language", "upstream_level")),
        "Invalid source normalization metadata",
    )
    types = fields["data_types"]
    _require(isinstance(types, list) and all(isinstance(item, str) for item in types), "Invalid source data_types")
    assert_level("L1", types)
    return {
        **fields,
        "data_types": list(types),
        "reader": source.get("reader"),
        "source_recipe": source.get("resolved_source_recipe"),
        "processing_profile": source.get("effective_processing_profile"),
        "role": source.get("role", "training"),
        "input_root": source.get("input_root"),
    }


def _validate_sources(sources: object) -> None:
    _require(isinstance(sources, list), "Snapshot sources must be a list")
    identities, paths = set(), set()
    for source in sources:
        _require(isinstance(source, dict) and set(source) == _SOURCE_KEYS, "Invalid snapshot source structure")
        identity = source["source_id"]
        _require(
            isinstance(identity, str) and bool(identity) and identity not in identities,
            "Snapshot source IDs must be nonempty and unique",
        )
        identities.add(identity)
        _require(_optional_text(source["revision"]), "Invalid snapshot revision")
        normalization = source["normalization"]
        _require(
            isinstance(normalization, dict)
            and set(normalization)
            == set(_NORMALIZATION_DEFAULTS) | {"reader", "source_recipe", "processing_profile", "role", "input_root"},
            "Invalid snapshot normalization fields",
        )
        _normalization(
            {
                **normalization,
                "resolved_source_recipe": normalization["source_recipe"],
                "effective_processing_profile": normalization["processing_profile"],
            }
        )
        files = source["files"]
        _require(isinstance(files, list) and bool(files), "Snapshot sources need nonempty file lists")
        source_paths = []
        for index, item in enumerate(files):
            _require(isinstance(item, dict) and set(item) == _FILE_KEYS, "Invalid snapshot file structure")
            filename = item["path"]
            _require(
                isinstance(filename, str) and bool(filename) and "\x00" not in filename, "Invalid snapshot file path"
            )
            path = Path(filename)
            # Historical paths need not exist, and must not be resolved against today's symlinks.
            _require(
                path.is_absolute()
                and bool(path.name)
                and not filename.startswith("//")
                and str(path) == filename
                and ".." not in path.parts
                and filename not in paths,
                "Snapshot paths must be canonical, absolute and unique",
            )
            paths.add(filename)
            source_paths.append(filename)
            _require(
                type(item["file_order"]) is int and item["file_order"] == index,
                "Snapshot file_order must be contiguous",
            )
            _require(item["name"] == path.name, "Snapshot file name does not match its path")
            _require(type(item["bytes"]) is int and item["bytes"] >= 0, "Invalid snapshot file size")
            _require(
                isinstance(item["sha256"], str) and re.fullmatch(r"[0-9a-f]{64}", item["sha256"]) is not None,
                "Invalid snapshot file SHA-256",
            )
        _require(source_paths == sorted(source_paths), "Snapshot files must be sorted by path")
    _require(
        [source["source_id"] for source in sources] == sorted(identities), "Snapshot sources must be sorted by ID"
    )


def _previous_snapshot(previous_plan: dict[str, Any] | None) -> dict[str, Any] | None:
    if previous_plan is None:
        return None
    _require(
        isinstance(previous_plan, dict)
        and previous_plan.get("kind") == "source_update_plan"
        and previous_plan.get("schema_version") == _VERSION,
        "Expected a previous source update plan",
    )
    snapshot = previous_plan.get("snapshot")
    _require(
        isinstance(snapshot, dict)
        and set(snapshot) == {"schema_version", "sources", "sha256"}
        and snapshot["schema_version"] == _VERSION,
        "Unsupported or malformed source snapshot",
    )
    _validate_sources(snapshot["sources"])
    payload = {"schema_version": _VERSION, "sources": snapshot["sources"]}
    _require(snapshot["sha256"] == digest(payload), "Source snapshot checksum mismatch")
    return snapshot


def _current_snapshot(config: dict[str, Any]) -> dict[str, Any]:
    _require(isinstance(config, dict) and isinstance(config.get("sources"), list), "Config requires a source list")
    sources = []
    for source in config["sources"]:
        _require(isinstance(source, dict), "Invalid source configuration")
        files = source.get("files")
        _require(isinstance(files, list) and bool(files), "Each source requires a nonempty file list")
        paths = []
        for filename in files:
            _require(isinstance(filename, str) and bool(filename), "Source paths must be nonempty strings")
            path = Path(filename).expanduser().resolve(strict=True)
            _require(path.is_file(), "Source input must be a regular file")
            paths.append(str(path))
        from curator_pretrain.registry.profiles import source_profile

        _require(
            "resolved_processing_profiles" in config and "resolved_source_recipe" in source,
            "Source planning requires load_config so current source and stage policies are resolved",
        )
        profile = source_profile(config, source["source_id"])
        profile["l1_plan"] = config["resolved_domain_plan"]["source_l1"][source["source_id"]]
        effective_source = {**source, "effective_processing_profile": profile}
        inventory = source_inventory({"files": paths})
        sources.append(
            {
                "source_id": source.get("source_id"),
                "revision": source.get("revision"),
                "normalization": _normalization(effective_source),
                "files": [{"path": filename, **item} for filename, item in zip(sorted(paths), inventory, strict=True)],
            }
        )
    _require(all(isinstance(source["source_id"], str) for source in sources), "Source IDs must be strings")
    sources.sort(key=lambda source: source["source_id"])
    _validate_sources(sources)
    payload = {"schema_version": _VERSION, "sources": sources}
    return {**payload, "sha256": digest(payload)}


def _source_update(previous: dict[str, Any] | None, current: dict[str, Any] | None) -> dict[str, Any]:
    old_files = {item["path"]: item for item in previous["files"]} if previous else {}
    new_files = {item["path"]: item for item in current["files"]} if current else {}
    common = old_files.keys() & new_files.keys()
    modified = sorted(
        path for path in common if any(old_files[path][key] != new_files[path][key] for key in ("bytes", "sha256"))
    )
    files = {
        "added": sorted(new_files.keys() - old_files.keys()),
        "unchanged": sorted(common - set(modified)),
        "modified": modified,
        "removed": sorted(old_files.keys() - new_files.keys()),
    }
    metadata_changed = bool(
        previous and current and any(previous[key] != current[key] for key in ("revision", "normalization"))
    )
    if previous is None:
        status = "new"
    elif current is None:
        status = "removed"
    elif modified or files["removed"] or metadata_changed:
        status = "changed"
    else:
        status = "append" if files["added"] else "unchanged"
    return {
        "source_id": (current or previous)["source_id"],
        "status": status,
        "metadata_changed": metadata_changed,
        "files": files,
        "required_actions": [
            "register_new_dataset_version",
            "ingest_current_source",
            "normalize_full_source",
        ]
        if status in {"new", "append", "changed"}
        else (["exclude_source_from_new_corpus_version"] if status == "removed" else []),
        "record_id_effect": {
            "new": "new_record_ids",
            "append": "all_record_ids_change",
            "changed": "recompute_from_source_snapshot_and_locator",
            "unchanged": "unchanged_for_same_normalization",
        }.get(status, "not_evaluated"),
        "reuse_candidates": {"raw_files": files["unchanged"], "normalized_l1": status == "unchanged"},
    }


def build_update_plan(config: dict[str, Any], previous_plan: dict[str, Any] | None = None) -> dict[str, Any]:
    """Hash current inputs and classify source changes without executing or skipping stages.

    A snapshot checksum detects accidental modification; it does not authenticate its author.
    The returned snapshot records the observed state, not an execution-time integrity lease.
    """
    previous = _previous_snapshot(previous_plan)
    snapshot = _current_snapshot(config)
    before = {source["source_id"]: source for source in previous["sources"]} if previous else {}
    after = {source["source_id"]: source for source in snapshot["sources"]}
    updates = [
        _source_update(before.get(identity), after.get(identity)) for identity in sorted(before.keys() | after.keys())
    ]
    summary = {status: sum(item["status"] == status for item in updates) for status in _STATUSES}
    changed = any(item["status"] != "unchanged" for item in updates)
    return {
        "kind": "source_update_plan",
        "schema_version": _VERSION,
        "execution_status": "not_started",
        "scope": "source_inventory_and_normalization_metadata",
        "update_policy": "versioned_sources",
        "stage_output_reuse": "not_evaluated",
        "downstream_status": "dependency_checks_pending",
        "previous_snapshot_sha256": previous["sha256"] if previous else None,
        "summary": summary,
        "sources": updates,
        "snapshot": snapshot,
        "reuse_requirements": [
            "Rehash live inputs and verify sealed artifacts before any future execution or reuse.",
            "Check producer code, dependencies and stage parameters separately; this plan does not compare them.",
            "Unchanged raw files are byte-reuse candidates only; append changes all snapshot-bound record IDs.",
            "Removed sources are absent from the new inventory; existing artifacts remain preserved.",
        ],
        "downstream": {
            "source_inputs_changed": changed,
            "required_actions": [
                "recompute_merge",
                "recompute_cross_source_dedup",
                "reevaluate_downstream_dependencies",
            ]
            if changed
            else [],
            "training_admission": "not_evaluated",
            "decontamination": "pending",
            "dataset_cpt": "pending",
        },
    }


def execute_update(
    config: dict[str, Any], previous_plan: dict[str, Any] | None = None, *, until: str = "normalize"
) -> dict[str, Any]:
    """Execute the current frozen source set through the existing verified DAG.

    An unchanged source can reuse complete, verified steps. An append creates
    a new complete source snapshot and all of its trace IDs; this never appends
    old L1 rows to a newly normalized source.
    """
    from curator_pretrain.orchestration.pipeline import MainPipeline

    plan = build_update_plan(config, previous_plan)
    pipeline = MainPipeline(config, source_update_snapshot=plan["snapshot"])
    pipeline.store.event(pipeline.run_id, "source_update_planned", plan=plan)
    result = pipeline.run(until)
    return {
        **result,
        "source_update": {
            "snapshot_sha256": plan["snapshot"]["sha256"],
            "summary": plan["summary"],
            "reuse_policy": "verified_complete_steps_only",
            "append_record_identity": "new_complete_snapshot_and_locators",
            "deleted_artifacts": False,
        },
    }
