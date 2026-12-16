# SPDX-License-Identifier: Apache-2.0
"""Keep DF on the ordered, whitespace-only source even when L1 changes."""

from __future__ import annotations

import json
from copy import copy
from typing import TYPE_CHECKING

from curator_pretrain.core.artifacts import _json_new
from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest
from curator_pretrain.registry.l1_plan import describe_l1, require_ordered_source, whitespace

if TYPE_CHECKING:
    from pathlib import Path

    from curator_pretrain.core.artifacts import ArtifactStore
    from curator_pretrain.orchestration.pipeline import MainPipeline


def _key(manifest: dict) -> str:
    metadata = manifest["metadata"]
    return digest(
        {
            "raw": metadata["raw_parent_artifact_id"],
            "baseline": metadata["l1_plan"]["df_baseline_sha256"],
            "code": manifest["code"]["source_files"],
            "native": manifest["code"]["native_source_files"],
            "dependencies": manifest["code"]["dependencies"],
        }
    )


def _pointer(store: ArtifactStore, manifest: dict) -> Path:
    return store.root / "cache" / "normalized-df" / (_key(manifest) + ".json")


def check_baseline(candidate: dict, baseline: dict) -> None:
    plan = require_ordered_source(baseline, df_only=baseline["metadata"].get("l1_usage") == "df_only")
    if plan["sha256"] != plan["df_baseline_sha256"] or _key(candidate) != _key(baseline):
        msg = "DF requires the same sealed L0, reader, source construction, baseline cleaner, Exact and ordering"
        raise ContractError(msg)


def register_baseline(store: ArtifactStore, ref: ArtifactRef) -> None:
    manifest = store.verify(ref)
    check_baseline(manifest, manifest)
    try:
        _json_new(_pointer(store, manifest), ref.to_dict())
    except FileExistsError:
        # First complete publisher wins. Every consumer rechecks the target.
        pass


def df_view(store: ArtifactStore, ref: ArtifactRef, *, pipeline: MainPipeline | None = None) -> ArtifactRef:
    manifest = store.verify(ref)
    metadata = manifest["metadata"]
    plan = metadata.get("l1_plan")
    if not plan:
        return ref  # Legacy pre-Clean ordered source in an existing reference Pool.
    if plan["sha256"] == plan["df_baseline_sha256"]:
        check_baseline(manifest, manifest)
        return ref
    pointer = _pointer(store, manifest)
    if not pointer.exists():
        if pipeline is None:
            msg = "DF baseline is missing. Run decontam with access to the same sealed L0."
            raise ContractError(msg)
        _build_baseline(pipeline, manifest)
    baseline = ArtifactRef(**json.loads(pointer.read_bytes()))
    check_baseline(manifest, store.verify(baseline))
    return baseline


def _build_baseline(pipeline: MainPipeline, manifest: dict) -> None:
    from curator_pretrain.orchestration.domain_dispatch import scoped_pipeline

    metadata = manifest["metadata"]
    config = pipeline.store.run_info(manifest["pipeline_run_id"])["config"]
    source = next(s for s in config["sources"] if s["source_id"] == metadata["source_id"])
    base = copy(pipeline)
    base.config = config
    scoped = scoped_pipeline(base, source["processing_domain"], source=source)
    scoped.domain_parent = pipeline
    scoped.df_only = True
    profile = metadata["processing_profile"]
    default = whitespace(profile["policy"]["normalize"]["max_whitespace_run_chars"])
    scoped.components.update(cleaner=[default], after_clean=[], rules=[])
    if source.get("record_recipes"):
        source = {
            **source,
            "record_recipes": {
                name: {**binding, "components": [default.describe()]}
                for name, binding in source["record_recipes"].items()
            },
        }
    plan = describe_l1(source, profile, scoped.components, scoped.config["execution"]["data_mode"])
    if plan["sha256"] != metadata["l1_plan"]["df_baseline_sha256"]:
        msg = "Frozen source components are unavailable for the original DF policy"
        raise ContractError(msg)
    scoped.domain_execution["df_only_baseline"] = plan["sha256"]
    raw = pipeline.store.resolve(metadata["raw_parent_artifact_id"])
    baseline = scoped._normalize(source, raw)
    check_baseline(manifest, pipeline.store.verify(baseline))
