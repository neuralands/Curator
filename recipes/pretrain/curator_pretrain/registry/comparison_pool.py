# SPDX-License-Identifier: Apache-2.0
"""Freeze the training comparison population independently of evaluation coverage."""

from __future__ import annotations

from curator_pretrain.core.contracts import ContractError, digest


def members(settings: dict, *, required: bool = True) -> tuple[str | None, tuple[str, ...]]:
    single = settings.get("reference_pool_artifact_id")
    many = settings.get("reference_pool_members", [])
    if not isinstance(many, list) or any(not isinstance(k, str) or not k for k in many) or len(set(many)) != len(many):
        msg = "reference_pool_members requires distinct pinned artifact IDs"
        raise ContractError(msg)
    if single and many:
        msg = "Choose the single reference Pool or its ordered list of domain snapshots"
        raise ContractError(msg)
    ids = tuple(many) if many else (single,) if single else ()
    mode = settings.get("pool_mode", "incremental" if ids else None)
    if mode is None and not required:
        return None, ()
    if mode not in {"initial", "incremental"}:
        msg = "Choose dedup.pool_mode initial or incremental before executing Global Exact"
        raise ContractError(msg)
    if (mode == "incremental") != bool(ids):
        msg = "Initial Pool requires candidates only. Incremental Pool requires pinned reference members"
        raise ContractError(msg)
    return mode, ids


def coalesce(pipeline, historical):
    from curator_pretrain.orchestration.domain_views import domain_view

    grouped = {}
    for ref in historical:
        meta = pipeline.store.verify(ref)["metadata"]
        if meta.get("processing_role") == "corpus_view" and meta.get("view_mode") == "routes":
            group = meta["view_parent_artifact_id"]
            grouped.setdefault(group, []).append((ref, meta["view_domains"]))
        else:
            grouped.setdefault(ref.artifact_id, []).append((ref, None))
    results = []
    for parent, items in grouped.items():
        if len(items) == 1:
            results.append(items[0][0])
        elif any(domains is None for _, domains in items):
            msg = "Reference list selected both a parent and its domain view"
            raise ContractError(msg)
        else:
            domains = tuple(sorted({d for _, ds in items for d in ds}))
            results.append(domain_view(pipeline, pipeline.store.resolve(parent), domains))
    return tuple(results)


def occurrence_ids(store, refs):
    """Check source versions across composite views while indexing the physical occurrences once."""
    versions = {}
    columns = ["trace_record_id", "trace_source_id", "trace_source_snapshot_id", "trace_source_revision"]
    for ref in refs:
        for row in store.iter_rows(ref, columns=columns):
            source = row["trace_source_id"]
            version = (row["trace_source_snapshot_id"], row["trace_source_revision"])
            if not source or not version[0] or versions.setdefault(source, version) != version:
                msg = f"Conflicting or missing raw snapshot in comparison Pool for {source!r}"
                raise ContractError(msg)
            yield row["trace_record_id"], "", None


def describe(store, candidates, historical, config: dict, *, requested=None) -> dict:
    mode, expected = members(config["dedup"])
    declared = historical if requested is None else requested
    if not candidates or tuple(r.artifact_id for r in declared) != expected:
        msg = "The effective Pool members disagree with the declared roles or order"
        raise ContractError(msg)
    if {r.artifact_id for r in candidates} & set(expected):
        msg = "A candidate is also listed as historical"
        raise ContractError(msg)
    ordered = (*candidates, *historical)
    if len({r.artifact_id for r in ordered}) != len(ordered):
        msg = "A Pool artifact occurs more than once across candidate/reference inputs"
        raise ContractError(msg)
    members_list = []
    revisions = {}
    for ordinal, ref in enumerate(ordered):
        manifest = store.verify(ref)
        metadata = manifest["metadata"]
        level = metadata.get("level")
        role = "candidate" if ordinal < len(candidates) else "reference"
        if level not in ({"L1"} if role == "candidate" else {"L1", "L2"}) or metadata.get("diagnostic_only"):
            msg = f"Invalid {role} comparison input {ref.artifact_id} at level {level}"
            raise ContractError(msg)
        source = metadata.get("source_id")
        source_plan = (metadata.get("l1_plan") or {}).get("contract", {})
        revision = (source_plan.get("source") or {}).get(
            "revision", metadata.get("revision", metadata.get("source_revision"))
        )
        source_version = (
            revision,
            metadata.get("raw_parent_artifact_id"),
            (metadata.get("l1_plan") or {}).get("sha256"),
        )
        if source and revisions.setdefault(source, source_version) != source_version:
            msg = f"Conflicting source revisions in one comparison Pool: {source}"
            raise ContractError(msg)
        members_list.append(
            {
                "role": role,
                "ordinal": ordinal,
                "ref": ref.to_dict(),
                "source": source,
                "revision": revision,
                "level": level,
                "rows": manifest["counts"]["data"],
                "l1_recipe": (metadata.get("l1_plan") or {}).get("sha256"),
                "raw": metadata.get("raw_parent_artifact_id"),
            }
        )
    plan = config["resolved_domain_plan"]
    body = {
        "schema_version": "1",
        "pool_mode": mode,
        "members": members_list,
        "reference_snapshots": [r.to_dict() for r in declared],
        "fuzzy_scope": plan["fuzzy_scope"],
        "source_priority": config["dedup"].get("source_priority", []),
        "global_exact": "all_members",
        "domain_policies": {d: digest(p["dedup"]) for d, p in plan["policies"].items()},
    }
    return {**body, "sha256": digest(body)}


def attest(store, proofs: dict, pool, exact_id: str) -> dict:
    """Reconstruct roles from actual merge parents and tie them to the common Exact input."""
    pool_manifest = proofs[pool.artifact_id][1]
    descriptor = pool_manifest["operation"]["effective_parameters"].get("comparison_pool", {})
    payload = dict(descriptor)
    if payload.pop("sha256", None) != digest(payload):
        msg = "Invalid frozen comparison descriptor"
        raise ContractError(msg)
    entries = payload["members"]
    roles = [v["role"] for v in entries]
    if (
        not roles
        or roles[0] != "candidate"
        or set(roles) - {"candidate", "reference"}
        or roles != sorted(roles)
        or (payload["pool_mode"] == "initial") != ("reference" not in roles)
        or payload["pool_mode"] not in {"initial", "incremental"}
        or [v["ordinal"] for v in entries] != list(range(len(entries)))
        or [v["ref"] for v in entries] != pool_manifest["inputs"]
    ):
        msg = "Comparison roles, order and actual input ancestry differ"
        raise ContractError(msg)
    for entry in entries:
        ref, origin = proofs[entry["ref"]["artifact_id"]]
        metadata = origin["metadata"]
        source_plan = (metadata.get("l1_plan") or {}).get("contract", {})
        revision = (source_plan.get("source") or {}).get(
            "revision", metadata.get("revision", metadata.get("source_revision"))
        )
        if (
            entry["source"] != metadata.get("source_id")
            or entry["revision"] != revision
            or entry["raw"] != metadata.get("raw_parent_artifact_id")
            or entry["l1_recipe"] != (metadata.get("l1_plan") or {}).get("sha256")
            or ref.to_dict() != entry["ref"]
            or origin["metadata"]["level"] != entry["level"]
            or origin["counts"]["data"] != entry["rows"]
        ):
            msg = "Comparison member differs from the frozen corpus"
            raise ContractError(msg)
    # Re-derive the coverage of every coalesced historical view from committed, immutable references.
    from curator_pretrain.core.contracts import ArtifactRef

    def coverage(refs):
        resolved = {}
        for value in refs:
            manifest = store.verify(ArtifactRef(**value))
            meta = manifest["metadata"]
            if meta.get("processing_role") == "corpus_view" and meta.get("view_mode") == "routes":
                resolved.setdefault(meta["view_parent_artifact_id"], set()).update(meta["view_domains"])
            else:
                resolved.setdefault(value["artifact_id"], set()).add("*")
        return resolved

    if coverage(payload["reference_snapshots"]) != coverage([e["ref"] for e in entries if e["role"] == "reference"]):
        msg = "Actual historical view membership differs from the pinned snapshots"
        raise ContractError(msg)
    parents = proofs[exact_id][1]["inputs"]
    if len(parents) != 1 or proofs[parents[0]["artifact_id"]][1]["inputs"] != [pool.to_dict()]:
        msg = "Common Global Exact must consume the routed view of this precise comparison Pool"
        raise ContractError(msg)
    return descriptor
