# SPDX-License-Identifier: Apache-2.0
"""Reconcile dense Exact, Fuzzy and eval decisions by frozen occurrence and text identity."""

from __future__ import annotations

import json
from collections import Counter
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import sqlite3

import pyarrow as pa

from curator_pretrain.core.contracts import ArtifactRef, ContractError, canonical_json
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.stages.s02_curation.file_detection import DetectionIndex

MARK = pa.struct(
    [
        ("contaminated", pa.bool_()),
        ("max_overlap", pa.float64()),
        ("matched_hashes_uint64", pa.list_(pa.string())),
    ]
)
SCHEMA = pa.schema(
    [
        ("trace_record_id", pa.string()),
        ("trace_clean_keep", pa.bool_()),
        ("trace_selection_reason", pa.string()),
        ("trace_decision_status", pa.string()),
        ("trace_decision_reasons", pa.list_(pa.string())),
        ("trace_comparison_role", pa.string()),
        ("trace_exact_protection_domains", pa.list_(pa.string())),
        ("trace_exact_representative", pa.string()),
        ("trace_fuzzy_representatives", pa.list_(pa.string())),
        ("trace_representative_next", pa.string()),
        ("trace_resolved_representative", pa.string()),
        ("trace_decon_result", MARK),
    ]
)
FIELDS = {
    "exact": ["exact_duplicate", "exact_representative_record_id", "trace_exact_protection_domains"],
    "fuzzy": [
        "fuzzy_duplicate",
        "dup_representative_record_id",
        "fuzzy_retained_by_profile",
        "trace_substring_removed",
    ],
    "mark": ["trace_decon_result"],
}


def _vote(identity, routes, evidence, inherited_policy):
    exact = evidence.get(("exact", "all"))
    if exact is None:
        raise ContractError("Global Exact omits an official L1 occurrence")
    protected = sorted(set(exact["trace_exact_protection_domains"]))
    if not isinstance(routes, list) or len(routes) != 1 or not set(routes) <= set(protected):
        raise ContractError("Exact lost an occurrence's eval protection domains")
    ex = exact["exact_duplicate"]
    exrep = exact["exact_representative_record_id"]
    if type(ex) is not bool or not exrep or (exrep == identity) == ex:
        raise ContractError("Inconsistent native Exact representative")
    reasons, pending = [], []
    if ex:
        reasons.append("exact_duplicate")
    if set(protected) - set(routes) and inherited_policy != "union":
        pending.append("exact_scope_pending_review")
    mark = evidence.get(("mark", "+".join(protected)), {}).get("trace_decon_result")
    if mark is None:
        pending.append("joint_eval_missing")
    elif type(mark.get("contaminated")) is not bool:
        raise ContractError("Invalid independent eval attribute")
    elif mark["contaminated"]:
        reasons.append("eval_feature_overlap")
    decisions = []
    for domain in routes:
        f = evidence.get(("fuzzy", domain))
        if f is None:
            pending.append("domain_fuzzy_missing")
            continue
        if type(f["fuzzy_duplicate"]) is not bool or type(f["fuzzy_retained_by_profile"]) is not bool:
            raise ContractError("Invalid native Fuzzy flags")
        rep = f["dup_representative_record_id"]
        if not rep or (rep == identity) == f["fuzzy_duplicate"]:
            raise ContractError("Inconsistent native Fuzzy representative")
        substantive = f["fuzzy_duplicate"] and not f["fuzzy_retained_by_profile"]
        decisions.append(
            (rep if substantive else None, bool(f.get("trace_substring_removed")), f["fuzzy_retained_by_profile"])
        )
        if f["fuzzy_duplicate"]:
            reasons.append("fuzzy_duplicate" if substantive else "fuzzy_retained_by_profile")
    targets = sorted({v[0] for v in decisions if v[0]})
    if len({v[:2] for v in decisions}) > 1:
        pending.append("multi_route_decisions_disagree")
    if any(v[1] for v in decisions):
        reasons.append("substring_exclusion")
    next_id = exrep if ex else targets[0] if targets else None
    action = (
        "pending"
        if pending
        else "exclude"
        if "eval_feature_overlap" in reasons or "substring_exclusion" in reasons
        else "duplicate"
        if next_id
        else "keep"
    )
    attrs = {
        "trace_record_id": identity,
        "trace_exact_representative": exrep,
        "trace_fuzzy_representatives": targets,
        "trace_exact_protection_domains": protected,
        "trace_representative_next": next_id,
        "trace_decon_result": mark,
        "trace_decision_reasons": list(dict.fromkeys([*pending, *reasons])),
    }
    cycle_ok = (
        len(routes) == 1 and not any(v[2] for v in decisions) and len(set([*targets, exrep] if ex else targets)) <= 1
    )
    return action, next_id, cycle_ok, attrs


def decision_rows(db, policy):
    """Merge two identity-ordered narrow scans. Extra pre-Exact occurrences are expected in branches."""
    documents = db.execute(
        "SELECT identity,numeric_id,json_extract(body,'$.trace_processing_routes'),role "
        "FROM documents JOIN roles ON roles.id=documents.identity ORDER BY identity"
    )
    branch_rows = iter(db.execute("SELECT id,kind,scope,value FROM evidence ORDER BY id,kind,scope"))
    evidence_row = next(branch_rows, None)
    for identity, priority, routes, role in documents:
        evidence = {}
        while evidence_row is not None and evidence_row[0] <= identity:
            rid, kind, scope, payload = evidence_row
            if rid == identity:
                evidence[kind, scope] = json.loads(payload)
            evidence_row = next(branch_rows, None)
        action, edge, safe, attrs = _vote(identity, json.loads(routes), evidence, policy)
        yield (
            identity,
            priority,
            role,
            action,
            edge,
            int(safe),
            identity if action == "keep" else None,
            None,
            canonical_json(attrs).decode(),
        )


def _resolve_shortcuts(db: sqlite3.Connection) -> None:
    """Resolve original edges on disk; retain both immediate and terminal references."""
    # Most native duplicate edges point directly to an admissible representative.
    # Complete these in one statement, keeping the original edges for the audit.
    db.execute(
        "UPDATE decision AS d SET terminal=winner.terminal FROM decision AS winner "
        "WHERE d.state='duplicate' AND d.terminal IS NULL AND d.next=winner.id AND winner.state='keep'"
    )
    # Resolve long, acyclic paths in bulk. Keep the original next edge untouched
    # for the exact cycle and pending-representative policy below.
    db.execute("CREATE TEMP TABLE jumps(id TEXT PRIMARY KEY, target TEXT) WITHOUT ROWID")
    db.execute("INSERT INTO jumps SELECT id,next FROM decision WHERE state='duplicate' AND terminal IS NULL")
    remaining = db.execute("SELECT count(*) FROM jumps").fetchone()[0]
    for _ in range(remaining.bit_length()):
        db.execute(
            "UPDATE decision AS d SET terminal=w.terminal FROM jumps j JOIN decision w ON j.target=w.id "
            "WHERE d.id=j.id AND w.terminal IS NOT NULL AND d.terminal IS NULL"
        )
        db.execute("DELETE FROM jumps WHERE id IN (SELECT id FROM decision WHERE terminal IS NOT NULL)")
        if not db.execute("SELECT 1 FROM jumps LIMIT 1").fetchone():
            break
        db.execute("CREATE TEMP TABLE leap AS SELECT a.id,b.target FROM jumps a JOIN jumps b ON b.id=a.target")
        db.execute("UPDATE jumps AS j SET target=l.target FROM leap l WHERE l.id=j.id")
        db.execute("DROP TABLE leap")
    db.execute("DROP TABLE jumps")


def resolve_representatives(db: sqlite3.Connection) -> None:
    _resolve_shortcuts(db)
    db.execute("CREATE TEMP TABLE walk(pos INTEGER PRIMARY KEY, id TEXT UNIQUE)")
    while head := db.execute(
        "SELECT id FROM decision WHERE state='duplicate' AND terminal IS NULL LIMIT 1"
    ).fetchone():
        db.execute("DELETE FROM walk")
        identity, problem, terminal = head[0], None, None
        while True:
            existing = db.execute("SELECT pos FROM walk WHERE id=?", (identity,)).fetchone()
            if existing:
                cycle = existing[0]
                eligible = db.execute(
                    "SELECT min(d.safe AND d.role='candidate') FROM walk w JOIN decision d USING(id) WHERE w.pos>=?",
                    (cycle,),
                ).fetchone()[0]
                if eligible:
                    terminal = db.execute(
                        "SELECT id FROM walk JOIN decision USING(id) WHERE pos>=? ORDER BY priority,id LIMIT 1",
                        (cycle,),
                    ).fetchone()[0]
                    db.execute(
                        "UPDATE decision SET state='keep',terminal=id,note='representative_reselected' WHERE id=?",
                        (terminal,),
                    )
                else:
                    problem = "representative_cycle_pending_review"
                break
            item = db.execute("SELECT state,next,terminal FROM decision WHERE id=?", (identity,)).fetchone()
            if item is None:
                problem = "missing_representative"
                break
            state, next_id, settled = item
            if state in {"pending", "exclude"}:
                problem = "representative_unavailable"
                break
            if settled is not None:
                terminal = settled
                break
            if state != "duplicate" or next_id is None:
                raise ContractError("Invalid unresolved representative edge")
            db.execute("INSERT INTO walk(id) VALUES(?)", (identity,))
            identity = next_id
        if problem:
            db.execute("UPDATE decision SET state='pending',note=? WHERE id IN (SELECT id FROM walk)", (problem,))
        else:
            db.execute("UPDATE decision SET terminal=? WHERE id IN (SELECT id FROM walk)", (terminal,))


def build_attributes(pipeline, official, pool, branches):
    from curator_pretrain.registry.comparison_pool import occurrence_ids

    unique = tuple(dict.fromkeys((official, pool, *branches.values())))
    policy = pipeline.config["domain_routing"].get("exact_protection", "pending_review")

    def apply(snapshot):
        index = DetectionIndex(
            snapshot.work.parent / "scratch" / "build-decisions",
            cache_kib=pipeline.config["artifact_io"]["sqlite_cache_kib"],
            quota_bytes=partitioned_settings(pipeline.config["execution"])["spill_quota_bytes"],
        )
        try:
            index.prepare(
                pipeline.store,
                official,
                normalized=False,
                payload_fields=("trace_processing_routes",),
                source_priority=tuple(pipeline.config["dedup"].get("source_priority", [])),
            )
            db = index.db
            db.execute(
                "CREATE TABLE evidence(id TEXT, kind TEXT, scope TEXT, hash TEXT, value TEXT, PRIMARY KEY(id,kind,scope)) WITHOUT ROWID"
            )
            for (kind, scope), ref in branches.items():
                required = ["trace_record_id", "trace_content_hash", *FIELDS[kind]]

                def entries(
                    ref: ArtifactRef = ref, required: list[str] = required, kind: str = kind, scope: str = scope
                ):
                    for row in pipeline.store.iter_rows(ref, columns=required):
                        if any(row.get(k) is None for k in required if k != "trace_substring_removed"):
                            raise ContractError("Branch omits a required detection field")
                        yield (
                            row["trace_record_id"],
                            kind,
                            scope,
                            row["trace_content_hash"],
                            canonical_json(row).decode(),
                        )

                db.executemany("INSERT INTO evidence VALUES(?,?,?,?,?)", entries())
                index.quota()
            if db.execute(
                "SELECT 1 FROM evidence e JOIN documents d ON d.identity=e.id WHERE e.hash!=d.hash LIMIT 1"
            ).fetchone():
                raise ContractError("Attributes refer to another content version of an occurrence")
            descriptor = pipeline.store.verify(pool)["operation"]["effective_parameters"]["comparison_pool"]
            db.execute("CREATE TABLE roles(id TEXT PRIMARY KEY,role TEXT) WITHOUT ROWID")
            for member in descriptor["members"]:
                ref = ArtifactRef(**member["ref"])
                db.executemany(
                    "INSERT INTO roles VALUES(?,?)",
                    ((row[0], member["role"]) for row in occurrence_ids(pipeline.store, (ref,))),
                )
            if (
                db.execute("SELECT id FROM roles EXCEPT SELECT identity FROM documents LIMIT 1").fetchone()
                or db.execute("SELECT identity FROM documents EXCEPT SELECT id FROM roles LIMIT 1").fetchone()
            ):
                raise ContractError("Comparison roles differ from the official L1 cohort")
            db.execute(
                "CREATE TABLE decision(id TEXT PRIMARY KEY, priority INTEGER, role TEXT, state TEXT, next TEXT, safe INTEGER, terminal TEXT, note TEXT, attrs TEXT) WITHOUT ROWID"
            )
            db.executemany("INSERT INTO decision VALUES(?,?,?,?,?,?,?,?,?)", decision_rows(db, policy))
            db.execute("CREATE INDEX unsettled ON decision(id) WHERE state='duplicate' AND terminal IS NULL")
            resolve_representatives(db)
            counts = Counter()

            def attributes():
                for role, state, terminal, note, content in db.execute(
                    "SELECT role,state,terminal,note,attrs FROM decision"
                ):
                    attrs = json.loads(content)
                    action = "exclude" if state == "duplicate" else state
                    counts[(role, action)] += 1
                    reasons = attrs["trace_decision_reasons"]
                    if note:
                        reasons.insert(0, note)
                    if role == "reference":
                        reasons.insert(0, "historical_reference")
                    yield {
                        **attrs,
                        "trace_clean_keep": action == "keep" and role == "candidate",
                        "trace_selection_reason": next(iter(reasons), "kept"),
                        "trace_comparison_role": role,
                        "trace_decision_status": action,
                        "trace_resolved_representative": terminal,
                    }

            index.add_attributes(attributes())
            index.quota()
            pipeline._join_detection_files(snapshot, official, index.export(snapshot, SCHEMA))
            summary = {
                r: {s: counts[(r, s)] for s in ("keep", "exclude", "pending")} for r in ("candidate", "reference")
            }
            if sum(sum(c.values()) for c in summary.values()) != index.count:
                raise ContractError("Build L2 does not conserve the complete official cohort")
        finally:
            index.close()
        return {
            "level": "L1",
            "normalization_status": "completed",
            "processing_role": "independent_decision_detection",
            "selection_status": "pending",
            "diagnostic_only": True,
            "eligible_for_training": False,
            "decision_counts": summary,
        }

    identities = [[kind, scope, ref.to_dict()] for (kind, scope), ref in sorted(branches.items())]
    return pipeline._execute(
        "nemo_independent_decision_attributes",
        {"branches": identities, "comparison_pool": pool.to_dict(), "exact_protection": policy},
        unique,
        apply,
    )
