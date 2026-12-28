# SPDX-License-Identifier: Apache-2.0
"""Direct, directional Fuzzy evidence. A component is a comparison set, never a verdict."""

from __future__ import annotations

import json
from itertools import groupby
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.registry.domain_hooks import hooks
from .material import same, view

PAIR = pa.schema(
    [
        ("rid", pa.string()),
        ("version", pa.string()),
        ("domain", pa.string()),
        ("representative", pa.string()),
        ("representative_domain", pa.string()),
        ("representative_version", pa.string()),
        ("intersection", pa.int64()),
        ("denominator", pa.int64()),
        ("exempt", pa.bool_()),
        ("threshold", pa.float64()),
        ("policy", pa.string()),
        ("verdict", pa.string()),
        ("reason", pa.string()),
        ("evidence", pa.large_string()),
    ]
)
DECISION = pa.schema(
    [
        ("rid", pa.string()),
        ("version", pa.string()),
        ("verified_rep", pa.string()),
        ("protected", pa.bool_()),
        ("review", pa.bool_()),
        ("verification_reason", pa.string()),
        ("policy", pa.string()),
    ]
)


def compare(member, parent, policy):
    from curator_pretrain._vendor.marin_cluster import _overlap

    left, right = member["grams"], parent["grams"]
    n = len(left)
    hit = int(_overlap(left, right)) if n and len(right) else 0
    action, reason, extra = "decline", "below_threshold", {}
    if not n or not len(right):
        action, reason = "review", "empty_features"
    elif hit >= policy["minimum_containment"] * n:
        action, reason = "propose_drop", "direct_containment"
        for field in [*policy["protect_fields"], *policy.get("compare_if_present", [])]:
            if field not in policy["protect_fields"] and all(r["fields"].get(field) is None for r in (member, parent)):
                continue
            if any(r["fields"].get(field) is None for r in (member, parent)):
                action, reason, extra = "review", "missing_protection_field", {"field": field}
                break
            if member["fields"][field] != parent["fields"][field]:
                action, reason, extra = "decline", "distinct_field", {"field": field}
                break
        callback = getattr(hooks(member["domain"], policy["source_sha256"]), "verify", None)
        if callback and action == "propose_drop":
            keys = {"text", "domain", *policy["protect_fields"], *policy.get("compare_if_present", [])}
            action, reason, extra = callback(
                *({k: r["fields"].get(k) for k in keys} for r in (member, parent)), hit / n
            )
            if (
                action not in {"propose_drop", "decline", "protect", "review"}
                or not isinstance(reason, str)
                or not reason
            ):
                raise ContractError("Invalid directional verifier response")
    if member.get("exempt"):
        action, reason = "protect", "profile_retention"
    return dict(
        exempt=bool(member.get("exempt")),
        rid=member["rid"],
        version=member["version"],
        domain=member["domain"],
        representative=parent["rid"],
        representative_domain=parent["domain"],
        representative_version=parent["version"],
        threshold=policy["minimum_containment"],
        intersection=hit,
        denominator=n,
        policy=policy["digest"],
        verdict=action,
        reason=reason,
        evidence=json.dumps(extra, ensure_ascii=False, allow_nan=False),
    )


def verify(log, db, readers, folder, *, final=False):
    from curator_pretrain._vendor.marin_cluster import ngram_hashes

    config = log.run.config
    policies = config["domain_hooks"]
    limits = config["verification_limits"]
    max_rows = limits["component_rows"]
    batch = min(4096, log.settings["max_rows"])
    metrics = Counter()
    pairs, decisions = [], []
    prefix = "final-" if final else ""

    def flush(writer, records, schema):
        if records:
            writer.write_table(pa.Table.from_pylist(records, schema=schema))
            records.clear()

    def decide(row, reason, rep=None, protected=False, review=False):
        metrics[reason] += 1
        decisions.append(
            dict(
                rid=row["rid"],
                version=row["version"],
                verified_rep=rep or row["rid"],
                protected=protected,
                review=review,
                verification_reason=reason,
                policy=policies[row["domain"]]["digest"],
            )
        )
        if len(decisions) >= batch:
            flush(dw, decisions, DECISION)

    last_key, decoded = None, None

    def group_members(rows):
        nonlocal last_key, decoded
        champions = []
        used = attempts = 0
        over = False
        for x in rows:
            if x["blocked"]:
                decide(x, "ineligible_after_join")
                continue
            if x["cluster"] is None:
                decide(x, "singleton")
                continue
            if x["n"] > max_rows or over:
                decide(x, "component_budget", review=True)
                continue
            # Payloads are fetched by immutable source location, never by a numeric ID from another scope.
            key=x["source"],x["block"]
            if key!=last_key:
                decoded=None
                decoded=readers[key[0]].recover(key[1])[0]
                last_key=key
                metrics["decoded_blocks"]+=1
            record=decoded[x["pos"]]
            if (record["trace_record_id"], record["id"]) != (x["rid"], x["version"]):
                raise ContractError("Stale verification payload")
            text = record["text"]
            used += len(text.encode("utf-8"))
            if used > limits["component_bytes"]:
                over = True
                decide(x, "component_budget", review=True)
                continue
            payload = record.get("source_payload_json") or "{}"
            fields = json.loads(payload) if isinstance(payload, str) else payload
            x["fields"] = {k: fields.get(k) if isinstance(fields, dict) else None for k in allowed}
            x["fields"].update(text=text, domain=x["domain"])
            x["grams"] = ngram_hashes(text, 3)
            metrics["cpu_members"] += 1
            spec = policies[x["domain"]]
            if not len(x["grams"]):
                decide(x, "empty_features", review=True)
                continue
            if x["exempt"] or x["guard"]:
                if champions and attempts < limits["pairs"]:
                    attempts += 1
                    item = compare(x, champions[0], spec)
                    if x["guard"] and not x["exempt"]:
                        item.update(verdict="protect", reason="exact_group_retention")
                    pairs.append(item)
                    if len(pairs) >= batch:
                        flush(pw, pairs, PAIR)
                decide(x, "profile_retention" if x["exempt"] else "exact_group_retention", protected=True)
                champions.append(x)
                continue
            for r in champions:
                if attempts >= limits["pairs"]:
                    over = True
                    decide(x, "pair_budget", review=True)
                    break
                attempts += 1
                item = compare(x, r, spec)
                metrics["cpu_pairs"] += 1
                pairs.append(item)
                if len(pairs) >= batch:
                    flush(pw, pairs, PAIR)
                action = item["verdict"]
                if action == "decline":
                    continue
                if action == "protect":
                    champions.append(x)
                decide(
                    x,
                    item["reason"],
                    r["rid"] if action == "propose_drop" else None,
                    protected=action == "protect",
                    review=action == "review",
                )
                break
            else:
                champions.append(x)
                decide(x, "direct_representative")

    allowed = {
        k for policy in policies.values() for k in [*policy["protect_fields"], *policy.get("compare_if_present", [])]
    }
    # SQL streams one component in frozen order, including isolated vertices.
    sql = """SELECT *,count(*) OVER (PARTITION BY cluster) AS n
        FROM verification_input ORDER BY cluster NULLS LAST,numeric_id"""
    with (
        pq.ParquetWriter(folder / (prefix + "pair-evidence.parquet"), PAIR, compression="zstd") as pw,
        pq.ParquetWriter(folder / (prefix + "verification.parquet"), DECISION, compression="zstd") as dw,
    ):
        batches = db.sql(sql).fetch_record_batch(batch)
        for _, rows in groupby((r for b in batches for r in b.to_pylist()), key=lambda r: r["cluster"]):
            group_members(rows)
        flush(pw, pairs, PAIR)
        flush(dw, decisions, DECISION)
    view(db, "verified", [folder / (prefix + "verification.parquet")])
    same(db, "verification_input", "verified")
    log.event("direct_fuzzy_verification", final=final, stats=dict(metrics), policy=digest(policies))
    return dict(metrics)


def recheck(log, db, readers, folder):
    """Re-elect directly among eligible survivors, with no transitive Fuzzy authorization."""
    from .material import output, reject

    # An exact group's last copy carries every member's protection. Keep that copy
    # against Fuzzy unless a separate policy authorizes deleting the entire group.
    same(db, "votes", "selected", "rid")
    output(db, folder / "preliminary.parquet", "SELECT * FROM votes")
    view(db, "preliminary", [folder / "preliminary.parquet"])
    db.execute("""CREATE TEMP VIEW eligible_inputs AS
        SELECT s.*,f.cluster,f.numeric_id,f.review AS prior_review,e.exact_rep,v.state AS provisional,
          e.exact_rep<>s.rid OR v.state IN ('pending','exclude') AS blocked,
          count(*) OVER(PARTITION BY e.exact_rep)>1 AS guard
        FROM selected s JOIN exacts e USING(rid,version)
        JOIN fuzzy f USING(rid,version,domain) JOIN preliminary v USING(rid)""")
    db.execute("CREATE TEMP VIEW verification_input AS SELECT * FROM eligible_inputs")
    import os

    schedule = getattr(log, "schedule_plan", None)
    if os.environ.get("CURATOR_P0_FUZZY_FINAL_POOL") == "1" or (schedule and schedule.request.fuzzy_pool):
        from curator_pretrain.infra.fuzzy_pool import verify_final

        verify_final(log, db, readers, folder)
    else:
        verify(log, db, readers, folder, final=True)
    # Every regenerated proposal was checked against an earlier, retained champion.
    output(
        db,
        folder / "final-votes.parquet",
        """WITH joined AS (
        SELECT p.*,s.exact_rep,s.prior_review,v.review,v.verification_reason,v.policy,
               CASE WHEN s.blocked THEN p.next_id WHEN v.verified_rep<>p.rid THEN v.verified_rep END AS direct_id,
               CASE WHEN p.state IN ('pending','exclude') THEN p.state
                    WHEN s.exact_rep<>p.rid THEN 'duplicate'
                    WHEN v.review THEN 'pending'
                    WHEN v.verified_rep<>p.rid THEN 'duplicate' ELSE 'keep' END AS verdict
        FROM preliminary p JOIN eligible_inputs s USING(rid) JOIN verified v USING(rid))
        SELECT rid,verdict AS state,direct_id AS next_id,false AS safe,priority,role,
          CAST(json_object('trace_record_id',rid,'trace_exact_representative',exact_rep,
                'trace_fuzzy_representatives',CASE WHEN rid=exact_rep AND verdict='duplicate' THEN [direct_id] ELSE [] END,
                'trace_exact_protection_domains',json_extract(attrs,'$.trace_exact_protection_domains'),
                'trace_representative_next',direct_id,'trace_decon_result',json_extract(attrs,'$.trace_decon_result'),
                'trace_verification_policy',policy,'trace_verification_reason',verification_reason,
                'trace_decision_reasons',list_concat(list_filter(
                    CAST(json_extract(attrs,'$.trace_decision_reasons') AS VARCHAR[]),
                    x -> x NOT IN ('fuzzy_duplicate','fuzzy_retained_by_profile')),
                    CASE WHEN rid=exact_rep AND verdict='duplicate' THEN ['fuzzy_duplicate']
                         WHEN rid=exact_rep AND verification_reason='profile_retention' THEN ['fuzzy_retained_by_profile']
                         WHEN review THEN ['fuzzy_review'] ELSE [] END)) AS VARCHAR) AS attrs
        FROM joined""",
    )
    view(db, "votes", [folder / "final-votes.parquet"])
    reject(
        db,
        """SELECT v.rid FROM votes v JOIN exacts e USING(rid) LEFT JOIN votes r ON v.next_id=r.rid
                 WHERE v.state='duplicate' AND v.rid=e.exact_rep AND r.state IS DISTINCT FROM 'keep'""",
        "Fuzzy proposed a nonterminal representative",
    )
