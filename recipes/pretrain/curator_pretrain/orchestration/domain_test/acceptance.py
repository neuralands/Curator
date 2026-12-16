# SPDX-License-Identifier: Apache-2.0
"""Read-only domain review. A preview is never a population or a training artifact."""

from curator_pretrain.streaming.material import directory, material, output, reject, same, view
from curator_pretrain.core.contracts import ContractError


def describe(config):
    return dict(
        pipeline_mode="test",
        test_domain=config["test_domain"],
        contract=config["streaming"]["contract"],
        candidate_backend=config["candidate_backend"],
        membership="all_cleaned_occurrences",
        branches=["domain_exact", "domain_fuzzy"],
        verification=config["domain_hooks"][config["test_domain"]],
        output="domain_report",
        formal_l2_satisfied=False,
        eligible_for_training=False,
    )


def report(log, readers, ranges, logical, parents, exact, fuzzy):
    run = log.run
    scope = run.config["test_domain"]

    def produce(folder):
        import pyarrow as pa

        with log.sql() as db:
            for name, refs, file in (
                ("raw_clean", ranges, "clean"),
                ("excluded", ranges, "rejected"),
                ("members", logical, "clean-survivors"),
                ("exact_votes", [exact], "exact"),
                ("fuzzy_votes", [fuzzy], "fuzzy"),
            ):
                view(db, name, [directory(run, r) / (file + ".parquet") for r in refs])
            for table in ("members", "exact_votes", "fuzzy_votes"):
                same(db, "raw_clean", table)
            if db.execute("SELECT count(*) FROM raw_clean WHERE domain IS DISTINCT FROM ?", [scope]).fetchone()[0]:
                raise ContractError("Test domain escaped selection")
            reject(
                db,
                "SELECT rid FROM (SELECT rid FROM raw_clean UNION ALL SELECT rid FROM excluded) GROUP BY rid HAVING count(*)<>1",
                "Ambiguous record occurrence",
            )
            reject(
                db,
                "SELECT e.rid FROM exact_votes e ANTI JOIN exact_votes k ON e.exact_rep=k.rid AND k.rid=k.exact_rep",
                "Missing exact representative",
            )
            reject(
                db,
                "SELECT f.rid FROM fuzzy_votes f ANTI JOIN fuzzy_votes k ON f.fuzzy_rep=k.rid",
                "Missing Fuzzy representative",
            )
            # Never authorize a transitive drop through a representative that would itself be removed.
            db.execute("""CREATE VIEW review_rows AS SELECT c.*, e.exact_rep, f.fuzzy_rep, f.cluster,
                f.verification_reason, f.policy, f.retained, f.review, f.removed AS substring_removed, CASE
                WHEN f.removed THEN 'substring_exclusion'
                WHEN c.rid<>e.exact_rep THEN 'exact_duplicate'
                WHEN f.review THEN 'pending'
                WHEN c.rid=f.fuzzy_rep THEN 'keep'
                WHEN k.exact_rep<>k.rid OR fk.review OR fk.removed OR fk.fuzzy_rep<>k.rid
                  OR EXISTS (SELECT 1 FROM exact_votes a WHERE a.exact_rep=c.rid AND a.rid<>c.rid)
                    THEN 'pending'
                ELSE 'propose_drop' END AS proposal
                FROM raw_clean c JOIN exact_votes e USING(rid,version)
                JOIN fuzzy_votes f USING(rid,version) JOIN exact_votes k ON f.fuzzy_rep=k.rid
                JOIN fuzzy_votes fk ON fk.rid=k.rid""")
            same(db, "raw_clean", "review_rows")
            output(db, folder / "preview.parquet", "SELECT * FROM review_rows")
            output(db, folder / "out_of_scope.parquet", "SELECT rid,reason FROM excluded WHERE reason='out_of_scope'")
            output(
                db, folder / "excluded.parquet", "SELECT * FROM excluded WHERE reason IS DISTINCT FROM 'out_of_scope'"
            )
            counts = dict(db.execute("SELECT proposal,count(*) FROM review_rows GROUP BY proposal").fetchall())
            outside, excluded = db.execute(
                "SELECT count(*) FILTER(reason='out_of_scope'),count(*) FILTER(reason IS DISTINCT FROM 'out_of_scope') FROM excluded"
            ).fetchone()
            counts.update(out_of_scope=outside, excluded=excluded)
            output(
                db,
                folder / "summary.parquet",
                """SELECT proposal,count(*) AS n FROM
                (SELECT proposal FROM review_rows UNION ALL SELECT CASE WHEN reason='out_of_scope'
                  THEN 'out_of_scope' ELSE 'excluded' END FROM excluded) GROUP BY proposal""",
            )
            snippets = []
            for rid, version, source, block, pos in db.execute(
                "SELECT rid,version,source,block,pos FROM review_rows ORDER BY rid LIMIT 16"
            ).fetchall():
                row = readers[source].recover(block)[0][pos]
                if (rid, version) != (row["trace_record_id"], row["id"]):
                    raise ContractError("Preview repair changed occurrence or content")
                snippets.append({"rid": rid, "snippet": row["text"][:256]})
            log.table(
                folder,
                "samples",
                pa.Table.from_pylist(snippets, schema=pa.schema([("rid", pa.string()), ("snippet", pa.string())])),
            )
        return dict(
            scope=scope, counts={"candidate": counts}, eligible_for_training=False, physical_l1=log.trace.proof()
        )

    receipt = material(log, "domain_report", describe(run.config), [*ranges, *logical, *parents, exact, fuzzy], produce)
    proof = run.store.verify(receipt)["metadata"]["proof"]
    return dict(
        diagnostic_only=True,
        diagnostic=receipt.to_dict(),
        counts=proof["counts"],
        physical_l1=log.trace.proof(),
        eligible_for_training=False,
        metrics=dict(log.counters),
    )
