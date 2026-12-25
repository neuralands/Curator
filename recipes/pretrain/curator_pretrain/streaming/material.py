# SPDX-License-Identifier: Apache-2.0
"""Stream evidence participates in the existing artifact transaction and dependency graph."""
from __future__ import annotations

from curator_pretrain.core.contracts import ContractError, digest
from curator_pretrain.streaming.contract import VERSION, V2

KINDS = frozenset({"probes", "source_selection", "baseline_source", "index", "bloom", "source_df", "global_df", "logical_source", "global_exact",
                   "domain_fuzzy", "domain_exact", "fuzzy_candidates", "global_fuzzy", "domain_report", "mark", "decisions", "diagnostic", "ranges", "baseline_ranges", "probe_ranges", "mark_partition"})


def directory(run, ref):
    return run.store.root / ref.relative_path / "df-assets"


def require_material(snapshot, metadata):
    p = snapshot.application.parameters
    if (metadata.get("level") is not None or p.get("contract") not in {VERSION,V2}
            or p.get("inputs") != [ref.to_dict() for ref in snapshot.application.inputs]
            or p.get("material") not in KINDS or metadata.get("material") != p["material"]
            or snapshot.application.operation != "stream:" + p["material"] + ":" + digest(p)
            or metadata.get("processing_state") != "completed"
            or metadata.get("material_key") != digest(p)
            or not (snapshot.work / "reports").is_dir()):
        raise ContractError("Incomplete or incompatible logical processing evidence")
    root = snapshot.work / "df-assets"
    if not root.is_dir() or not any(root.rglob("*.parquet")):
        raise ContractError("A streaming receipt must bind actual Parquet evidence")
    if p["material"] in {"logical_source", "source_selection", "baseline_source", "ranges", "baseline_ranges", "probe_ranges"}:
        import pyarrow.parquet as pq

        for path in root.rglob("*.parquet"):
            with pq.ParquetFile(path) as parquet:
                fields = set(parquet.schema_arrow.names)
            if fields & {"text", "source_payload_json", "trace_l0_labels_json"}:
                raise ContractError("Full L1 rows are forbidden in logical manifests")
            if "payload" in fields and path.name != "rejected.parquet":
                raise ContractError("Only rejected records may carry original payloads")


def material(log, name, key, parents, produce):
    import os

    run = log.run
    if (os.environ.get("CURATOR_P0_MATERIAL_PARENT_LEASE") == "1"
            and run.config.get("pipeline_mode") == "product"
            and run.config["evaluation"]["mode"] == "diagnostic"
            and run.config["automation"]["cache_mode"] == "off"
            and run.automation.get("input_verification") in {"operation", "run"}
            and not run.resuming):
        parents = tuple(dict.fromkeys(parents))
        # Use the existing operation-local authenticated manifests for
        # dependency planning, request identity, application creation and
        # attempt setup. OperationRunner still enters its own independent
        # verified_inputs context before the callback and retains the fresh
        # publication guard. No proof survives this material invocation.
        with run.store.verified_inputs(parents):
            log.event("p0_material_parent_lease", material=name, parents=len(parents))
            return _material(log, name, key, parents, produce)
    return _material(log, name, key, parents, produce)


def _material(log, name, key, parents, produce):
    if name not in KINDS:
        raise ContractError(f"Unknown stream material {name}")
    run = log.run
    parents = tuple(dict.fromkeys(parents))
    parameters = {"contract": VERSION, "material": name, "key": key, "inputs": [p.to_dict() for p in parents]}

    if run.config.get("pipeline_mode"):
        parameters.update(contract=V2,pipeline_mode=run.config["pipeline_mode"],scope=run.config.get("test_domain","global"),
            backend=run.config["candidate_backend"])
    if run.config.get("pipeline_mode")=="test" and name not in {"ranges","probe_ranges","source_selection","logical_source","domain_exact","fuzzy_candidates","domain_fuzzy","domain_report"}:
        raise ContractError(f"Product stage forbidden in Domain Test: {name}")
    if parameters["contract"] == V2 and name in {"probe_ranges", "source_selection", "domain_report"}:
        parameters["coverage_schema"] = "occurrences-rejections-v2"
    identity = digest(parameters)
    log.dependencies.material(name, identity, key, parents)
    log.event("stream_material", material=name, key=identity, state="requested",
              parents=[p.manifest_sha256 for p in parents], attempt=log.temp.name)

    def emit(snapshot):
        log.event("stream_material", material=name, key=identity, state="building")
        folder = snapshot.work / "df-assets"
        folder.mkdir()
        info = produce(folder) or {}
        log.event("stream_material", material=name, key=identity, state="computed",
                  source=info.get("source"), domain=info.get("domain"), scope=info.get("scope"))
        if name in {"source_df", "global_df"}:
            log.event(name + "_computed", key=identity, source=info.get("source"), inputs=parameters["inputs"])
        snapshot.write_rows("reports", [{"material": name, "identity": digest(parameters), "proof": digest(info)}])
        return dict(level=None, artifact_kind="stream_evidence", processing_state="completed",
                    material=name, material_key=digest(parameters), proof=info, decontamination_backend="disabled" if run.config.get("pipeline_mode")=="test" else "cuda",
                    diagnostic_only=name=="diagnostic" or run.config.get("pipeline_mode")=="test")

    try:
        result = run._execute("stream:" + name + ":" + digest(parameters), parameters, parents, emit)
    except Exception as exc:
        log.event("stream_material", material=name, key=identity, state="failed", reason=str(exc))
        raise
    log.event("stream_material", material=name, key=identity, state="version_committed", ref=result.to_dict())
    manifest = run.store.verify(result)
    if manifest["metadata"]["material_key"] != digest(parameters):
        raise ContractError("Material compatibility key changed on resume")
    log.event("stream_material", material=name, key=identity, state="audit_passed", ref=result.to_dict())
    if name in {"index", "bloom", "source_df", "global_df"}:
        log.event(name + "_ready", key=identity, ref=result.to_dict())
    log.event("material_ready", material=name, key=identity, ref=result.to_dict(), inputs=[p.artifact_id for p in parents])
    if name in {"source_selection", "logical_source"}:
        data = manifest["metadata"]["proof"]
        log.event("source_survivors_ready" if name == "source_selection" else "logical_manifest_sealed",
                  source=data["source"], survivors=data["effective"], empty=not data["effective"],
                  ref=result.to_dict(), parent=parents[0].to_dict())
    if name in {"source_selection", "domain_exact", "global_exact", "domain_fuzzy", "global_fuzzy"}:
        log.event("mapping_sealed", scope=name, ref=result.to_dict(), mode=log.settings["dedup_id_mode"])
    if name in {"source_selection", "global_exact", "domain_fuzzy", "mark"}:
        log.event("attr_ready", scope=name, ref=result.to_dict())
    return result


def view(db, name, paths):
    if not paths:
        raise ContractError(f"No physical evidence for {name}")
    db.read_parquet([str(p) for p in paths], union_by_name=True, hive_partitioning=False).create_view(name, replace=True)


def output(db, path, query):
    db.sql(query).write_parquet(str(path), compression="zstd")


def reject(db, query, reason):
    problem = db.execute(query + " LIMIT 1").fetchone()
    if problem is not None:
        raise ContractError(f"{reason}: {problem!r}")


def same(db, left, right, fields="rid,version"):
    a, b = f"SELECT {fields} FROM {left}", f"SELECT {fields} FROM {right}"
    reject(db, f"({a} EXCEPT ALL {b}) UNION ALL ({b} EXCEPT ALL {a})", f"Different coverage {left}/{right}")


def groups(db, query, limit):
    """Bounded occurrence groups for retrieval in original block order."""
    from itertools import groupby

    reader = db.sql(query).fetch_record_batch(limit)
    rows = (row for batch in reader for row in batch.to_pylist())
    for block, group in groupby(rows, key=lambda row: row["block"]):
        yield block, list(group)


def route_proof(db, name, folder, filename, fields):
    """One pass over mixed source keys. Single-domain readers borrow the original narrow file."""
    counts = dict(db.execute(f"SELECT domain,count(*) FROM {name} GROUP BY domain").fetchall())
    if any(not isinstance(d, str) or not d.replace("_", "").isalnum() for d in counts):
        raise ContractError("Unknown or missing domain in a narrow view")
    if len(counts) <= 1:
        return {d: {"file": filename, "rows": n} for d, n in counts.items()}
    # Write only consumer fields. Domain routing never copies bodies, label tables or exclusion records.
    partitioned = folder / "by-domain"
    db.sql(f"SELECT {fields},domain AS route FROM {name}").write_parquet(
        str(partitioned), compression="zstd", partition_by=["route"])
    result = {}
    for d, n in counts.items():
        files = sorted((partitioned / ("route=" + d)).glob("*.parquet"))
        view(db, "routed_part", files)
        reject(db, "SELECT rid FROM routed_part WHERE domain IS DISTINCT FROM '" + d + "'",
               "Mixed source produced a wrong route")
        if db.execute("SELECT count(*) FROM routed_part").fetchone()[0] != n:
            raise ContractError("Incomplete domain partition")
        result[d] = {"files": [str(p.relative_to(folder)) for p in files], "rows": n}
    return result


def routed_view(log, db, name, refs, domain, fallback, columns):
    if not isinstance(domain, str) or not domain.replace("_", "").isalnum():
        raise ContractError("Invalid domain")
    files, expected = [], 0
    for ref in refs:
        routes = log.run.store.verify(ref)["metadata"]["proof"]["routes"]
        if domain not in routes:
            continue
        part = routes[domain]
        names = [part["file"]] if "file" in part else part["files"]
        root = directory(log.run, ref)
        for rel in names:
            path = root / rel
            if path.resolve().is_relative_to(root.resolve()) and path.is_file():
                files.append(path)
            else:
                raise ContractError("Unsealed path in domain reference")
        expected += part["rows"]
    view(db, name + "_parts", files or [directory(log.run, refs[0]) / fallback])
    db.execute(f"CREATE VIEW {name} AS SELECT {columns} FROM {name}_parts" + ("" if files else " WHERE false"))
    if db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] != expected:
        raise ContractError(f"Domain {domain} has inconsistent counts for {name}")
    reject(db, f"SELECT rid FROM {name} WHERE domain IS DISTINCT FROM '" + domain + "'", "Route mismatch")
    log.event("domain_view", domain=domain, view=name, partitions=len(files), rows=expected)
