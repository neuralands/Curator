# SPDX-License-Identifier: Apache-2.0
"""Time the existing NeMo route and compare retained document multisets on disk."""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.marin_baseline.tracking import Journal, save_json
from curator_pretrain.orchestration.config import load_config
from curator_pretrain.registry.profiles import common_policy, source_profile
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

if TYPE_CHECKING:
    from collections.abc import Iterator

    from curator_pretrain.core.contracts import ArtifactRef

BATCH_ROWS = 1024


def df_source_layouts(store, refs: tuple[ArtifactRef, ...]) -> dict:  # noqa: ANN001
    """DF sampling depends on physical normalized partitions, not only policies."""
    from curator_pretrain.stages.s02_curation.decontamination import normalized_df_inputs

    layouts = {}
    for parent in refs:
        for ref in normalized_df_inputs(store, parent):
            manifest = store.verify(ref)
            name = manifest["metadata"]["source_id"]
            value = {
                "partitions": len(list((store.root / ref.relative_path / "data").glob("*.parquet"))),
                "records": manifest["counts"]["data"],
            }
            if name in layouts and layouts[name] != value:
                msg = "A speed comparison cannot mix normalized layouts for one source"
                raise ContractError(msg)
            layouts[name] = value
    return layouts


def run_nemo(config_path: Path, output: Path, until: str) -> dict:
    """Keep NeMo's executor, artifact validation and fixed reference-Pool gate."""
    config = load_config(config_path)
    started = time.perf_counter()
    from curator_pretrain.orchestration.pipeline import MainPipeline

    output = output.expanduser().resolve()
    if output.exists():
        msg = "A benchmark report directory must be fresh"
        raise ContractError(msg)
    output.mkdir(parents=True)
    config["automation"]["cache_mode"] = "off"
    journal = Journal(
        output,
        {
            "backend": "nemo",
            "config": config,
            "policy": common_policy(config),
            "sources": config["sources"],
            "source_policies": {s["source_id"]: source_profile(config, s["source_id"]) for s in config["sources"]},
            "source_files": {s["source_id"]: source_inventory(s) for s in config["sources"]},
            "eval_manifest_sha256": config.get("eval_manifest_sha256"),
            "reference_pool_artifact_id": config["dedup"].get("reference_pool_artifact_id"),
        },
        started=started,
    )
    try:
        pipeline = MainPipeline(config)
        pool_id = config["dedup"].get("reference_pool_artifact_id")
        if pool_id and until in {"dedup", "decontam"}:
            pool = pipeline.store.resolve(pool_id)
            pipeline.store.verify(pool)
            journal.report["identity"]["reference_pool"] = pool.to_dict()
        original = pipeline._execute

        def timed(operation: str, *args, **kwargs) -> ArtifactRef:
            with journal.stage(operation, "nemo_operation_including_tracking"):
                return original(operation, *args, **kwargs)

        pipeline._execute = timed
        with journal.stage("nemo_pipeline", "end_to_end"):
            result = pipeline.run(until)
        if result.get("target_satisfied") is False:
            msg = f"NeMo did not reach {until}: {result.get('status')}"
            raise ContractError(msg)  # noqa: TRY301
        journal.report.update(
            status="completed_L2"
            if until == "decontam"
            else "completed_L1"
            if until == "normalize"
            else "completed_dedup_only_L1",
            result=result,
            outputs=[],
        )
        if not result["artifacts"]:
            msg = "NeMo completed without a verified output artifact"
            raise ContractError(msg)  # noqa: TRY301
        for ref in result["artifacts"]:
            folder = pipeline.store.root / ref["relative_path"]
            metadata = pipeline.store.verify(pipeline.store.resolve(ref["artifact_id"]))["metadata"]
            if (
                metadata.get("level") != ("L2" if until == "decontam" else "L1")
                or (until == "normalize" and metadata.get("normalization_order_status") != "completed")
                or (until in {"dedup", "decontam"} and metadata.get("deduplication_status") != "completed")
            ):
                msg = f"Verified NeMo output did not reach the requested {until} boundary"
                raise ContractError(msg)  # noqa: TRY301
            journal.report["outputs"].append(str(folder / "data"))
        if until == "decontam":
            journal.report["identity"]["df_source_layouts"] = df_source_layouts(
                pipeline.store, tuple(pipeline.store.resolve(ref["artifact_id"]) for ref in result["artifacts"])
            )
    except BaseException as exc:
        journal.report.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        raise
    finally:
        journal.flush()
    return {"report": str(output / "run.json"), "status": journal.report["status"]}


def _output_rows(report: dict) -> Iterator[dict]:
    outputs = report.get("outputs", {})
    if isinstance(outputs, dict):
        locations = [(source, Path(value["path"]) / "data") for source, value in outputs.items()]
        if report["status"] == "completed_L1":
            locations = [(source, Path(value["path"])) for source, value in outputs.items()]
    else:
        locations = [(None, Path(path)) for path in outputs]
    if not locations:
        msg = "A completed benchmark needs output paths"
        raise ContractError(msg)
    for source, directory in locations:
        paths = sorted(directory.glob("*.parquet"))
        if not directory.is_dir() or not paths:
            msg = f"Benchmark outputs are missing; zero existing files is not a verified empty corpus: {directory}"
            raise ContractError(msg)
        for path in paths:
            with pq.ParquetFile(path) as parquet:
                columns = ["id", "text"] + (["trace_source_id"] if source is None else [])
                for batch in parquet.iter_batches(columns=columns, batch_size=1024, use_threads=False):
                    for row in batch.to_pylist():
                        yield {"source": source or row["trace_source_id"], "id": row["id"], "text": row["text"]}


def compare(marin_path: Path, nemo_path: Path, output: Path) -> dict:
    left, right = json.loads(marin_path.read_text()), json.loads(nemo_path.read_text())
    if output.exists():
        msg = "Comparison output must be fresh"
        raise ContractError(msg)
    output.mkdir(parents=True)
    if any(not x.get("status", "").startswith("completed_") for x in (left, right)):
        msg = "Only successful runs can be compared"
        raise ContractError(msg)
    counts = []
    with sqlite3.connect(output / "comparison.sqlite") as db:
        db.execute("CREATE TABLE docs (signature TEXT PRIMARY KEY, n INTEGER NOT NULL)")
        for report, sign in ((left, 1), (right, -1)):
            count = 0
            pending = []
            for row in _output_rows(report):
                pending.append((digest(row), sign))
                count += 1
                if len(pending) >= BATCH_ROWS:
                    db.executemany(
                        "INSERT INTO docs VALUES (?,?) ON CONFLICT(signature) DO UPDATE SET n=n+excluded.n", pending
                    )
                    pending.clear()
            db.executemany(
                "INSERT INTO docs VALUES (?,?) ON CONFLICT(signature) DO UPDATE SET n=n+excluded.n", pending
            )
            db.commit()
            counts.append(count)
        differences = db.execute("SELECT COUNT(*), COALESCE(SUM(ABS(n)),0) FROM docs WHERE n != 0").fetchone()
    reasons = _comparison_reasons(left, right, differences[0])
    result = {
        "schema": "l012-speed-comparison-v1",
        "status": "comparable_outputs" if not reasons else "not_a_valid_speedup_claim",
        "reasons": reasons,
        "equality_scope": "retained source/content-id/text multiset, including multiplicity",
        "marin_rows": counts[0],
        "nemo_rows": counts[1],
        "differing_keys": differences[0],
        "differing_rows": differences[1],
        "marin_wall_seconds": left["wall_seconds"],
        "nemo_wall_seconds": right["wall_seconds"],
        "nemo_over_marin_wall_ratio": right["wall_seconds"] / left["wall_seconds"] if not reasons else None,
        "reports": [{"path": str(p.resolve()), "sha256": file_sha256(p)} for p in (marin_path, nemo_path)],
        "cache_condition": "uncontrolled_os_page_cache; alternate order and repeat before interpreting throughput",
    }
    save_json(output / "comparison.json", result)
    return result


def _df_layout_reason(left: dict, right: dict) -> str | None:
    if left["status"] != "completed_L2" or right["status"] != "completed_L2":
        return None
    if not left["identity"].get("df_source_layouts") or not right["identity"].get("df_source_layouts"):
        return "missing_normalized_df_layout_evidence"
    if left["identity"]["df_source_layouts"] != right["identity"]["df_source_layouts"]:
        return "different_normalized_df_layouts"
    return None


def _comparison_reasons(left: dict, right: dict, differing_keys: int) -> list[str]:
    reasons = []
    if left["identity"]["source_files"] != right["identity"]["source_files"]:
        reasons.append("raw_input_inventory_differs")
    for key in ("policy", "source_policies", "sources"):
        if left["identity"].get(key) != right["identity"].get(key):
            reasons.append("different_" + key)
    if left["status"] != right["status"]:
        reasons.append("different_layer_boundary")
    if left["identity"].get("eval_manifest_sha256") != right["identity"].get("eval_manifest_sha256"):
        reasons.append("different_eval_scope")
    if left["identity"].get("reference_pool") != right["identity"].get("reference_pool"):
        reasons.append("different_frozen_reference_pool")
    if reason := _df_layout_reason(left, right):
        reasons.append(reason)
    if differing_keys:
        reasons.append("retained_document_multisets_differ")
    if any(left["host"].get(key) != right["host"].get(key) for key in ("hostname", "cpu_affinity")):
        reasons.append("host_or_cpu_affinity_differs")
    return reasons


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run-nemo")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--until", choices=["normalize", "dedup", "decontam"], default="decontam")
    check = commands.add_parser("compare")
    check.add_argument("--marin-report", type=Path, required=True)
    check.add_argument("--nemo-report", type=Path, required=True)
    check.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    started = time.perf_counter()
    result = (
        run_nemo(args.config, args.output, args.until)
        if args.command == "run-nemo"
        else compare(args.marin_report, args.nemo_report, args.output)
    )
    print(json.dumps({**result, "command_seconds": time.perf_counter() - started}, indent=2))
    return 0 if result["status"] != "not_a_valid_speedup_claim" else 2


if __name__ == "__main__":
    raise SystemExit(main())
