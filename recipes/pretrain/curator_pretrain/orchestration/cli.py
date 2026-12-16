# SPDX-License-Identifier: Apache-2.0
"""Project entry points keep pending evaluation work distinguishable from success."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.queries import compare_artifacts, trace_record
from curator_pretrain.core.validation import CHECKS, main_pipeline_plan, validation_plan
from curator_pretrain.infra.execution_journal import ExecutionBlockedError, ExecutionJournal
from curator_pretrain.orchestration.config import load_config
from curator_pretrain.orchestration.incremental import build_update_plan
from curator_pretrain.orchestration.pipeline import MainPipeline
from curator_pretrain.registry.eval_catalog import (
    DEFAULT_CATALOG,
    catalog_status,
    check_eval_manifest,
    manifest_template,
)
from curator_pretrain.registry.extensions import component_catalog
from curator_pretrain.shared.paths import RECIPE_DIR


def _handoff_parsers(commands: argparse._SubParsersAction) -> None:
    raw_import = commands.add_parser(
        "import-l0", help="Seal verified download receipts as referenced original L0 bytes"
    )
    raw_import.add_argument("--config", type=Path, required=True)
    raw_import.add_argument("--source-id", required=True)
    raw_import.add_argument("--download-plan", type=Path, required=True)
    raw_import.add_argument("--object-root", type=Path, required=True)
    raw_import.add_argument("--scope", choices=["complete", "frozen_subset"], default="complete")
    raw_import.add_argument("--resume-run-id")
    status = commands.add_parser("status", help="Read persisted node states without starting or repairing work")
    status.add_argument("--root", type=Path, required=True)
    status.add_argument("--run-id", required=True)
    cache = commands.add_parser("cache-explain", help="Revalidate a recorded node's cache without modifying it")
    cache.add_argument("--root", type=Path, required=True)
    cache.add_argument("--run-id", required=True)
    cache.add_argument("--node-id", required=True)
    pool_import = commands.add_parser(
        "import-pool", help="Check external handoff evidence without bypassing layer gates"
    )
    pool_import.add_argument("--root", type=Path, required=True)
    pool_import.add_argument("--manifest", type=Path, required=True)
    pool_import.add_argument("--resume-run-id")
    update = commands.add_parser(
        "plan-update", help="Compare source files with a previous plan; do not execute or reuse stage outputs"
    )
    update.add_argument("--config", type=Path, required=True)
    update.add_argument("--previous-plan", type=Path, help="JSON output saved from an earlier plan-update")
    execute = commands.add_parser("run-update", help="Execute the frozen current source set using verified step reuse")
    execute.add_argument("--config", type=Path, required=True)
    execute.add_argument("--previous-plan", type=Path)
    execute.add_argument("--until", choices=["ingest", "normalize", "clean", "dedup", "decontam"], default="normalize")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="curator-pretrain")
    commands = parser.add_subparsers(dest="command", required=True)
    _handoff_parsers(commands)
    domain = commands.add_parser(
        "domain-plan", help="Show resolved Domain steps, policies, parameter origins and environment identities"
    )
    domain.add_argument("--config", type=Path, required=True)
    scale = commands.add_parser(
        "scale-plan", help="Inspect Parquet layout and current scale blockers without running jobs"
    )
    scale.add_argument("--config", type=Path, required=True)
    scale.add_argument(
        "--profile-rows-per-file",
        type=int,
        default=0,
        help="0 for footers, -1 for a census, N for the first N records/file",
    )
    scale.add_argument("--corpus-bytes", type=int, default=40_000_000_000_000)
    scale.add_argument("--host-bytes", type=int, default=0)
    scale.add_argument("--workers", type=int, default=1)
    scale.add_argument("--host-peak-factor", type=float, default=0)
    scale.add_argument("--device-free-bytes", type=int, default=0)
    scale.add_argument("--device-peak-factor", type=float, default=0)
    scale.add_argument(
        "--footer-workers", type=int, default=4, help="Concurrent footer reads, from 1 to 32; default 4"
    )
    scale.add_argument(
        "--file-details", type=int, default=32, help="Per-source file details, from 0 to 1000; default 32"
    )
    precheck = commands.add_parser(
        "preflight",
        help="Check actual input files, schema, limits, policies and runtime requirements without launching jobs",
    )
    precheck.add_argument("--config", type=Path, required=True)
    precheck.add_argument(
        "--until", choices=["ingest", "normalize", "clean", "dedup", "decontam"], default=None, help="Defaults to dedup for Domain Test, decontam for Product, normalize for legacy"
    )
    precheck.add_argument("--from-l0", action="append", default=[])
    precheck.add_argument("--from-l1", action="append", default=[])
    precheck.add_argument(
        "--static-only",
        action="store_true",
        help="Inspect files and config without requiring a Linux/CUDA runtime; does not grant run readiness",
    )
    plan = commands.add_parser("plan", help="Describe implementation and evaluation gates without running models")
    plan.add_argument("--config", type=Path, required=True)
    plan.add_argument(
        "--from-l0",
        action="append",
        default=[],
        help="Reuse a sealed raw L0 with matching source field/profile configuration",
    )
    plan.add_argument(
        "--from-l1",
        action="append",
        default=[],
        help="Plan from a sealed normalized L1 artifact ID; repeat for multiple inputs",
    )
    run = commands.add_parser("run", help="Execute the NeMo-native L0/L1/dedup/decontam composition on Linux")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--until", choices=["ingest", "normalize", "clean", "dedup", "decontam"], default=None, help="Defaults to dedup for Domain Test, decontam for Product, normalize for legacy")
    run.add_argument("--from-l0", action="append", default=[], help="Normalize an existing raw L0 in a new run")
    run.add_argument("--resume-run-id")
    run.add_argument("--cache-mode", choices=["verified", "refresh", "off"])
    run.add_argument(
        "--from-l1",
        action="append",
        default=[],
        help="Start deduplication and decontamination from a sealed domain-cleaned L1 artifact ID",
    )
    reference = commands.add_parser(
        "run-reference", help="Run the bounded CPU golden reference, not the main pipeline"
    )
    reference.add_argument("--config", type=Path, required=True)
    reference.add_argument("--until", choices=["ingest", "normalize", "exact", "verify"], default="exact")
    reference.add_argument("--resume-run-id")
    reference.add_argument("--cache-mode", choices=["verified", "refresh", "off"])
    components = commands.add_parser(
        "components", help="Inspect registered contributor interfaces and effective parameters"
    )
    components.add_argument("--config", type=Path, required=True)
    models = commands.add_parser(
        "model-defaults", help="Inspect effective model references without downloads or execution"
    )
    models.add_argument("--config", type=Path, required=True)
    environment = commands.add_parser(
        "environment-report", help="Show runtime/lock/image evidence and optional dependency checks"
    )
    environment.add_argument("--check-dependencies", action="store_true")
    inspect = commands.add_parser("inspect", help="Verify a committed artifact and show its manifest")
    inspect.add_argument("--root", type=Path, required=True)
    inspect.add_argument("--artifact-id", required=True)
    trace = commands.add_parser("trace", help="Trace a kept, rejected or malformed record back to its raw input")
    trace.add_argument("--root", type=Path, required=True)
    trace.add_argument("--artifact-id", required=True)
    trace.add_argument("--record-id", required=True)
    compare = commands.add_parser("compare", help="Compare saved record versions without running model evaluation")
    compare.add_argument("--root", type=Path, required=True)
    compare.add_argument("--left", required=True)
    compare.add_argument("--right", required=True)
    validation = commands.add_parser("validation-plan", help="Print the required checks; never marks them passed")
    validation.add_argument("--kind", choices=sorted(CHECKS), required=True)
    validation.add_argument("--eval-manifest")
    _eval_parsers(commands)
    return parser


def _eval_parsers(commands: argparse._SubParsersAction) -> None:
    catalog = commands.add_parser(
        "eval-catalog", help="Show the required union inventory without loading evaluation samples"
    )
    catalog.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    template = commands.add_parser(
        "eval-template", help="Write an unsealed manifest template; does not fetch or seal data"
    )
    template.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    template.add_argument("--output", type=Path, required=True)
    check = commands.add_parser("eval-check", help="Check full union scope, actual Parquet bytes and counts")
    check.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    check.add_argument("--manifest")
    from curator_pretrain.registry.domain_catalog import DOMAIN_KEYS

    for command in (check, template):
        command.add_argument("--config", type=Path, help="Resolved project config for domain Eval")
        command.add_argument("--domain", choices=sorted(DOMAIN_KEYS))


def _write_eval_template(args: argparse.Namespace) -> dict:
    from curator_pretrain.shared.paths import REPOSITORY

    output = args.output.resolve()
    if output.is_relative_to(REPOSITORY):
        msg = "Evaluation manifests and actual data belong outside the source repository"
        raise ValueError(msg)
    from curator_pretrain.registry.domain_eval import preview

    if args.domain and not args.config:
        msg = "--domain needs --config with frozen evaluation policies"
        raise ValueError(msg)
    value = (
        preview(load_config(args.config, check_files=False), args.domain)
        if args.domain
        else manifest_template(args.catalog)
    )
    with output.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return {"path": str(output), "status": "draft_unmaterialized", "promotion_allowed": False}


def _eval_check(args: argparse.Namespace) -> dict:
    if args.domain:
        from curator_pretrain.registry.domain_eval import resolve

        if not args.config or args.manifest:
            msg = "--domain needs --config with domain_manifests under asset_root"
            raise ValueError(msg)
        config = load_config(args.config, check_files=False)
        checked = resolve(config, (args.domain,))
        return {
            "status": checked["status"],
            "domain": args.domain,
            "manifest_sha256": checked["manifest_sha256"],
            "expected_targets": sorted(checked["origins"][args.domain]),
            "loaded_targets": sorted({f["target_id"] for f in checked["files"]}),
            "missing_targets": checked["missing_targets"],
            "eligible_for_training": False,
        }
    checked = check_eval_manifest(args.manifest, args.catalog)
    return {
        "status": "sealed_materials_checked",
        "catalog_target_count": checked["catalog_target_count"],
        "manifest_sha256": checked["manifest_sha256"],
        "promotion_allowed": False,
    }


def _pipeline_command(args: argparse.Namespace) -> dict:
    fixed_l1 = args.from_l1 if args.command in {"plan", "run"} else []
    fixed_l0 = args.from_l0 if args.command in {"plan", "run"} else []
    if fixed_l0 and fixed_l1:
        msg = "Select --from-l0 or --from-l1, not both"
        raise ValueError(msg)
    config = load_config(
        args.config, check_files=args.command != "plan" and not (fixed_l1 or fixed_l0), require_sources=not fixed_l1
    )
    if config.get("pipeline_mode"):
        from .plans import describe, target
        if fixed_l1 or args.command=="run-reference":
            raise ValueError("New plans accept certified L0 through plan, preflight and run")
        if args.command=="plan":
            return describe(config)
        args.until=target(config,args.until)
    if args.command == "plan":
        return main_pipeline_plan(config, input_artifacts=fixed_l1, raw_artifacts=fixed_l0)
    if args.cache_mode is not None:
        config["automation"] = {**config["automation"], "cache_mode": args.cache_mode}
    if args.command == "run-reference":
        from curator_pretrain.orchestration.reference_pipeline import ReferencePipeline

        return ReferencePipeline(config, resume_run_id=args.resume_run_id).run(args.until)
    return MainPipeline(
        config, resume_run_id=args.resume_run_id, input_artifacts=fixed_l1, raw_artifacts=fixed_l0
    ).run(args.until)


def _preflight_command(args: argparse.Namespace) -> dict:
    from curator_pretrain.orchestration.preflight import preflight

    config = load_config(args.config, check_files=not (args.from_l0 or args.from_l1), require_sources=not args.from_l1)
    from .plans import target
    return preflight(
        config,
        until=target(config,args.until),
        raw_artifacts=args.from_l0,
        input_artifacts=args.from_l1,
        static_only=args.static_only,
    )


def _command(args: argparse.Namespace) -> dict:
    if args.command == "run-update":
        from curator_pretrain.orchestration.incremental import execute_update

        return execute_update(
            load_config(args.config),
            json.loads(args.previous_plan.read_text()) if args.previous_plan else None,
            until=args.until,
        )
    from curator_pretrain.core.reuse import explain_node
    from curator_pretrain.infra.scaling import scale_plan
    from curator_pretrain.stages.s03_quality_domains.model_configuration import model_choices

    if args.command == "import-pool":
        from curator_pretrain.stages.s02_curation.pool_import import import_pool

        return import_pool(args.root, args.manifest, args.resume_run_id)
    if args.command == "import-l0":
        from curator_pretrain.stages.s01_normalize.l0_import import L0ImportRun

        return L0ImportRun(
            load_config(args.config, check_files=False),
            args.source_id,
            args.download_plan,
            args.object_root,
            args.scope,
            args.resume_run_id,
        ).run("ingest")
    from curator_pretrain.registry.domain_eval import scope_report

    readers = {
        "domain-plan": lambda: scope_report(load_config(args.config, check_files=False, require_sources=False)),
        "environment-report": lambda: _environment_report(args),
        "model-defaults": lambda: model_choices(load_config(args.config, check_files=False, require_sources=False)),
        "status": lambda: ExecutionJournal.status(args.root, args.run_id),
        "cache-explain": lambda: explain_node(args.root, args.run_id, args.node_id),
        "scale-plan": lambda: scale_plan(
            load_config(args.config),
            footer_workers=args.footer_workers,
            file_details=args.file_details,
            rows_per_file=args.profile_rows_per_file,
            corpus_bytes=args.corpus_bytes,
            host_bytes=args.host_bytes,
            workers=args.workers,
            peak_factor=args.host_peak_factor,
            device_bytes=args.device_free_bytes,
            device_factor=args.device_peak_factor,
        ),
        "preflight": lambda: _preflight_command(args),
        "eval-catalog": lambda: catalog_status(args.catalog),
        "eval-template": lambda: _write_eval_template(args),
        "eval-check": lambda: _eval_check(args),
        "trace": lambda: trace_record(ArtifactStore(args.root, create=False), args.artifact_id, args.record_id),
        "compare": lambda: compare_artifacts(ArtifactStore(args.root, create=False), args.left, args.right),
        "inspect": lambda: ArtifactStore(args.root, create=False).verify(
            ArtifactStore(args.root, create=False).resolve(args.artifact_id)
        ),
        "validation-plan": lambda: validation_plan(args.kind, args.eval_manifest),
        "components": lambda: component_catalog(
            load_config(args.config, check_files=False, require_sources=False), RECIPE_DIR
        ),
        "plan-update": lambda: build_update_plan(
            load_config(args.config, require_sources=False),
            json.loads(args.previous_plan.read_text(encoding="utf-8")) if args.previous_plan else None,
        ),
    }
    return readers[args.command]() if args.command in readers else _pipeline_command(args)


def _environment_report(args: argparse.Namespace) -> dict:
    from curator_pretrain.infra.environment import environment_report

    return environment_report(RECIPE_DIR, check_dependencies=args.check_dependencies)


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        result = _command(args)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if result.get("target_satisfied") is False:
            return 2 if result["status"] == "failed_target_unmet" else 3
        if args.command == "preflight" and result["errors"]:
            return 2
        if args.command == "environment-report" and result["errors"]:
            return 2
    except ExecutionBlockedError as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 3
    except (ValueError, FileNotFoundError, KeyError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    return 0
