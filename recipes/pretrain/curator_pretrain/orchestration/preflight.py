# SPDX-License-Identifier: Apache-2.0
"""Inspect real inputs and declared requirements without launching Ray or models."""

from __future__ import annotations

import importlib.metadata
import importlib.util
import os
import sys
import tomllib
from itertools import islice
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import ArtifactStore
from curator_pretrain.core.contracts import ContractError, require_eval
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.orchestration.config import _bounds
from curator_pretrain.orchestration.inputs import resolve_l0_inputs, resolve_l1_inputs
from curator_pretrain.registry.extensions import component_catalog
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.registry.source_recipes import needs_raw_text, validate_source_scope
from curator_pretrain.shared.paths import RECIPE_DIR, REPOSITORY
from curator_pretrain.stages.s01_normalize.raw_formats import raw_format, raw_layout, require_normalization_reader
from curator_pretrain.stages.s01_normalize.raw_objects import raw_file_path
from curator_pretrain.stages.s01_normalize.source_adapter import read_jsonl_records, require_normalization_partition
from curator_pretrain.stages.s01_normalize.source_readers import (
    check_parquet_budget,
    read_records,
    reader_policy,
    reject_eval_reference,
)

STOPS = ("ingest", "normalize", "clean", "exact", "dedup", "decontam")


def _versions(required_gpu: bool, fuzzy: bool) -> list[str]:
    from packaging.requirements import Requirement

    project = tomllib.loads((REPOSITORY / "pyproject.toml").read_text())["project"]
    recipe = tomllib.loads((RECIPE_DIR / "pyproject.toml").read_text())["project"]
    extras = project["optional-dependencies"]
    gpu_extras = [name for name in extras if name.startswith("deduplication_cuda")]
    if len(gpu_extras) != 1 or not gpu_extras[0].removeprefix("deduplication_cuda").isdigit():
        msg = "Preflight requires one unambiguous deduplication_cuda<major> extra in this checkout"
        raise ContractError(msg)
    gpu_extra = gpu_extras[0]
    cuda_major = gpu_extra.removeprefix("deduplication_cuda")
    names = {"ray", "cosmos-xenna", "pyarrow", "numpy", "pandas", "pydantic", "xxhash", "regex"}
    if required_gpu:
        names.update({f"cudf-cu{cuda_major}", f"rapidsmpf-cu{cuda_major}"})
    if fuzzy:
        names.add(f"pylibcugraph-cu{cuda_major}")
    requirements = [
        Requirement(text)
        for text in [
            *project["dependencies"],
            *recipe["dependencies"],
            *extras[gpu_extra],
        ]
    ]
    expected = {requirement.name: requirement.specifier for requirement in requirements if requirement.name in names}
    problems = []
    for name, requirement in expected.items():
        try:
            version = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            problems.append(f"Required distribution/version metadata missing: {name}{requirement}")
        else:
            if version not in requirement:
                problems.append(f"Incompatible {name}={version}; this fork requires {requirement}")
    return problems


def _runtime(required_gpu: bool, fuzzy: bool, selected_rules: list[dict[str, Any]], backend: str) -> list[str]:
    problems = []
    if sys.platform != "linux":
        problems.append(
            "Formal NeMo execution requires Linux; --static-only checks files/configuration on this platform"
        )
    packages = ["ray", "cosmos_xenna", "pandas", "pyarrow", "loguru", "regex"]
    if required_gpu:
        packages.extend(["cudf", "cupy"])
    if fuzzy:
        packages.extend(["pylibcugraph", "dupekit"])
    if sys.version_info[:2] not in {(3, 12), (3, 13)}:
        problems.append("The project recipe requires Python 3.12 or 3.13")
    native = importlib.util.find_spec("nemo_curator")
    if native is None or not native.origin or Path(native.origin).resolve().parent != REPOSITORY / "nemo_curator":
        problems.append("NeMo and the recipe must resolve to the same fork checkout")
    language_modules = {"zh": "jieba", "ja": "MeCab"}
    packages.extend(
        language_modules[rule["parameters"]["lang"]]
        for rule in selected_rules
        if rule["name"] == "word_count" and rule["parameters"]["lang"] in language_modules
    )
    for name in sorted(set(packages)):
        if importlib.util.find_spec(name) is None:
            problems.append(f"Required runtime module is missing: {name}")
    try:
        importlib.import_module("nemo_curator.backends." + backend)
    except ImportError as exc:
        problems.append(
            f"Native {backend} backend import failed: {exc}; repair declared dependencies in the existing environment"
        )
    return [*problems, *_versions(required_gpu, fuzzy)]


def _store(config: dict[str, Any]) -> ArtifactStore:
    root = Path(config["tracking_root"])
    if not root.is_dir():
        msg = "Fixed input artifacts require their existing tracking_root"
        raise ContractError(msg)
    return ArtifactStore(root)


def _input_specs(
    config: dict[str, Any], raw: list[str], fixed: list[str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if raw and fixed:
        msg = "Select fixed L0 or L1 inputs, not both"
        raise ContractError(msg)
    sources = {source["source_id"]: source for source in config["sources"]}
    if fixed:
        store = _store(config)
        records, size = _bounds(config)
        refs = resolve_l1_inputs(store, fixed, maximum_records=records, maximum_input_bytes=size)
        return [], [
            {
                "artifact_id": ref.artifact_id,
                "rows": store.verify(ref)["counts"]["data"],
                "files": [str(path) for path in sorted((store.root / ref.relative_path / "data").glob("*.parquet"))],
            }
            for ref in refs
        ]
    if raw:
        store = _store(config)
        refs = resolve_l0_inputs(store, raw, set(sources))
        specs = []
        for ref in refs:
            metadata = store.verify(ref)["metadata"]
            specs.append(
                {
                    **sources[metadata["source_id"]],
                    "role": metadata.get("role", "training"),
                    "sealed_files": metadata["files"],
                    "files": [
                        str(raw_file_path(store.root / ref.relative_path, entry, metadata))
                        for entry in metadata["files"]
                    ],
                }
            )
        return specs, []
    return list(sources.values()), []


def _jsonl_metadata(
    source: dict[str, Any], path: Path, maximum: int, *, enforce_file_budget: bool
) -> tuple[dict[str, Any], list[str]]:
    count, warnings = 0, []
    has_text = has_id = has_object = False
    for _, payload, error in islice(
        read_jsonl_records(
            path,
            {"file_order": 0, "name": path.name},
            reader=source.get("reader"),
            enforce_file_budget=enforce_file_budget,
        ),
        maximum,
    ):
        count += 1
        if isinstance(payload, dict) and error is None:
            has_object = True
            has_text |= source.get("text_field", "text") in payload
            has_id |= source.get("id_field", "id") in payload
    rows_exact = count < maximum
    if rows_exact and has_object and not has_text and needs_raw_text(source):
        msg = f"Missing text_field={source.get('text_field', 'text')!r} in {path}"
        raise ContractError(msg)
    if not has_id:
        warnings.append(f"{path.name}: source ID column absent; raw line/byte location remains the business identity")
    return {"rows": count, "rows_exact": rows_exact, "schema_check": "record_level_during_normalize"}, warnings


def _parquet_metadata(
    source: dict[str, Any], path: Path, *, enforce_file_budget: bool
) -> tuple[dict[str, Any], list[str]]:
    warnings = []
    with pq.ParquetFile(path) as parquet:
        reject_eval_reference(parquet)
        if enforce_file_budget:
            check_parquet_budget(parquet, reader_policy(source.get("reader")))
        text_field = source.get("text_field", "text")
        if text_field not in parquet.schema_arrow.names and needs_raw_text(source):
            msg = f"Missing text_field={text_field!r} in {path}; a mapping typo must not silently reject every row"
            raise ContractError(msg)
        if source.get("id_field", "id") not in parquet.schema_arrow.names:
            warnings.append(f"{path.name}: source ID column absent; raw location remains the business identity")
        return {
            "rows": parquet.metadata.num_rows,
            "text_type": str(parquet.schema_arrow.field(text_field).type)
            if text_field in parquet.schema_arrow.names
            else "constructed_by_source_recipe",
        }, warnings


def _extraction_metadata(source: dict[str, Any], path: Path, maximum: int) -> tuple[dict[str, Any], list[str]]:
    from curator_pretrain.stages.s01_normalize.source_readers import reader_policy

    count, html_checked = 0, False
    for locator, payload, issue in islice(
        read_records(path, {"file_order": 0, "name": path.name}, source, extract=False), maximum
    ):
        if (
            not html_checked
            and not issue
            and isinstance(payload, dict)
            and (
                locator["format"] == "html"
                or (
                    locator["format"] == "warc"
                    and (payload.get("content_type") or "text/html").split(";", 1)[0].strip().lower()
                    in {"text/html", "application/xhtml+xml"}
                )
            )
        ):
            from nemo_curator.stages.text.download.common_crawl.extract import CommonCrawlHTMLExtractor

            policy = reader_policy(source.get("reader"))
            CommonCrawlHTMLExtractor(
                algorithm=policy["html_extractor"], algorithm_kwargs=policy["html_extractor_kwargs"]
            )
            html_checked = True
        count += 1
    return {
        "rows": count,
        "rows_exact": count < maximum,
        "schema_check": "record_level_during_extraction",
        "html_extractor_checked": html_checked,
    }, []


def _inspect_source(  # noqa: C901
    source: dict[str, Any], until: str, maximum_records: int, maximum_bytes: int, settings: dict
) -> tuple[dict[str, Any], list[str]]:
    files, warnings, rows = [], [], 0
    rows_exact = True
    enforce_file_budget = settings["data_mode"] == "bounded"
    sample_records = settings["preflight_sample_records_per_file"]
    if until != "ingest" and source.get("role", "training") != "training":
        msg = "Evaluation references must remain outside the training pipeline"
        raise ContractError(msg)
    if until != "ingest":
        validate_source_scope(source, source.get("sealed_files"))
    for name in sorted(source["files"]):
        path = Path(name).resolve(strict=True)
        if path.is_relative_to(REPOSITORY):
            msg = "Contributor data must stay outside the source repository"
            raise ContractError(msg)
        files.append({"path": str(path), "format": raw_format(path), "bytes": path.stat().st_size, "rows": None})
    for item in files:
        if until == "ingest":
            continue
        path = Path(item["path"])
        require_normalization_reader(path)
        if item["bytes"] > maximum_bytes:
            msg = f"Input {path} exceeds max_input_bytes={maximum_bytes}; do not parse it before planning its size"
            raise ContractError(msg)
        if raw_layout(path) == ("parquet", None):
            metadata, notes = _parquet_metadata(source, path, enforce_file_budget=enforce_file_budget)
        elif not rows_exact:
            continue
        elif raw_layout(path) == ("jsonl", None):
            metadata, notes = _jsonl_metadata(
                source,
                path,
                max(0, min(sample_records, maximum_records - rows)),
                enforce_file_budget=enforce_file_budget,
            )
        else:
            metadata, notes = _extraction_metadata(source, path, max(0, min(sample_records, maximum_records - rows)))
        item.update(metadata)
        warnings.extend(notes)
        rows += item["rows"]
        rows_exact &= item.get("rows_exact", True)
    if not rows_exact:
        warnings.append(
            "Payload inspection stopped at its bounded prefix; rows are a lower bound, remaining files/records require complete validation during execution"
        )
    return {
        "source_id": source["source_id"],
        "rows": None if until == "ingest" else rows,
        "rows_exact": until != "ingest" and rows_exact,
        "files": files,
        "language": source.get("language"),
        "data_types": source.get("data_types", ["other"]),
    }, warnings


def _storage(root: Path) -> None:
    if root.is_relative_to(REPOSITORY):
        msg = "tracking_root must stay outside the source repository"
        raise ContractError(msg)
    parent = root
    while not parent.exists():
        parent = parent.parent
    if not parent.is_dir() or not os.access(parent, os.W_OK | os.X_OK):
        msg = f"tracking_root has no writable existing parent: {parent}"
        raise ContractError(msg)


def _normalization_limits(
    item: dict[str, Any], profile: dict[str, Any], until: str, maximum: int, *, partitioned: bool = False
) -> list[str]:
    if until == "ingest":
        return []
    if not partitioned:
        require_normalization_partition(
            sum(entry["bytes"] for entry in item["files"]), profile["policy"]["normalize"]["target_partition_bytes"]
        )
    return (
        [
            f"{item['source_id']}: {item['rows']} rows exceed the per-source coordinator limit {maximum}; splitting files alone does not remove this source-total bound"
        ]
        if item["rows"] > maximum
        else []
    )


def _reference(config: dict[str, Any], until: str, catalog: dict[str, Any]) -> dict[str, Any] | None:
    if until not in {"exact", "dedup", "decontam"}:
        return None
    identity = config.get("dedup", {}).get("reference_pool_artifact_id")
    if until == "exact" and not identity:
        return None
    if not identity:
        msg = "This boundary requires an explicit original reference Pool artifact"
        raise ContractError(msg)
    if catalog["selected"].get("dedup") or (until == "decontam" and catalog["selected"].get("decontamination")):
        msg = "A selected dedup/decontamination replacement is registration-only and has no execution wiring"
        raise ContractError(msg)
    store = _store(config)
    maximum, maximum_bytes = _bounds(config)
    ref = resolve_l1_inputs(
        store,
        [identity],
        maximum_records=maximum,
        maximum_input_bytes=maximum_bytes,
        allowed_levels=frozenset({"L1", "L2"}),
    )[0]
    return {
        "role": "reference_pool",
        "artifact_id": identity,
        "rows": store.verify(ref)["counts"]["data"],
        "files": [str(path) for path in (store.root / ref.relative_path / "data").glob("*.parquet")],
    }


def _rule_selection(catalog: dict[str, Any]) -> list[dict[str, Any]]:
    from curator_pretrain.stages.s02_curation.rules import resolve_rules

    selected = catalog["selected"].get("rules", [])
    return (
        resolve_rules(selected[0]["parameters"]) if selected and selected[0]["name"] == "nemo_heuristic_rules" else []
    )


def _check_limits(inspected: list[dict[str, Any]], maximum: int, maximum_bytes: int) -> tuple[list[str], list[str]]:
    errors, warnings = [], []
    size = sum(
        entry["bytes"] if isinstance(entry, dict) else Path(entry).stat().st_size
        for item in inspected
        for entry in item["files"]
    )
    if size > maximum_bytes:
        errors.append(f"Combined input bytes {size} exceed max_input_bytes={maximum_bytes}")
    if sum(item["rows"] or 0 for item in inspected) > maximum:
        warnings.append(
            "Combined input row upper bound exceeds max_records; publication requires the actual post-clean/normalize merged output to fit"
        )
    return errors, warnings


def preflight(
    config: dict[str, Any],
    *,
    until: str = "clean",
    raw_artifacts: list[str] | None = None,
    input_artifacts: list[str] | None = None,
    static_only: bool = False,
) -> dict[str, Any]:
    if until not in STOPS:
        msg = "Unknown preflight stopping boundary"
        raise ContractError(msg)
    errors, warnings, inspected, profiles, rules = [], [], [], {}, []
    rule_policy = None
    fixed = input_artifacts or []
    raw = raw_artifacts or []
    maximum, maximum_bytes = _bounds(config)
    settings = partitioned_settings(config["execution"])
    partitioned = settings["data_mode"] == "partitioned"
    required_gpu = until in {"exact", "dedup", "decontam"}
    try:
        _storage(Path(config["tracking_root"]).resolve())
        catalog = component_catalog(config, RECIPE_DIR)
        rule_policy = next(iter(catalog["selected"].get("rules", [])), None)
        rules = _rule_selection(catalog)
        if fixed and until == "ingest":
            msg = "Fixed L1 is already normalized; use normalize or clean rather than ingest"
            raise ContractError(msg)
        sources, existing = _input_specs(config, raw, fixed)
        inspected.extend(existing)
        for source in sources:
            profile = source_profile(config, source["source_id"])
            profiles[source["source_id"]] = profile
            required_gpu |= until != "ingest" and profile["policy"]["normalize"]["dedup_mode"] == "exact"
            if until != "ingest" and not partitioned:
                require_normalization_partition(
                    sum(Path(name).stat().st_size for name in source["files"]),
                    profile["policy"]["normalize"]["target_partition_bytes"],
                )
            item, notes = _inspect_source(source, until, maximum, maximum_bytes, settings)
            inspected.append(item)
            warnings.extend(notes)
            errors.extend(_normalization_limits(item, profile, until, maximum, partitioned=partitioned))
        reference = _reference(config, until, catalog)
        if reference is not None:
            inspected.append(reference)
        if until == "decontam":
            require_eval(config.get("eval_manifest"), catalog_path=config.get("eval_catalog"))
        limit_errors, limit_warnings = _check_limits(inspected, maximum, maximum_bytes)
        errors.extend(limit_errors)
        warnings.extend(limit_warnings)
    except (ValueError, OSError, KeyError, ImportError, TypeError) as exc:
        errors.append(str(exc))
    if not static_only:
        errors.extend(
            _runtime(required_gpu, until in {"dedup", "decontam"}, rules, config["execution"].get("backend", "xenna"))
        )
    if rule_policy is None:
        warnings.append(
            "No native heuristic rule policy selected: default cleaning is whitespace compaction and nonempty-text selection only"
        )
    warnings.append(
        "This preflight does not execute Ray, test a GPU, inspect every payload value, or certify NFS atomic publication"
    )
    return {
        "status": "blocked" if errors else "static_checks_passed",
        "can_start_formal_run": not errors and not static_only,
        "until": until,
        "output_level": "L0" if until == "ingest" else "L2" if until == "decontam" else "L1",
        "runtime_checked": not static_only,
        "requires_gpu": required_gpu,
        "inputs": inspected,
        "effective_processing_profiles": profiles,
        "effective_rule_filters": rules,
        "selected_rule_policy": rule_policy,
        "eval_required": until == "decontam",
        "errors": errors,
        "warnings": warnings,
        "training_admission_allowed": False,
    }
