# SPDX-License-Identifier: Apache-2.0
"""Configuration shared by the NeMo workflow and the explicit CPU reference."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
from curator_pretrain.core.contracts import (
    MARIN_COMMIT,
    ContractError,
    assert_level,
    canonical_data_types,
    canonical_label,
    file_sha256,
)
from curator_pretrain.infra.artifact_io import KEYS as ARTIFACT_IO_KEYS
from curator_pretrain.infra.artifact_io import validate_io
from curator_pretrain.infra.partitioned import DEFAULTS as PARTITIONED_KEYS
from curator_pretrain.infra.partitioned import partitioned_settings
from curator_pretrain.infra.proxy_dispatch import validate_scheduling
from curator_pretrain.orchestration.automation import KEYS as AUTOMATION_KEYS
from curator_pretrain.orchestration.automation import validate_automation
from curator_pretrain.registry.eval_catalog import DEFAULT_CATALOG, load_catalog
from curator_pretrain.registry.extensions import SLOTS
from curator_pretrain.registry.label_profiles import DEFAULT_PROFILES as DEFAULT_SUBLABEL_PROFILES
from curator_pretrain.registry.label_profiles import load_sublabel_profiles, resolve_sublabel_profile
from curator_pretrain.registry.profiles import DEFAULT_PROFILES, common_policy, load_profiles, source_profile
from curator_pretrain.registry.source_recipes import DEFAULT_SOURCE_RECIPES, bind_source_recipe, load_source_recipes
from curator_pretrain.registry.stage_parameters import load_stage_parameters, marin_defaults
from curator_pretrain.shared.paths import RECIPE_DIR
from curator_pretrain.stages.s01_normalize.source_readers import reader_policy
from curator_pretrain.stages.s02_curation.dedup import MinHashParams
from curator_pretrain.stages.s03_data_mix.mix import DOMAIN_COUNT

REPOSITORY = RECIPE_DIR.parents[1]
MAX_BOUNDED_RECORDS = 100_000
SECTION_KEYS = {
    "automation": AUTOMATION_KEYS,
    "artifact_io": ARTIFACT_IO_KEYS,
    "execution": {"backend", "executor_config", "parquet_batch_rows", "arrow_use_threads", "ray_state_api_limit"}
    | set(PARTITIONED_KEYS),
    "limits": {"max_records", "max_input_bytes"},
    "dedup": {
        "reference_commit",
        "max_whitespace_run_chars",
        "minhash",
        "verification",
        "pool_mode",
        "reference_pool_members",
        "reference_pool_artifact_id",
        "source_priority",
    },
    "quality": {
        "profile",
        "alternative_profile",
        "bucket_method",
        "percentiles",
        "reference_pool_artifact_id",
        "scoring_model_revisions",
        "scorer_profiles",
        "tokenizer_id",
        "tokenizer_revision",
    },
    "domains": {
        "method",
        "fine_clusters",
        "semantic_domains",
        "embedding_model_id",
        "embedding_model_revision",
        "embedding_tokenizer_id",
        "embedding_tokenizer_revision",
        "mapping_artifact_id",
    },
    "mix": {
        "structure",
        "initialization",
        "base_checkpoint",
        "base_checkpoint_revision",
        "effective_token_budget",
        "seed",
        "maximum_exposure",
    },
    "tokenization": {
        "input_level",
        "tokenizer_id",
        "tokenizer_revision",
        "tokenizer_assets_sha256",
        "add_special_tokens",
        "append_eod",
        "eod_token_id",
        "truncate",
    },
}


def _bounds(config: dict[str, Any]) -> tuple[int, int]:
    limits = config.get("limits", {})
    records, size = limits.get("max_records", 5000), limits.get("max_input_bytes", 67_108_864)
    partitioned = config.get("execution", {}).get("data_mode") == "partitioned"
    if partitioned:
        records = 2**63 - 1 if records is None else records
        size = 2**63 - 1 if size is None else size
    if (
        not isinstance(records, int)
        or isinstance(records, bool)
        or not 1 <= records <= (2**63 - 1 if partitioned else MAX_BOUNDED_RECORDS)
        or not isinstance(size, int)
        or isinstance(size, bool)
        or size < 1
    ):
        msg = "Bounded mode requires max_records=1..100000 and positive max_input_bytes; partitioned mode additionally accepts null total admission quotas"
        raise ContractError(msg)
    return records, size


def _validate_sections(config: dict[str, Any]) -> None:
    for name, keys in SECTION_KEYS.items():
        section = config.get(name, {})
        if not isinstance(section, dict) or set(section) - keys:
            msg = f"Unknown or invalid settings in {name!r}; unsupported settings cannot be silently ignored"
            raise ContractError(msg)
    execution = config.get("execution", {})
    partitioned_settings(execution)
    if execution.get("backend", "xenna") not in {"xenna", "ray_data"} or not isinstance(
        execution.get("executor_config", {}), dict
    ):
        msg = "Execution requires the native xenna/ray_data backend and an executor_config object"
        raise ContractError(msg)
    if execution.get("backend", "xenna") == "xenna" and "max_workers_per_stage" in execution.get(
        "executor_config", {}
    ):
        msg = "Xenna does not wire max_workers_per_stage; use Stage num_workers()/num_workers_per_node() and Resources"
        raise ContractError(msg)
    _bounds(config)
    batch_rows = execution.get("parquet_batch_rows", 1024)
    if type(batch_rows) is not int or batch_rows < 1 or type(execution.get("arrow_use_threads", False)) is not bool:
        msg = "execution.parquet_batch_rows must be positive and arrow_use_threads must be a boolean"
        raise ContractError(msg)
    _validate_extensions(config.get("extensions", {}))
    from curator_pretrain.infra.runtime import validate_ray_state_limit

    validate_ray_state_limit(execution)


def _validate_extensions(settings: object) -> None:
    if not isinstance(settings, dict) or set(settings) - (SLOTS | {"modules"}):
        msg = "Unknown extension slot or invalid extensions object"
        raise ContractError(msg)
    modules = settings.get("modules", [])
    if not isinstance(modules, list) or any(
        not isinstance(module, str) or not re.fullmatch(r"curator_pretrain(?:\.[A-Za-z_]\w*)+", module)
        for module in modules
    ):
        msg = "Extension modules must be explicit curator_pretrain module names"
        raise ContractError(msg)
    for slot in SLOTS:
        value = settings.get(slot, [] if slot == "after_clean" else None)
        if slot == "source_prepare" and value is not None:
            msg = "Select source_prepare through sources[].source_recipe; global replacement would erase per-source policies"
            raise ContractError(msg)
        selections = value if slot == "after_clean" else ([value] if value is not None else [])
        if not isinstance(selections, list):
            msg = "after_clean must be an ordered list of component selections"
            raise ContractError(msg)
        for selection in selections:
            if (
                not isinstance(selection, dict)
                or set(selection) - {"name", "version", "parameters"}
                or not all(isinstance(selection.get(key), str) and selection[key] for key in ("name", "version"))
                or not isinstance(selection.get("parameters", {}), dict)
            ):
                msg = "A component selection needs name, version and a parameters object"
                raise ContractError(msg)


def _config_path(value: str, folder: Path, *, strict: bool = False) -> str:
    if not isinstance(value, str) or not value:
        msg = "Configured paths must be nonempty strings"
        raise ContractError(msg)
    return str((folder / Path(value).expanduser()).resolve(strict=strict))


def _source_paths(source: dict[str, Any], folder: Path, physical_files: set[Path], *, check_files: bool) -> None:
    source["files"] = [_config_path(name, folder, strict=check_files) for name in source["files"]]
    for filename in source["files"]:
        resolved = Path(filename)
        if resolved in physical_files:
            msg = "One physical input file is registered more than once"
            raise ContractError(msg)
        physical_files.add(resolved)
        if check_files and not resolved.is_file():
            msg = f"Input is not a regular file: {resolved}"
            raise ContractError(msg)


def _canonical_domain_config(config: dict) -> None:
    """Resolve aliases before selecting recipes. Signed manifests are still checked verbatim."""
    for section, key in ((config, "domain_overrides"), (config.get("evaluation"), "domain_manifests")):
        if not isinstance(section, dict) or not isinstance(section.get(key), dict):
            continue
        mapped = {canonical_label(name): value for name, value in section[key].items()}
        if len(mapped) != len(section[key]):
            raise ContractError(f"More than one entry for the same domain in {key}")
        section[key] = mapped
    routing = config.get("domain_routing")
    if isinstance(routing, dict) and isinstance(routing.get("reference_sources"), dict):
        routing["reference_sources"] = {
            source_id: canonical_label(domain) for source_id, domain in routing["reference_sources"].items()
        }


def _source_metadata(source: dict[str, Any]) -> None:
    for name in (
        "revision",
        "language",
        "id_field",
        "upstream_level",
        "processing_profile",
        "source_recipe",
        "sublabel_profile",
    ):
        value = source.get(name)
        if value is not None and (not isinstance(value, str) or not value):
            msg = f"Source {name!r} must be a nonempty string or null"
            raise ContractError(msg)
    if not isinstance(source.get("text_field", "text"), str) or not source.get("text_field", "text"):
        msg = "text_field must name a nonempty source column"
        raise ContractError(msg)
    assert_level("L0", source.get("data_types", ["other"]))


def _freeze_dependencies(config: dict[str, Any], folder: Path) -> None:
    stages = load_stage_parameters(config.get("stage_parameters"), folder=folder)
    config["resolved_stage_parameters"] = stages
    config["stage_parameters"] = {key: entry["path"] for key, entry in stages["files"].items()}
    defaults = stages["parameters"]
    for key in (
        "execution",
        "limits",
        "quality",
        "domains",
        "mix",
        "tokenization",
        "scheduling",
        "artifact_io",
        "automation",
    ):
        if not isinstance(defaults[key], dict) or not isinstance(config.get(key, {}), dict):
            msg = f"Stage parameter section {key} must be an object"
            raise ContractError(msg)
        config[key] = {**(PARTITIONED_KEYS if key == "execution" else {}), **defaults[key], **config.get(key, {})}
    validate_scheduling(config["scheduling"])
    validate_io(config["artifact_io"])
    validate_automation(config["automation"])
    eval_reference = defaults["eval_reference"]
    if (
        not isinstance(eval_reference, dict)
        or set(eval_reference) != {"batch_rows"}
        or type(eval_reference["batch_rows"]) is not int
        or eval_reference["batch_rows"] < 1
    ):
        msg = "Stage-2 eval_reference.batch_rows must be a positive integer"
        raise ContractError(msg)
    config["extensions"] = {
        "modules": [],
        "cleaner": None,
        "after_clean": [],
        "rules": defaults["rules"],
        "substring": None,
        **config.get("extensions", {}),
    }
    _validate_sections(config)
    profiles_path = (
        Path(_config_path(config["processing_profiles"], folder))
        if config.get("processing_profiles")
        else DEFAULT_PROFILES
    )
    config["processing_profiles"] = str(profiles_path.resolve(strict=True))
    config["resolved_processing_profiles"] = load_profiles(profiles_path, defaults=marin_defaults(stages))
    recipes_path = (
        Path(_config_path(config["source_recipes"], folder))
        if config.get("source_recipes")
        else DEFAULT_SOURCE_RECIPES
    )
    config["source_recipes"] = str(recipes_path.resolve(strict=True))
    config["resolved_source_recipes"] = load_source_recipes(recipes_path)
    sublabels_path = (
        Path(_config_path(config["sublabel_profiles"], folder))
        if config.get("sublabel_profiles")
        else DEFAULT_SUBLABEL_PROFILES
    )
    config["sublabel_profiles"] = str(sublabels_path.resolve(strict=True))
    config["resolved_sublabel_profiles"] = load_sublabel_profiles(sublabels_path)
    config["frozen_policy_files"] = {
        "processing_profiles": _frozen_json(profiles_path, config["resolved_processing_profiles"]["file_sha256"]),
    }
    if config.get("pipeline_mode") != "test":
        catalog_path = Path(_config_path(config["eval_catalog"],folder)) if config.get("eval_catalog") else DEFAULT_CATALOG
        config["eval_catalog"]=str(catalog_path.resolve(strict=True))
        config["eval_catalog_sha256"]=load_catalog(catalog_path)["catalog_sha256"]
        config["frozen_policy_files"]["eval_catalog"]=_frozen_json(catalog_path,config["eval_catalog_sha256"])
    if "streaming" in config:
        runtime = RECIPE_DIR / "configs" / "execution" / "streaming.json"
        config["frozen_policy_files"]["streaming"] = _frozen_json(runtime, file_sha256(runtime))
    for stage, entry in stages["files"].items():
        config["frozen_policy_files"]["stage_" + stage] = _frozen_json(Path(entry["path"]), entry["sha256"])
    config["frozen_policy_files"]["source_recipes"] = _frozen_json(
        recipes_path, config["resolved_source_recipes"]["file_sha256"]
    )
    config["frozen_policy_files"]["sublabel_profiles"] = _frozen_json(
        sublabels_path, config["resolved_sublabel_profiles"]["file_sha256"]
    )
    if "evaluation" in config:
        from curator_pretrain.registry.domain_eval import bind

        bind(config, folder)
    config["tracking_root"] = _config_path(config["tracking_root"], folder)
    if config.get("eval_manifest") is not None:
        config["eval_manifest"] = _config_path(config["eval_manifest"], folder)
        manifest_path = Path(config["eval_manifest"])
        config["eval_manifest_sha256"] = file_sha256(manifest_path) if manifest_path.is_file() else None
        if config["eval_manifest_sha256"]:
            config["frozen_policy_files"]["eval_manifest"] = _frozen_json(
                manifest_path, config["eval_manifest_sha256"]
            )


def _frozen_json(path: Path, expected_sha256: str) -> dict[str, str]:
    payload = path.read_bytes()
    if hashlib.sha256(payload).hexdigest() != expected_sha256:
        msg = "A policy/catalog/manifest changed during configuration loading"
        raise ContractError(msg)
    return {"sha256": expected_sha256, "utf8_json": payload.decode("utf-8")}


def _validate_dedup_settings(config: dict[str, Any]) -> None:
    from curator_pretrain.registry.comparison_pool import members

    members(config.get("dedup", {}), required=False)
    priority = config.get("dedup", {}).get("source_priority", [])
    if (
        not isinstance(priority, list)
        or any(not isinstance(s, str) or not s for s in priority)
        or len(set(priority)) != len(priority)
    ):
        msg = "dedup.source_priority must be a unique ordered list of source IDs; other sources follow lexical order"
        raise ContractError(msg)
    if config.get("dedup", {}).get("reference_commit", MARIN_COMMIT) != MARIN_COMMIT:
        msg = "This recipe is pinned to a specific Marin reference"
        raise ContractError(msg)
    policy = common_policy(config)
    if policy["dedup"].get("implementation") == "nemo":
        if "minhash" in config.get("dedup", {}) or "verification" in config.get("dedup", {}):
            msg = "Set native Dedup parameters in the stage-2 file, not legacy top-level overrides"
            raise ContractError(msg)
    else:
        minhash = config.get("dedup", {}).get("minhash", {})
        verification = config.get("dedup", {}).get("verification", {})
        MinHashParams(**minhash)
        ClusterDedupParams(**verification)
    legacy_dedup = config.get("dedup", {})
    for name in ("minhash", "verification"):
        if name in legacy_dedup and legacy_dedup[name] != policy["dedup"][name]:
            msg = "Dedup settings disagree with the versioned processing profile; edit the profile as one policy"
            raise ContractError(msg)
    if (
        legacy_dedup.get("max_whitespace_run_chars", policy["normalize"]["max_whitespace_run_chars"])
        != policy["normalize"]["max_whitespace_run_chars"]
    ):
        msg = "Whitespace cap belongs to normalize; legacy dedup setting disagrees with the profile"
        raise ContractError(msg)


def _validate_downstream_settings(config: dict[str, Any]) -> None:
    from curator_pretrain.stages.s03_quality_domains.model_configuration import resolve_model_configuration

    resolve_model_configuration(config)
    if config.get("domains", {}).get("semantic_domains", DOMAIN_COUNT) != DOMAIN_COUNT:
        msg = "The agreed main pipeline uses exactly twenty semantic domains"
        raise ContractError(msg)
    if config.get("quality", {}).get("bucket_method", "percentile") != "percentile":
        msg = "The main quality policy uses percentile buckets"
        raise ContractError(msg)
    tokens = config.get("tokenization", {})
    if (
        tokens.get("input_level", "L3") != "L3"
        or not isinstance(tokens.get("tokenizer_id", "Qwen/"), str)
        or not tokens.get("tokenizer_id", "Qwen/").startswith("Qwen/")
        or tokens.get("truncate", False) is not False
    ):
        msg = "Training tokenization consumes complete L3 documents with a Qwen tokenizer; truncation needs a separate derived-data experiment"
        raise ContractError(msg)
    for key in ("add_special_tokens", "append_eod"):
        if key in tokens and not isinstance(tokens[key], bool):
            msg = "Tokenization special-token and EOD switches must be booleans"
            raise ContractError(msg)


def load_config(path: Path, *, check_files: bool = True, require_sources: bool = True) -> dict[str, Any]:
    path = path.resolve(strict=True)
    config = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(config, dict) and "extends" in config:
        if config.pop("extends") != "shared-v2" or config.get("pipeline_mode") not in ("test", "product"):
            raise ContractError("Only Test and Product may extend the packaged shared-v2 defaults")
        # Fixed package resource, never user-selected paths or recursive includes.
        defaults_file = Path(__file__).parents[1] / "resources/configs/pipelines/shared-v2.json"
        defaults = json.loads(defaults_file.read_text(encoding="utf-8"))
        for key, default in defaults.items():
            if key not in config:
                config[key] = default
            elif isinstance(default, dict):
                if not isinstance(config[key], dict):
                    raise ContractError(f"Expected an object for {key}")
                config[key] = default | config[key]
    allowed = {
        "product_execution",
        "automation",
        "streaming", "pipeline_mode", "test_domain", "candidate_backend", "verification_limits", "df_view", "release_approval", "diagnostic_pauses",
        "schema_version",
        "execution",
        "extensions",
        "tracking_root",
        "sources",
        "limits",
        "dedup",
        "eval_manifest",
        "evaluation",
        "quality",
        "domains",
        "mix",
        "processing_profiles",
        "eval_catalog",
        "tokenization",
        "stage_parameters",
        "scheduling",
        "artifact_io",
        "source_recipes",
        "sublabel_profiles",
        "domain_routing",
        "domain_overrides",
    }
    if not isinstance(config, dict) or set(config) - allowed or config.get("schema_version") != "1.0":
        msg = "Unknown configuration keys or schema_version"
        raise ContractError(msg)
    from curator_pretrain.streaming.contract import resolve as resolve_streaming

    from curator_pretrain.orchestration.plans import resolve
    resolve(config)
    resolve_streaming(config)
    if "product_execution" in config:
        from curator_pretrain.infra.product_schedule import options

        options(config)
    if not config.get("tracking_root") or (require_sources and not config.get("sources")):
        msg = "tracking_root and a non-empty source list are required"
        raise ContractError(msg)
    config.setdefault("sources", [])
    _canonical_domain_config(config)
    _freeze_dependencies(config, path.parent)
    if not isinstance(config["sources"], list):
        msg = "sources must be a list"
        raise ContractError(msg)
    names, physical_files = set(), set()
    for source in config["sources"]:
        source_allowed = {
            "source_id",
            "revision",
            "files",
            "text_field",
            "id_field",
            "language",
            "data_types",
            "upstream_level",
            "processing_profile",
            "reader",
            "role",
            "source_recipe",
            "input_root",
            "sublabel_profile",
            "processing_domain",
            "l0_labels",
            "domain_recipe",
            "domain_overrides",
        }
        if (
            not isinstance(source, dict)
            or set(source) - source_allowed
            or not isinstance(source.get("source_id"), str)
            or not source["source_id"]
            or not isinstance(source.get("files"), list)
            or not source["files"]
        ):
            msg = "Invalid source configuration"
            raise ContractError(msg)
        if source["source_id"] in names:
            msg = "Duplicate source_id"
            raise ContractError(msg)
        names.add(source["source_id"])
        if source.get("input_root") is not None:
            if not isinstance(source["input_root"], str) or not source["input_root"]:
                msg = "input_root must be an upstream root path"
                raise ContractError(msg)
            source["input_root"] = str((path.parent / Path(source["input_root"]).expanduser()).resolve())
        if "data_types" in source:
            source["data_types"] = canonical_data_types(source["data_types"])
        if "processing_domain" in source:
            source["processing_domain"] = canonical_label(source["processing_domain"])
        selection = source.get("domain_recipe")
        if isinstance(selection, dict) and "name" in selection:
            selection["name"] = canonical_label(selection["name"])
        bind_source_recipe(source, config["resolved_source_recipes"])
        from curator_pretrain.registry.domain_catalog import bind_domain, overlay

        if source.get("l0_labels") is not None:
            from curator_pretrain.registry.l0_annotations import bind

            bind(source, path.parent)
        recipe = bind_domain(source)
        origins = {}
        reader = {"reader": config["resolved_stage_parameters"]["parameters"]["reader"]}
        reader = overlay(
            reader, {k: v for k, v in recipe["overrides"].items() if k == "reader"}, origin="domain", origins=origins
        )
        reader = overlay(
            reader,
            {k: v for k, v in source.get("domain_overrides", {}).items() if k == "reader"},
            origin="source",
            origins=origins,
        )
        reader = overlay(
            reader,
            {k: v for k, v in config.get("domain_overrides", {}).get(recipe["name"], {}).items() if k == "reader"},
            origin="run",
            origins=origins,
        )
        source["resolved_sublabel_profile"] = resolve_sublabel_profile(source, config["resolved_sublabel_profiles"])
        source["reader"] = reader_policy(source.get("reader"), defaults=reader["reader"])
        source.setdefault("role", "training")
        if source["role"] not in {"training", "evaluation_reference"}:
            msg = "Source role must be training or evaluation_reference"
            raise ContractError(msg)
        _source_metadata(source)
        source_profile(config, source["source_id"])
        _source_paths(source, path.parent, physical_files, check_files=check_files)
    from curator_pretrain.orchestration.domain_dispatch import bind_record_recipes, comparison_plan

    for source in config["sources"]:
        bind_record_recipes(config, source)
    config["resolved_domain_plan"] = comparison_plan(config)
    for entry in config["resolved_domain_plan"]["effective_execution"].values():
        _validate_sections({**config, **entry["settings"]})
    _validate_dedup_settings(config)
    _validate_downstream_settings(config)
    if config.get("pipeline_mode"):
        from curator_pretrain.registry.domain_hooks import resolve_hooks
        config["domain_hooks"]=resolve_hooks(config)
        if config.get("evaluation",{}).get("mode")=="release":
            from .product.acceptance import bind_approval
            bind_approval(config,path.parent)
    return config
