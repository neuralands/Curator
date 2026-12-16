# SPDX-License-Identifier: Apache-2.0
"""Four independently versioned parameter files, frozen with every run."""

from __future__ import annotations

import json
import warnings
from copy import deepcopy
from pathlib import Path
from typing import Any

from curator_pretrain.core.contracts import ContractError, file_sha256
from curator_pretrain.shared.paths import RECIPE_DIR

STAGE_FILES = {
    "normalize": "01-normalize.json",
    "clean": "02-clean-dedup-decontam.json",
    "quality": "03-quality-domains.json",
    "mix": "04-tokenize-mix.json",
}
STAGE_SECTIONS = {
    "normalize": {"normalize", "reader", "execution", "limits", "automation", "rules"},
    "clean": {"dedup", "decontamination", "eval_reference", "artifact_io"},
    "quality": {"quality", "domains"},
    "mix": {"tokenization", "mix", "scheduling"},
}
DEFAULT_STAGE_DIR = RECIPE_DIR / "configs" / "stages"


def _stage_path(stage: str, filename: str, selection: dict[str, str], folder: Path | None) -> Path:
    if stage not in selection:
        return (DEFAULT_STAGE_DIR / filename).resolve(strict=True)
    value = selection[stage]
    if not isinstance(value, str) or not value:
        msg = f"Parameter file for {stage} must be a nonempty path"
        raise ContractError(msg)
    if value == "@stages/02-clean-dedup-decontam-cuda.json" and stage == "clean":
        return (DEFAULT_STAGE_DIR / "02-clean-dedup-decontam-cuda.json").resolve(strict=True)
    if value == "@stages/01-normalize-partitioned.json" and stage == "normalize":
        return (DEFAULT_STAGE_DIR / "01-normalize-partitioned.json").resolve(strict=True)
    return ((folder or Path.cwd()) / Path(value).expanduser()).resolve(strict=True)


def load_stage_parameters(selection: dict[str, str] | None = None, *, folder: Path | None = None) -> dict[str, Any]:
    selection = {} if selection is None else selection
    if not isinstance(selection, dict) or set(selection) - set(STAGE_FILES):
        msg = "stage_parameters accepts normalize, clean, quality and mix file paths only"
        raise ContractError(msg)
    files, parameters = {}, {}
    for index, (stage, filename) in enumerate(STAGE_FILES.items(), start=1):
        path = _stage_path(stage, filename, selection, folder)
        payload = path.read_text(encoding="utf-8")
        blob = json.loads(payload)
        inherited = None
        values = blob.get("parameters") if isinstance(blob, dict) else None
        if isinstance(values, dict) and stage == "normalize":
            values.setdefault("rules", None)
        if isinstance(values, dict) and stage == "clean" and "rules" in values:
            legacy = values.pop("rules")
            if legacy is not None:
                if parameters["rules"] is not None and legacy != parameters["rules"]:
                    msg = "Conflicting stage-1 and legacy stage-2 rules. Set rules only in stage 1."
                    raise ContractError(msg)
                warnings.warn(
                    f"Move rules from {path} into stage 1. Rules now run before source Exact.",
                    FutureWarning,
                    stacklevel=2,
                )
                parameters["rules"] = legacy
                files["normalize"]["legacy_rules_from"] = str(path)
        if (
            stage == "normalize"
            and isinstance(blob, dict)
            and blob.get("version") == "1"
            and isinstance(blob.get("parameters"), dict)
            and set(blob["parameters"]) == STAGE_SECTIONS[stage] - {"automation"}
        ):
            default_file = DEFAULT_STAGE_DIR / filename
            blob["parameters"]["automation"] = json.loads(default_file.read_text())["parameters"]["automation"]
            inherited = {"path": str(default_file), "sha256": file_sha256(default_file), "sections": ["automation"]}
        if (
            not isinstance(blob, dict)
            or set(blob) != {"schema_version", "stage", "version", "parameters"}
            or blob["schema_version"] != "1.0"
            or type(blob["stage"]) is not int
            or blob["stage"] != index
            or not isinstance(blob["version"], str)
            or not blob["version"]
            or not isinstance(blob["parameters"], dict)
            or set(blob["parameters"]) != STAGE_SECTIONS[stage]
        ):
            msg = f"Invalid stage-{index} parameter file: {path}"
            raise ContractError(msg)
        parameters.update(deepcopy(blob["parameters"]))
        files[stage] = {
            "path": str(path),
            "version": blob["version"],
            "sha256": file_sha256(path),
            "utf8_json": payload,
        }
        if inherited is not None:
            files[stage]["inherited_defaults"] = inherited
    return {"files": files, "parameters": parameters}


def marin_defaults(stages: dict[str, Any]) -> dict[str, Any]:
    return {key: deepcopy(stages["parameters"][key]) for key in ("normalize", "dedup", "decontamination")}
