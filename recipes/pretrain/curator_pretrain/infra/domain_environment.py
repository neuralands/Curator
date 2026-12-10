# SPDX-License-Identifier: Apache-2.0
"""Check declared Domain additions against the installed, jointly locked runtime."""

from __future__ import annotations

import importlib.metadata
import tomllib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

from curator_pretrain.core.contracts import file_sha256
from curator_pretrain.registry.domain_catalog import ROOT


def domain_environment_errors(plan: dict) -> list[str]:
    errors = []
    for name, recipe in plan.get("recipes", {}).items():
        env = recipe["environment"]
        for text in env["additions"]:
            requirement = Requirement(text)
            if requirement.marker is not None and not requirement.marker.evaluate():
                continue
            try:
                version = importlib.metadata.version(requirement.name)
            except importlib.metadata.PackageNotFoundError:
                errors.append(f"Domain {name} requires {requirement}; package missing")
            else:
                if requirement.url or version not in requirement.specifier:
                    errors.append(f"Domain {name} requires verified {requirement}; installed {version}")
        if env["resolved_lock"]:
            path = ROOT / name / "environment" / env["resolved_lock"]
            if file_sha256(path) != env["lock_sha256"]:
                errors.append(f"Domain {name} lock changed after configuration was frozen")
                continue
            errors.extend(_installed_lock_errors(name, path))
    return errors


def _installed_lock_errors(name: str, path: Path) -> list[str]:
    errors = []
    locked = tomllib.loads(path.read_text())["package"]
    for package in locked:
        if "version" not in package:
            continue
        try:
            version = importlib.metadata.version(canonicalize_name(package["name"]))
        except importlib.metadata.PackageNotFoundError:
            continue  # Unselected optional groups need not be installed.
        candidates = {p.get("version") for p in locked if p["name"] == package["name"]}
        if version not in candidates:
            errors.append(f"Domain {name} joint lock disagrees with installed {package['name']}={version}")
    return errors
