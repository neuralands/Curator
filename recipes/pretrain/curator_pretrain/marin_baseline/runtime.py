# SPDX-License-Identifier: Apache-2.0
"""Load verified upstream sources without importing Marin's training workspace."""

from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import os
import sys
from pathlib import Path

from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError

LOCK = Path(__file__).with_name("source-lock.json")


def tree_digest(root: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_file() and path.suffix in {".py", ".toml", ".yaml", ".yml"}:
            digest.update(path.relative_to(root).as_posix().encode() + b"\0")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def activate(root: Path, scratch: Path) -> dict:
    root = root.resolve(strict=True)
    lock = json.loads(LOCK.read_text())
    if lock["commit"] != MARIN_COMMIT:
        msg = "Marin source lock differs from the project reference"
        raise ContractError(msg)
    for relative, expected in lock["trees"].items():
        if tree_digest(root / relative) != expected:
            msg = f"Pinned Marin sources differ: {relative}"
            raise ContractError(msg)
    for package in ("marin", "zephyr", "fray", "rigging", "iris", "finestore", "finelog", "dupekit"):
        loaded = sys.modules.get(package)
        if loaded is not None and not Path(loaded.__file__).resolve().is_relative_to(root):
            msg = f"{package} was already imported from a different Marin checkout"
            raise ContractError(msg)
    # The experiments namespace contains the production global-exact producer.
    sys.path[:0] = [
        str(root),
        *[
            str(root / "lib" / name / "src")
            for name in ("marin", "zephyr", "fray", "rigging", "iris", "finestore", "finelog", "dupekit")
        ],
    ]
    scratch.mkdir(parents=True, exist_ok=True)
    # Do not inherit upstream smoke caps, remote prefixes or temporary buckets.
    if os.environ.get("FERRY_TEST_MAX_FILES"):
        msg = "Unset FERRY_TEST_MAX_FILES: it silently truncates the input scope"
        raise ContractError(msg)
    os.environ["MARIN_PREFIX"] = str(scratch.parent)
    os.environ["MARIN_TEMP_PREFIX"] = str(scratch)
    packages = {}
    for name in ("numpy", "pyarrow", "marin-dupekit-native", "polars", "jax", "vortex-data", "huggingface-hub"):
        try:
            packages[name] = importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError as exc:
            msg = f"Missing Marin CPU runtime dependency: {name}; see MARIN_CPU.md"
            raise ContractError(msg) from exc
    from packaging.version import Version

    if not Version("1.21.0") <= Version(packages["huggingface-hub"]) < Version("2"):
        msg = "Marin Rigging requires the Hugging Face 1.x API (>=1.21); install the CPU lock with uv --no-config"
        raise ContractError(msg)
    importlib.import_module("marin.datakit.normalize")
    importlib.import_module("marin.datakit.decon")
    return {"commit": MARIN_COMMIT, "source_root": str(root), "trees": lock["trees"], "packages": packages}
