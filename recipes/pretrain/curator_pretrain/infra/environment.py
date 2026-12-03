# SPDX-License-Identifier: Apache-2.0
"""Observe the locked runtime and distinguish image declarations from evidence."""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path

from curator_pretrain.core.contracts import ContractError, file_sha256

BUILD_MANIFEST = Path("/opt/curator-runtime/build.json")
MAX_MANIFEST_BYTES = 1_048_576


def environment_identity(recipe: Path) -> dict:
    lock = recipe / "environment/uv.lock"
    build = None
    if BUILD_MANIFEST.exists():
        if BUILD_MANIFEST.stat().st_size > MAX_MANIFEST_BYTES:
            msg = "Runtime build manifest exceeds the allowed metadata size"
            raise ContractError(msg)
        build = json.loads(BUILD_MANIFEST.read_text())
        if not isinstance(build, dict) or build.get("schema_version") != "curator-runtime-v1":
            msg = "Unsupported runtime build manifest"
            raise ContractError(msg)
    declaration = os.environ.get("CURATOR_IMAGE_REFERENCE")
    if declaration and (
        "://" in declaration or not re.fullmatch(r"[a-zA-Z0-9_./:-]+(?:@sha256:[0-9a-f]{64})?", declaration)
    ):
        msg = "CURATOR_IMAGE_REFERENCE must be an image reference without credentials or a URL scheme"
        raise ContractError(msg)
    lock_sha = file_sha256(lock) if lock.is_file() else None
    return {
        "schema_version": "curator-runtime-v1",
        "lockfile_sha256": lock_sha,
        "build_manifest_sha256": file_sha256(BUILD_MANIFEST) if build is not None else None,
        "build": build,
        "lock_matches_build": bool(lock_sha and build.get("lockfile_sha256") == lock_sha) if build else None,
        "declared_image_reference": declaration,
        "image_reference_origin": "caller_declaration" if declaration else "unknown",
        "image_digest_verified": False,
        "architecture": platform.machine(),
    }


def environment_report(recipe: Path, *, check_dependencies: bool = False) -> dict:
    report = environment_identity(recipe)
    report["python"] = platform.python_version()
    report["packages"] = {dist.metadata["Name"]: dist.version for dist in importlib.metadata.distributions()}
    report["dependency_check"] = {"status": "not_run"}
    if check_dependencies:
        uv = shutil.which("uv")
        if uv is None:
            msg = "Environment dependency checks require the pinned uv executable"
            raise ContractError(msg)
        result = subprocess.run(  # noqa: S603
            [uv, "pip", "check", "--python", sys.executable], capture_output=True, text=True, check=False
        )
        report["dependency_check"] = {
            "status": "passed" if result.returncode == 0 else "failed",
            "details": (result.stdout + result.stderr).strip(),
        }
    report["errors"] = []
    if report["lock_matches_build"] is False:
        report["errors"].append("Mounted checkout lock differs from the image build; this is a derived environment")
    if report["dependency_check"]["status"] == "failed":
        report["errors"].append("Installed package requirements are incompatible")
    return report


def wheel_identity(path: Path) -> dict:
    """Record a built artifact independently of its mutable filesystem location."""
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"name": path.name, "bytes": path.stat().st_size, "sha256": sha}
