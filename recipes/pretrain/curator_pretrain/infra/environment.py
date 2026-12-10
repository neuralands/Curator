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
import tomllib
import urllib.parse
from pathlib import Path

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name

from curator_pretrain.core.contracts import ContractError, file_sha256

BUILD_MANIFEST = Path("/opt/curator-runtime/build.json")
MAX_MANIFEST_BYTES = 1_048_576


def environment_identity(recipe: Path) -> dict:
    lock = recipe / "environment/uv.lock"
    baseline = recipe / "environment/marin-baseline.json"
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
    baseline_sha = file_sha256(baseline) if baseline.is_file() else None
    return {
        "schema_version": "curator-runtime-v1",
        "lockfile_sha256": lock_sha,
        "marin_baseline_sha256": baseline_sha,
        "baseline_matches_build": bool(baseline_sha and build.get("marin_baseline_sha256") == baseline_sha)
        if build
        else None,
        "build_manifest_sha256": file_sha256(BUILD_MANIFEST) if build is not None else None,
        "build": build,
        "lock_matches_build": bool(lock_sha and build.get("lockfile_sha256") == lock_sha) if build else None,
        "declared_image_reference": declaration,
        "image_reference_origin": "caller_declaration" if declaration else "unknown",
        "image_digest_verified": False,
        "architecture": platform.machine(),
    }


def _verified_installed_wheel(name: str, source: dict) -> bool:
    distribution = importlib.metadata.distribution(name)
    direct = distribution.read_text("direct_url.json")
    identity = json.loads(direct) if direct else {}
    archive = identity.get("archive_info", {})
    sha = archive.get("hashes", {}).get("sha256") or archive.get("hash", "").removeprefix("sha256=")
    if identity.get("url") not in {source["url"], *source.get("mirror_urls", [])} or (sha and sha != source["sha256"]):
        return False
    if identity["url"].startswith("file:"):
        archive_path = Path(urllib.parse.unquote(urllib.parse.urlsplit(identity["url"]).path))
        if (
            archive_path.resolve() != archive_path
            or not archive_path.is_file()
            or file_sha256(archive_path) != source["sha256"]
        ):
            return False
    payloads = source.get("installed_files", {})
    if not payloads:
        return sha == source["sha256"]
    # uv may omit archive_info hashes; compare actual files to the fixed wheel.
    return all(
        (path := Path(distribution.locate_file(relative))).is_file() and file_sha256(path) == expected_sha
        for relative, expected_sha in payloads.items()
    )


def _installed_baseline_errors(here: Path, baseline: dict, expected: dict, packages: dict[str, str]) -> list[str]:
    observed = {canonicalize_name(name): value for name, value in packages.items()}
    project = tomllib.loads((here / "pyproject.toml").read_text())["project"]
    requirements = [Requirement(text) for text in project["dependencies"]]
    required = {canonicalize_name(requirement.name) for requirement in requirements}
    errors = [f"Required runtime package missing: {name}" for name in sorted(required - observed.keys())]
    if f"{sys.version_info.major}.{sys.version_info.minor}" != baseline["python_series"]:
        errors.append(f"The Marin data runtime requires Python {baseline['python_series']}.x")
    for requirement in requirements:
        version = observed.get(canonicalize_name(requirement.name))
        if version is not None and version not in requirement.specifier:
            errors.append(f"Runtime requires {requirement}; installed {version}")
    for name, specifier in expected.items():
        version = observed.get(canonicalize_name(name))
        if version is not None and version not in SpecifierSet(specifier):
            errors.append(
                f"Installed package differs from the L0-L2 compatibility policy: {name}={version}, requires {specifier}"
            )
    for name, source in baseline["sources"].items():
        if canonicalize_name(name) in observed and not _verified_installed_wheel(name, source):
            errors.append(f"Installed {name} is not the verified Marin wheel; reinstall from the frozen runtime lock")
    return errors


def _nvidia_binary_errors(locked: dict[str, list[dict]], baseline: dict) -> list[str]:
    errors = []
    for name, source in baseline.get("nemo_binary_wheels", {}).items():
        matches = locked.get(canonicalize_name(name), [])
        if (
            len(matches) != 1
            or matches[0]["version"] != source["version"]
            or matches[0]["source"].get("registry") != source["index"]
            or not any(
                wheel["url"] == source["url"] and wheel["hash"] == "sha256:" + source["sha256"]
                for wheel in matches[0].get("wheels", [])
            )
        ):
            errors.append(f"Lock must use the verified NVIDIA binary wheel, not a PyPI build stub: {name}")
    return errors


def _editable_source_errors(here: Path, locked: dict[str, list[dict]], observed: dict[str, str]) -> list[str]:
    errors = []
    for name, entries in locked.items():
        for entry in entries:
            if "version" in entry or name not in observed:
                continue
            relative = entry.get("source", {}).get("editable")
            direct = importlib.metadata.distribution(name).read_text("direct_url.json")
            identity = json.loads(direct) if direct else {}
            if (
                not relative
                or identity.get("url") != (here / relative).resolve().as_uri()
                or identity.get("dir_info", {}).get("editable") is not True
            ):
                errors.append(f"Unversioned package must resolve to the locked editable source: {name}")
    return errors


def marin_baseline_report(recipe: Path, packages: dict[str, str] | None = None) -> dict:
    """Check semantic dependencies and the selected release, not Marin's workspace lock."""
    here = recipe / "environment"
    baseline = json.loads((here / "marin-baseline.json").read_text())
    lock = tomllib.loads((here / "uv.lock").read_text())
    locked: dict[str, list[dict]] = {}
    for package in lock["package"]:
        locked.setdefault(canonicalize_name(package["name"]), []).append(package)
    expected = dict(baseline["semantic_requirements"])
    expected.update({name: value["specifier"] for name, value in baseline["runtime_compatibility"].items()})
    errors = []
    errors.extend(
        f"Required semantic dependency missing from the runtime lock: {name}"
        for name in baseline["semantic_requirements"]
        if canonicalize_name(name) not in locked
    )
    errors.extend(
        f"Vendored Marin binding differs from the frozen source: {relative}"
        for relative, expected_sha in baseline.get("vendored_source_files", {}).items()
        if not (here / relative).is_file() or file_sha256(here / relative) != expected_sha
    )
    for name, specifier in expected.items():
        for package in locked.get(canonicalize_name(name), []):
            if package["version"] not in SpecifierSet(specifier):
                errors.append(
                    f"Lock differs from the L0-L2 compatibility policy: {name}={package['version']}, requires {specifier}"
                )
    for name, source in baseline["sources"].items():
        matches = locked.get(canonicalize_name(name), [])
        if (
            len(matches) != 1
            or matches[0]["version"] != source["version"]
            or matches[0]["source"].get("url") != source["url"]
            or {wheel["hash"] for wheel in matches[0].get("wheels", [])} != {"sha256:" + source["sha256"]}
        ):
            errors.append(f"Lock does not use the verified Marin source wheel: {name}")
    errors.extend(_nvidia_binary_errors(locked, baseline))
    if packages is not None:
        errors.extend(_installed_baseline_errors(here, baseline, expected, packages))
        observed = {canonicalize_name(name): value for name, value in packages.items()}
        errors.extend(_editable_source_errors(here, locked, observed))
        errors.extend(
            f"Installed {name}={observed[name]} differs from the frozen runtime lock"
            for name, entries in locked.items()
            if name in observed
            and any("version" in entry for entry in entries)
            and observed[name] not in {entry["version"] for entry in entries if "version" in entry}
        )
    return {
        "status": "failed" if errors else "passed",
        "alignment": "marin-behavior",
        "marin_commit": baseline["marin_commit"],
        "reference_lockfile_sha256": baseline["reference_lock_sha256"],
        "baseline_sha256": file_sha256(here / "marin-baseline.json"),
        "installed_packages_checked": packages is not None,
        "errors": errors,
    }


def environment_report(recipe: Path, *, check_dependencies: bool = False) -> dict:
    report = environment_identity(recipe)
    report["python"] = platform.python_version()
    report["packages"] = {dist.metadata["Name"]: dist.version for dist in importlib.metadata.distributions()}
    report["runtime_policy"] = runtime_policy_report(recipe, report["packages"])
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
    report["errors"] = list(report["runtime_policy"]["errors"])
    if report["lock_matches_build"] is False:
        report["errors"].append("Mounted checkout lock differs from the image build; this is a derived environment")
    if report["dependency_check"]["status"] == "failed":
        report["errors"].append("Installed package requirements are incompatible")
    return report


def runtime_policy_report(
    recipe: Path, packages: dict[str, str], *, gpu: bool | None = None, cpu_reference: bool = False
) -> dict:
    """Check native capability requirements; the historical Marin lock is not policy."""
    runtime = tomllib.loads((recipe / "environment/pyproject.toml").read_text())
    native = tomllib.loads((recipe.parents[1] / "pyproject.toml").read_text())
    project = tomllib.loads((recipe / "pyproject.toml").read_text())
    observed = {canonicalize_name(key): value for key, value in packages.items()}
    if gpu is None:
        gpu = "cudf-cu13" in observed
    requirements = [
        *runtime["project"]["dependencies"],
        *project["project"]["dependencies"],
        *native["project"]["dependencies"],
    ]
    if gpu:
        requirements.extend(native["project"]["optional-dependencies"]["deduplication_cuda13"])
        requirements.extend(value for value in runtime["dependency-groups"]["cuda13"] if isinstance(value, str))
    if cpu_reference:
        requirements.extend(runtime["dependency-groups"]["cpu_reference"])
    errors = []
    for text in requirements:
        requirement = Requirement(text)
        if requirement.marker is not None and not requirement.marker.evaluate():
            continue
        name = canonicalize_name(requirement.name)
        version = observed.get(name)
        if version is None:
            errors.append(f"Required capability package missing: {name}")
        elif version not in requirement.specifier:
            errors.append(f"Runtime requires {requirement}; installed {version}")
    return {
        "status": "failed" if errors else "passed",
        "policy": "nemo-native-marin-decon-v1",
        "gpu_checked": gpu,
        "cpu_reference_checked": cpu_reference,
        "errors": sorted(set(errors)),
    }


def wheel_identity(path: Path) -> dict:
    """Record a built artifact independently of its mutable filesystem location."""
    with path.open("rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"name": path.name, "bytes": path.stat().st_size, "sha256": sha}
