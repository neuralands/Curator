# SPDX-License-Identifier: Apache-2.0
"""Write observed build provenance after checking the pinned native surface."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import os
import platform
import shutil
import subprocess
from pathlib import Path

import dupekit
from install_runtime import retain_artifact

from curator_pretrain.core.contracts import file_sha256
from curator_pretrain.infra.environment import marin_baseline_report, wheel_identity
from curator_pretrain.stages.s02_curation.dedup import _check_native


def _retain_native_wheel(output: Path, source: dict) -> None:
    wheel = source["official_native_wheel"]
    destination = output / wheel["url"].rsplit("/", 1)[-1]
    output.mkdir(parents=True, exist_ok=True)
    if not destination.exists():
        cached = output.parent / "source-wheels" / destination.name
        if cached.is_file() and file_sha256(cached) == wheel["sha256"]:
            shutil.copyfile(cached, destination)
            receipt = {"canonical_url": wheel["url"], "download_url": cached.as_uri(), "sha256": wheel["sha256"]}
        else:
            receipt = retain_artifact(wheel["url"], wheel["sha256"], destination)
        (output / "native-download.json").write_text(json.dumps(receipt, indent=2) + "\n")
    if file_sha256(destination) != wheel["sha256"]:
        msg = "Retained native wheel differs from the verified official artifact"
        raise ValueError(msg)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    repository = here.parents[2]
    specification = json.loads((here / "image-spec.json").read_text())
    python_series = ".".join(platform.python_version_tuple()[:2])
    if python_series != specification["python_series"] or platform.machine() != "x86_64":
        msg = "Runtime requires the supported Python series and Linux amd64 wheel ABI"
        raise ValueError(msg)
    source = json.loads((here / "native-wheel.json").read_text())
    _check_native(dupekit)
    packages = {p.metadata["Name"]: p.version for p in importlib.metadata.distributions()}
    baseline = marin_baseline_report(here.parent, packages)
    if baseline["errors"]:
        raise ValueError("; ".join(baseline["errors"]))
    _retain_native_wheel(args.output.parent / "wheels", source)
    wheels = sorted((args.output.parent / "wheels").glob("*.whl"))
    expected_wheels = {"marin_dupekit", "marin_dupekit_native"}
    if len(wheels) != len(expected_wheels) or {p.name.split("-")[0] for p in wheels} != expected_wheels:
        msg = "The build must retain exactly the pinned Python and native dupekit wheels"
        raise ValueError(msg)
    commit = subprocess.check_output(["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip()  # noqa: S603,S607
    transport_path = args.output.parent / "transport.json"
    value = {
        "schema_version": "curator-runtime-v1",
        "source_commit": commit,
        "profile": args.profile,
        "python": platform.python_version(),
        "architecture": platform.machine(),
        "lockfile_sha256": file_sha256(here / "uv.lock"),
        "marin_baseline": baseline,
        "marin_baseline_sha256": baseline["baseline_sha256"],
        "image_spec": specification,
        "declared_base_image": os.environ.get("CURATOR_BUILD_BASE_IMAGE", specification["python_image"]),
        "debian_suite": os.environ.get("CURATOR_BUILD_DEBIAN_SUITE", "bookworm"),
        "transport": json.loads(transport_path.read_text()) if transport_path.is_file() else None,
        "build_tools": {
            tool: subprocess.check_output([tool, "--version"], text=True).strip()  # noqa: S603
            for tool in ("uv",)
        },
        "native_source": source,
        "native_wheels": [wheel_identity(p) for p in wheels],
        "packages": packages,
        "image_digest": None,
        "image_digest_note": "A registry assigns the image digest after this build; retain platform publication evidence",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
