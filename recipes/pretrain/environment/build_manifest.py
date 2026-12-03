# SPDX-License-Identifier: Apache-2.0
"""Write observed build provenance after checking the pinned native surface."""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import platform
import subprocess
from pathlib import Path

import dupekit

from curator_pretrain.contracts import file_sha256
from curator_pretrain.dedup import _check_native
from curator_pretrain.environment import wheel_identity


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    repository = here.parents[2]
    native = repository.parent / "curator-pretrain-native/marin"
    source = json.loads((native / "source-identity.json").read_text())
    if any(file_sha256(native / name) != sha for name, sha in source["build_source_files"].items()):
        msg = "Building the native wheel changed pinned sources or Cargo dependency identities"
        raise ValueError(msg)
    _check_native(dupekit)
    commit = subprocess.check_output(["git", "-C", str(repository), "rev-parse", "HEAD"], text=True).strip()  # noqa: S603,S607
    value = {
        "schema_version": "curator-runtime-v1",
        "source_commit": commit,
        "profile": args.profile,
        "python": platform.python_version(),
        "architecture": platform.machine(),
        "lockfile_sha256": file_sha256(here / "uv.lock"),
        "image_spec": json.loads((here / "image-spec.json").read_text()),
        "native_source": source,
        "native_wheels": [wheel_identity(p) for p in sorted((args.output.parent / "wheels").glob("*.whl"))],
        "packages": {p.metadata["Name"]: p.version for p in importlib.metadata.distributions()},
        "image_digest": None,
        "image_digest_note": "A registry assigns the image digest after this build; retain platform publication evidence",
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
