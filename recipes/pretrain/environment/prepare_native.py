# SPDX-License-Identifier: Apache-2.0
"""Prepare checksum-pinned Marin build sources outside the Curator checkout."""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import shutil
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPOSITORY = HERE.parents[2]


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _freeze_versions(extracted: Path, build_version: str) -> None:
    python_project = extracted / "lib/dupekit/pyproject.toml"
    wrapper_metadata = python_project.read_text()
    script = extracted / "scripts/ci/package_release.py"
    spec = importlib.util.spec_from_file_location("marin_package_release", script)
    if spec is None or spec.loader is None:
        msg = "Pinned Marin release helper is missing"
        raise ValueError(msg)
    release = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = release
    spec.loader.exec_module(release)
    version = release.cargo_compatible_version(build_version)
    release._stamp_versions(extracted, release.PACKAGES["dupekit"].build, version)
    python_project.write_text(wrapper_metadata)
    native_project = extracted / "lib/dupekit/rust/pyproject.toml"
    static_metadata, count = re.subn(
        r'^dynamic = \["version"\]$',
        'version = "' + build_version + '"',
        native_project.read_text(),
        count=1,
        flags=re.MULTILINE,
    )
    if count != 1:
        msg = "Pinned native metadata does not have the expected Cargo version declaration"
        raise ValueError(msg)
    native_project.write_text(static_metadata)
    lock = extracted / "lib/dupekit/rust/Cargo.lock"
    updated, count = re.subn(
        r'(\[\[package\]\]\nname = "dupekit-native"\nversion = ")[^"]+("\n)',
        lambda match: match[1] + version + match[2],
        lock.read_text(),
        count=1,
    )
    if count != 1:
        msg = "Pinned Cargo lock does not contain exactly one native root package"
        raise ValueError(msg)
    lock.write_text(updated)


def prepare(destination: Path, archive: Path | None = None) -> dict:
    specification = json.loads((HERE / "native-source.json").read_text())
    destination = destination.absolute()
    if destination.is_symlink() or destination.resolve().is_relative_to(REPOSITORY):
        msg = "Native build sources must be a new, nonsymlink directory outside the repository"
        raise ValueError(msg)
    if destination.exists():
        msg = "Native source destination already exists; use a new directory instead of overwriting it"
        raise FileExistsError(msg)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="native-source-", dir=destination.parent) as scratch:
        temporary = Path(scratch)
        if archive is None:
            archive = temporary / "source.tar.gz"
            with (
                urllib.request.urlopen(specification["archive_url"], timeout=120) as response,  # noqa: S310
                archive.open("xb") as out,
            ):
                shutil.copyfileobj(response, out)
        if sha256(archive) != specification["archive_sha256"]:
            msg = "Marin archive checksum differs from the fixed source specification"
            raise ValueError(msg)
        prefix = "marin-" + specification["marin_commit"] + "/"
        selected = ("lib/dupekit/", "scripts/ci/package_release.py", "LICENSE")
        with tarfile.open(archive) as source:
            members = [
                member
                for member in source.getmembers()
                if member.name.startswith(prefix) and member.name.removeprefix(prefix).startswith(selected)
            ]
            source.extractall(temporary, members=members, filter="data")
        extracted = temporary / prefix.removesuffix("/")
        before = {
            p.relative_to(extracted).as_posix(): sha256(p)
            for p in (extracted / "lib/dupekit").rglob("*")
            if p.is_file()
        }
        _freeze_versions(extracted, specification["build_version"])
        after = {name: sha256(extracted / name) for name in before}
        changes = {name for name in before if before[name] != after[name]}
        allowed = {
            "lib/dupekit/pyproject.toml",
            "lib/dupekit/rust/pyproject.toml",
            "lib/dupekit/rust/Cargo.toml",
            "lib/dupekit/rust/Cargo.lock",
        }
        if changes - allowed:
            msg = "Native preparation changed algorithm sources rather than packaging identity"
            raise ValueError(msg)
        identity = {
            **specification,
            "packaging_changes": {
                name: {"original_sha256": before[name], "build_sha256": after[name]} for name in sorted(changes)
            },
            "build_source_files": after,
        }
        (extracted / "source-identity.json").write_text(json.dumps(identity, indent=2, sort_keys=True) + "\n")
        extracted.rename(destination)
    return identity


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=Path, default=REPOSITORY.parent / "curator-pretrain-native/marin")
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    result = prepare(args.destination, args.archive)
    print(
        json.dumps(
            {
                "directory": str(args.destination),
                "marin_commit": result["marin_commit"],
                "build_version": result["build_version"],
            }
        )
    )


if __name__ == "__main__":
    main()
