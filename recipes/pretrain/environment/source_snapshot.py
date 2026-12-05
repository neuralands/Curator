# SPDX-License-Identifier: Apache-2.0
"""Build and verify a local Git source context without downloading from GitHub."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path


def _git(repository: Path, *arguments: str, data: bytes | None = None) -> bytes:
    executable = shutil.which("git")
    if executable is None:
        msg = "Git is required to verify source snapshots"
        raise FileNotFoundError(msg)
    return subprocess.check_output(  # noqa: S603
        [executable, "-C", str(repository), *arguments], input=data, timeout=180
    )


def validate_snapshot(snapshot: dict, expected_revision: str) -> bytes:
    """Bind the archive tree to the actual Git commit object, not a HEAD label."""
    revision = snapshot["source_commit"]
    tree = snapshot["source_tree"]
    sha = snapshot["archive_sha256"]
    if (
        revision != expected_revision
        or not re.fullmatch(r"[0-9a-f]{40}", revision)
        or not re.fullmatch(r"[0-9a-f]{40}", tree)
        or not re.fullmatch(r"[0-9a-f]{64}", sha)
        or not 0 < snapshot["archive_bytes"] <= 2**31
    ):
        msg = "Source snapshot identities or archive size are invalid"
        raise ValueError(msg)
    commit = base64.b64decode(snapshot["git_commit_object_base64"], validate=True)
    identity = hashlib.sha1(b"commit " + str(len(commit)).encode() + b"\0" + commit).hexdigest()  # noqa: S324
    if identity != revision or not commit.startswith(b"tree " + tree.encode() + b"\n"):
        msg = "Source tree does not belong to the requested real Git commit"
        raise ValueError(msg)
    return commit


def restore(archive: Path, snapshot: dict, repository: Path, expected_revision: str) -> dict:
    """Restore exact tracked bytes, paths and modes as a genuine shallow checkout."""
    commit = validate_snapshot(snapshot, expected_revision)
    with archive.open("rb") as source:
        observed = hashlib.file_digest(source, "sha256").hexdigest()
    if archive.stat().st_size != snapshot["archive_bytes"] or observed != snapshot["archive_sha256"]:
        msg = "Local source archive differs from its recorded SHA-256 or size"
        raise ValueError(msg)
    repository.mkdir(parents=True, exist_ok=True)
    if any(repository.iterdir()):
        msg = "Source destination must be empty; existing checkouts are never overwritten"
        raise ValueError(msg)
    with tempfile.TemporaryDirectory(dir=repository.parent) as temporary:
        parent = Path(temporary)
        with tarfile.open(archive) as bundle:
            if sum(member.size for member in bundle.getmembers()) > 2**32:
                msg = "Source archive exceeds the unpacked 4 GiB limit"
                raise ValueError(msg)
            bundle.extractall(parent, filter="data")
        roots = list(parent.iterdir())
        if len(roots) != 1 or roots[0].is_symlink() or not roots[0].is_dir() or (roots[0] / ".git").exists():
            msg = "Source archive must contain one source directory without Git metadata"
            raise ValueError(msg)
        # Source configuration files include tracked links; dereferencing changes the tree.
        shutil.copytree(roots[0], repository, dirs_exist_ok=True, symlinks=True)
    _git(repository, "init", "-q")
    _git(repository, "add", "--force", "--all")
    observed_tree = _git(repository, "write-tree").decode().strip()
    if observed_tree != snapshot["source_tree"]:
        msg = "Extracted source bytes, paths or modes differ from the recorded Git tree"
        raise ValueError(msg)
    observed_commit = _git(repository, "hash-object", "-t", "commit", "-w", "--stdin", data=commit).decode().strip()
    if observed_commit != expected_revision:
        msg = "Restored Git commit object differs from the requested revision"
        raise ValueError(msg)
    (repository / ".git" / "shallow").write_text(expected_revision + "\n")
    _git(repository, "update-ref", "--no-deref", "HEAD", expected_revision)
    if _git(repository, "status", "--porcelain"):
        msg = "Restored checkout is not clean"
        raise ValueError(msg)
    return {**snapshot, "transport": "verified-local-source-context", "verified": True}


def record(repository: Path, revision: str, output: Path) -> None:
    """Export committed source and the evidence needed for an offline source build."""
    repository, output = repository.resolve(), output.resolve()
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or output.is_relative_to(repository) or output.exists():
        msg = "Use a full Git SHA and a new context directory outside the checkout"
        raise ValueError(msg)
    commit = _git(repository, "cat-file", "commit", revision)
    tree = _git(repository, "rev-parse", revision + "^{tree}").decode().strip()
    output.mkdir(parents=True)
    archive = output / "source.tar.gz"
    _git(repository, "archive", "--format=tar.gz", "--prefix=Curator-source/", "--output", str(archive), revision)
    with archive.open("rb") as source:
        sha = hashlib.file_digest(source, "sha256").hexdigest()
    snapshot = {
        "schema_version": "curator-source-snapshot-v1",
        "source_commit": revision,
        "source_tree": tree,
        "archive_sha256": sha,
        "archive_bytes": archive.stat().st_size,
        "git_commit_object_base64": base64.b64encode(commit).decode(),
    }
    # Fail at export time if archive attributes omitted or rewrote tracked files.
    with tempfile.TemporaryDirectory(dir=output) as temporary:
        restore(archive, snapshot, Path(temporary) / "checkout", revision)
    (output / "source-provenance.json").write_text(json.dumps(snapshot, indent=2) + "\n")
    shutil.copyfile(Path(__file__), output / "source_snapshot.py")
    (output / "wheelhouse").mkdir()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    export = actions.add_parser("record")
    export.add_argument("--repository", type=Path, required=True)
    export.add_argument("--revision", required=True)
    export.add_argument("--output", type=Path, required=True)
    unpack = actions.add_parser("restore")
    unpack.add_argument("--archive", type=Path, required=True)
    unpack.add_argument("--snapshot", type=Path, required=True)
    unpack.add_argument("--repository", type=Path, required=True)
    unpack.add_argument("--revision", required=True)
    unpack.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "record":
        record(args.repository, args.revision, args.output)
    else:
        receipt = restore(args.archive, json.loads(args.snapshot.read_text()), args.repository, args.revision)
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(receipt, indent=2) + "\n")


if __name__ == "__main__":
    main()
