# SPDX-License-Identifier: Apache-2.0
"""Bind a context-free Dockerfile to an explicit source commit and runtime group."""

from __future__ import annotations

import argparse
import re
from pathlib import Path


def render(revision: str, profile: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or profile not in {"cpu", "cuda13"}:
        msg = "A build requires a full Git SHA and the cpu or cuda13 profile"
        raise ValueError(msg)
    template = Path(__file__).with_name("Dockerfile").read_text()
    return template.replace("ARG CURATOR_REVISION\n", f"ARG CURATOR_REVISION={revision}\n", 1).replace(
        "ARG RUNTIME_PROFILE=cpu\n", f"ARG RUNTIME_PROFILE={profile}\n", 1
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        stream.write(render(args.revision, args.profile))


if __name__ == "__main__":
    main()
