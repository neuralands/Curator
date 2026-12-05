# SPDX-License-Identifier: Apache-2.0
"""Bind a context-free Dockerfile to an explicit source commit and runtime group."""

from __future__ import annotations

import argparse
import re
from pathlib import Path


def _with_crater_proxy(template: str, crater_mirror: bool) -> str:
    if not crater_mirror:
        msg = "The platform egress proxy is only available for Crater builds"
        raise ValueError(msg)
    for name in ("http_proxy", "https_proxy"):
        template = template.replace(f"ARG {name}\n", f"ARG {name}=http://127.0.0.1:17892\n")
    return template


def render(  # noqa: PLR0913
    revision: str,
    profile: str,
    *,
    python_image: str | None = None,
    debian_suite: str = "bookworm",
    crater_mirror: bool = False,
    domestic_mirrors: bool = False,
    crater_egress_proxy: bool = False,
) -> str:
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or profile not in {"cpu", "cuda13"}:
        msg = "A build requires a full Git SHA and the cpu or cuda13 profile"
        raise ValueError(msg)
    template = Path(__file__).with_name("Dockerfile").read_text()
    if crater_mirror:
        if python_image is not None:
            msg = "Select either the Crater mirror or an explicit digest-pinned base"
            raise ValueError(msg)
        # Crater's documented proxy resolves this literal FROM; record its tag honestly.
        template = re.sub(r"^ARG PYTHON_IMAGE=.*$", "ARG PYTHON_IMAGE=python:3.12-slim", template, flags=re.MULTILINE)
        template = template.replace("FROM ${PYTHON_IMAGE}", "FROM python:3.12-slim")
        debian_suite = "trixie"
    elif python_image is not None:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_./:-]*@sha256:[0-9a-f]{64}", python_image):
            msg = "A platform Python base must have an explicit sha256 digest without credentials"
            raise ValueError(msg)
        template = re.sub(r"^ARG PYTHON_IMAGE=.*$", "ARG PYTHON_IMAGE=" + python_image, template, flags=re.MULTILINE)
    if debian_suite not in {"bookworm", "trixie"}:
        msg = "The verified Debian suite must be bookworm or trixie"
        raise ValueError(msg)
    if domestic_mirrors:
        replacements = {
            "ARG DEBIAN_MIRROR=https://snapshot.debian.org/archive/debian/20261203T000000Z": "ARG DEBIAN_MIRROR=https://mirrors.aliyun.com/debian",
            "ARG DEBIAN_SECURITY_MIRROR=https://snapshot.debian.org/archive/debian-security/20261203T000000Z": "ARG DEBIAN_SECURITY_MIRROR=https://mirrors.aliyun.com/debian-security",
            "ARG PYPI_ARTIFACT_BASE=https://files.pythonhosted.org/packages": "ARG PYPI_ARTIFACT_BASE=https://mirrors.aliyun.com/pypi/packages",
            "ARG BUILD_TRANSPORT=upstream": "ARG BUILD_TRANSPORT=domestic",
        }
        for original, replacement in replacements.items():
            template = template.replace(original, replacement, 1)
    if crater_egress_proxy:
        template = _with_crater_proxy(template, crater_mirror)
    template = template.replace("ARG DEBIAN_SUITE=bookworm\n", "ARG DEBIAN_SUITE=" + debian_suite + "\n", 1)
    return template.replace("ARG CURATOR_REVISION\n", f"ARG CURATOR_REVISION={revision}\n", 1).replace(
        "ARG RUNTIME_PROFILE=cuda13\n", f"ARG RUNTIME_PROFILE={profile}\n", 1
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--python-image", help="Platform-readable Python 3.12.16 base, including its sha256 digest")
    parser.add_argument(
        "--crater-mirror",
        action="store_true",
        help="Use Crater's documented literal python:3.12-slim mirror; verify Python/suite and publish a fixed digest",
    )
    parser.add_argument("--debian-suite", choices=["bookworm", "trixie"], default="bookworm")
    parser.add_argument(
        "--domestic-mirrors",
        action="store_true",
        help="Use checksum-verified PyPI mirror transport and domestic Debian repositories",
    )
    parser.add_argument(
        "--crater-egress-proxy",
        action="store_true",
        help="Use the platform-provided local HTTP proxy during build RUN commands only",
    )
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        stream.write(
            render(
                args.revision,
                args.profile,
                python_image=args.python_image,
                debian_suite=args.debian_suite,
                crater_mirror=args.crater_mirror,
                domestic_mirrors=args.domestic_mirrors,
                crater_egress_proxy=args.crater_egress_proxy,
            )
        )


if __name__ == "__main__":
    main()
