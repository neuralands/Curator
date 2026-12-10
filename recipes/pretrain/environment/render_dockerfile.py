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


def _with_mirror_transport(template: str, domestic_mirrors: bool, tuna_mirrors: bool) -> str:
    if domestic_mirrors and tuna_mirrors:
        msg = "Select one mirror transport: domestic or tuna"
        raise ValueError(msg)
    if not (domestic_mirrors or tuna_mirrors):
        return template
    debian_host = "https://mirrors.tuna.tsinghua.edu.cn" if tuna_mirrors else "https://mirrors.aliyun.com"
    pypi_base = debian_host + ("/pypi/web/packages" if tuna_mirrors else "/pypi/packages")
    transport = "tuna" if tuna_mirrors else "domestic"
    replacements = {
        "ARG DEBIAN_MIRROR=https://snapshot.debian.org/archive/debian/20261203T000000Z": f"ARG DEBIAN_MIRROR={debian_host}/debian",
        "ARG DEBIAN_SECURITY_MIRROR=https://snapshot.debian.org/archive/debian-security/20261203T000000Z": f"ARG DEBIAN_SECURITY_MIRROR={debian_host}/debian-security",
        "ARG PYPI_ARTIFACT_BASE=https://files.pythonhosted.org/packages": f"ARG PYPI_ARTIFACT_BASE={pypi_base}",
        "ARG BUILD_TRANSPORT=upstream": f"ARG BUILD_TRANSPORT={transport}",
    }
    for original, replacement in replacements.items():
        template = template.replace(original, replacement, 1)
    return template


def render(  # noqa: PLR0913, C901
    revision: str,
    profile: str,
    *,
    python_image: str | None = None,
    debian_suite: str = "bookworm",
    crater_mirror: bool = False,
    domestic_mirrors: bool = False,
    tuna_mirrors: bool = False,
    crater_egress_proxy: bool = False,
    apt_force_ipv4: bool = False,
    prefetch_binary_wheels: bool = False,
    notebook: bool = False,
    local_source: bool = False,
) -> str:
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or profile not in {"cpu", "cuda13"}:
        msg = "A build requires a full Git SHA and the cpu or cuda13 profile"
        raise ValueError(msg)
    template = Path(__file__).with_name("Dockerfile").read_text()
    if local_source:
        start = template.index('RUN test -n "$CURATOR_REVISION"')
        end = template.index("WORKDIR /opt/Curator/recipes/pretrain/environment", start)
        template = (
            template[:start]
            + (
                "COPY source.tar.gz source-provenance.json source_snapshot.py /tmp/curator-source/\n"
                "RUN python /tmp/curator-source/source_snapshot.py restore "
                "--archive /tmp/curator-source/source.tar.gz "
                "--snapshot /tmp/curator-source/source-provenance.json "
                '--repository /opt/Curator --revision "$CURATOR_REVISION" '
                "--report /opt/curator-runtime/source-archive.json && rm -rf /tmp/curator-source\n"
                "COPY wheelhouse/ /opt/build-cache/wheelhouse/\n"
                "ENV CURATOR_BUILD_WHEELHOUSE=/opt/build-cache/wheelhouse\n"
            )
            + template[end:]
        )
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
    template = _with_mirror_transport(template, domestic_mirrors, tuna_mirrors)
    if crater_egress_proxy:
        template = _with_crater_proxy(template, crater_mirror)
    if apt_force_ipv4:
        template = template.replace("apt-get ", "apt-get -o Acquire::ForceIPv4=true ")
    template = template.replace(
        "ARG PREFETCH_BINARY_WHEELS=0", f"ARG PREFETCH_BINARY_WHEELS={int(prefetch_binary_wheels)}", 1
    )
    if notebook:
        msg = "Jupyter is outside the L0-L2 runtime; notebook=True is no longer supported"
        raise ValueError(msg)
    template = template.replace("ARG DEBIAN_SUITE=bookworm\n", "ARG DEBIAN_SUITE=" + debian_suite + "\n", 1)
    return template.replace("ARG CURATOR_REVISION\n", f"ARG CURATOR_REVISION={revision}\n", 1).replace(
        "ARG RUNTIME_PROFILE=cuda13\n", f"ARG RUNTIME_PROFILE={profile}\n", 1
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--local-source",
        action="store_true",
        help="Use a verified local source context; requires a real Docker build context",
    )
    parser.add_argument("--python-image", help="Platform-readable Python 3.12 base, including its sha256 digest")
    parser.add_argument(
        "--notebook", action="store_true", help="Deprecated; rejected because Jupyter is outside the L0-L2 runtime"
    )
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
        "--tuna-mirrors",
        action="store_true",
        help="Use TUNA Debian/PyPI and the exact Marin wheel from its official GitHub branch; no Aliyun downloads",
    )
    parser.add_argument(
        "--prefetch-binary-wheels",
        action="store_true",
        help="Prefetch the frozen PyTorch wheel and cuda13 NVIDIA binaries with verified ranges before uv sync",
    )
    parser.add_argument(
        "--apt-force-ipv4",
        action="store_true",
        help="Restrict build-time APT downloads to IPv4 when the build network has no IPv6 route",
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
                tuna_mirrors=args.tuna_mirrors,
                crater_egress_proxy=args.crater_egress_proxy,
                apt_force_ipv4=args.apt_force_ipv4,
                prefetch_binary_wheels=args.prefetch_binary_wheels,
                notebook=args.notebook,
                local_source=args.local_source,
            )
        )


if __name__ == "__main__":
    main()
