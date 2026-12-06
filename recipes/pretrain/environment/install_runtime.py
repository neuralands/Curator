# SPDX-License-Identifier: Apache-2.0
"""Install the frozen runtime through optional mirrors, retaining canonical sources."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tomllib
import urllib.parse
import urllib.request
from pathlib import Path

from artifact_transport import download_ranges

PYPI_URLS = {
    "https://pypi.org/simple": "https://mirrors.aliyun.com/pypi/simple",
    "https://files.pythonhosted.org/packages/": "https://mirrors.aliyun.com/pypi/packages/",
}
TRANSPORT_URLS = {
    "upstream": {},
    "domestic": PYPI_URLS,
    "tuna": {
        "https://pypi.org/simple": "https://mirrors.tuna.tsinghua.edu.cn/pypi/web/simple",
        "https://files.pythonhosted.org/packages/": "https://mirrors.tuna.tsinghua.edu.cn/pypi/web/packages/",
        "https://marin.community/chatnoir-resiliparse/wheels/": (
            "https://raw.githubusercontent.com/marin-community/chatnoir-resiliparse/gh-pages/wheels/"
        ),
    },
}


def artifact_urls(url: str) -> list[str]:
    mapping = TRANSPORT_URLS.get(os.environ.get("CURATOR_BUILD_TRANSPORT", "upstream"), {})
    for canonical, mirror in mapping.items():
        if url.startswith(canonical):
            return [url.replace(canonical, mirror, 1), url]
    return [url]


def _download_checked(url: str, temporary: Path, expected_sha256: str) -> str:
    with urllib.request.urlopen(url, timeout=90) as response, temporary.open("wb") as out:  # noqa: S310
        shutil.copyfileobj(response, out)
    with temporary.open("rb") as source:
        observed = hashlib.file_digest(source, "sha256").hexdigest()
    if observed != expected_sha256:
        msg = "Downloaded artifact differs from its canonical SHA-256"
        raise ValueError(msg)
    return observed


def retain_artifact(url: str, expected_sha256: str, destination: Path) -> dict:
    """Accept mirror bytes only when they match the canonical artifact digest."""
    last_error: Exception | None = None
    temporary = destination.with_suffix(destination.suffix + ".download")
    for candidate in artifact_urls(url):
        try:
            observed = _download_checked(candidate, temporary, expected_sha256)
            temporary.replace(destination)
        except (OSError, ValueError) as error:
            temporary.unlink(missing_ok=True)
            last_error = error
        else:
            return {"canonical_url": url, "download_url": candidate, "sha256": observed}
    msg = "All checksum-pinned artifact routes failed"
    raise RuntimeError(msg) from last_error


def _local_wheel_lock(text: str, locations: dict[str, str]) -> str:
    """Use uv's local wheel representation instead of remote file:// URLs."""
    local = {}
    for uri in locations.values():
        parsed = urllib.parse.urlsplit(uri)
        if parsed.scheme != "file":
            continue
        path = Path(urllib.parse.unquote(parsed.path))
        if parsed.netloc or not path.is_absolute() or path.suffix != ".whl":
            msg = "Local artifact transport requires an absolute wheel file without a host"
            raise ValueError(msg)
        local[uri] = path
    blocks = re.split(r"(?m)(?=^\[\[package\]\]$)", text)
    for index, block in enumerate(blocks):
        packages = tomllib.loads(block).get("package", [])
        if not packages:
            continue
        wheels = [wheel for wheel in packages[0].get("wheels", []) if wheel.get("url") in local]
        if not wheels:
            continue
        if len(wheels) != 1:
            msg = "Select exactly one cached wheel per frozen package"
            raise ValueError(msg)
        uri = wheels[0]["url"]
        path = local[uri]
        updated, count = re.subn(
            r"(?m)^source = .*?$",
            lambda _match, path=path: f"source = {{ path = {json.dumps(str(path))} }}",
            block,
            count=1,
        )
        if count != 1:
            msg = "A cached wheel must belong to a frozen package source"
            raise ValueError(msg)
        updated = re.sub(
            r"(?ms)^wheels\s*=\s*\[.*?\]",
            lambda match, uri=uri, path=path: match[0].replace(
                f"url = {json.dumps(uri)}", f"filename = {json.dumps(path.name)}"
            ),
            updated,
            count=1,
        )
        blocks[index] = updated
    text = "".join(blocks)
    for uri, path in local.items():
        text = text.replace(f"url = {json.dumps(uri)}", f"path = {json.dumps(str(path))}")
    return text


def _transport_files(original: dict[Path, bytes], mode: str, extra_urls: dict | None = None) -> dict[str, bytes]:
    transport = {}
    mapping = {**(extra_urls or {}), **TRANSPORT_URLS[mode]}
    for path, data in original.items():
        text = data.decode()
        if mapping:
            for canonical, mirror in mapping.items():
                text = text.replace(canonical, mirror)
            restored = text
            for canonical, mirror in mapping.items():
                restored = restored.replace(mirror, canonical)
            if restored.encode() != data:
                msg = "Mirror mapping must change URLs only and be exactly reversible"
                raise ValueError(msg)
        if path.name == "uv.lock" and extra_urls:
            text = _local_wheel_lock(text, extra_urls)
        transport[path.name] = text.encode()
    return transport


def _cached_entry(artifact: dict, cache: Path, output: Path, protected: dict | None) -> dict | None:
    name = urllib.parse.unquote(urllib.parse.urlsplit(artifact["url"]).path.rsplit("/", 1)[-1])
    if not name.endswith(".whl"):
        return None
    candidate = cache / name
    if not candidate.is_file():
        return None
    with candidate.open("rb") as source:
        sha = hashlib.file_digest(source, "sha256").hexdigest()
    if artifact["hash"] != "sha256:" + sha:
        msg = f"Cached artifact differs from the frozen lock: {name}"
        raise ValueError(msg)
    install_uri = candidate.as_uri()
    if protected:
        target = (output / "source-wheels" / name).resolve()
        install_uri = target.as_uri()
        if install_uri not in protected.get("mirror_urls", []):
            return None
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(".download")
        shutil.copyfile(candidate, temporary)
        with temporary.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != protected["sha256"]:
                temporary.unlink()
                msg = "Copied Marin source wheel differs from the pinned archive"
                raise ValueError(msg)
        temporary.replace(target)
    return {
        "canonical_url": artifact["url"],
        "cache_uri": candidate.as_uri(),
        "install_uri": install_uri,
        "sha256": sha,
    }


def _cached_artifacts(here: Path, output: Path) -> tuple[dict, list]:
    location = os.environ.get("CURATOR_BUILD_WHEELHOUSE")
    if not location:
        return {}, []
    cache = Path(location).resolve(strict=True)
    if not cache.is_dir():
        msg = "The build wheelhouse must be an existing directory"
        raise ValueError(msg)
    lock = tomllib.loads((here / "uv.lock").read_text())
    protected = json.loads((here / "marin-baseline.json").read_text())["sources"]
    mapping, receipts = {}, []
    for package in lock["package"]:
        artifacts = [*package.get("wheels", []), *([package["sdist"]] if "sdist" in package else [])]
        for artifact in artifacts:
            receipt = _cached_entry(artifact, cache, output, protected.get(package["name"]))
            if receipt:
                mapping[artifact["url"]] = receipt["install_uri"]
                receipts.append({"package": package["name"], **receipt})
    return mapping, receipts


def _prefetch_binary_wheels(
    here: Path, cached_urls: dict | None = None, *, profile: str = "cuda13"
) -> tuple[dict, list]:
    if os.environ.get("CURATOR_BUILD_PREFETCH_BINARY_WHEELS", "0") != "1":
        return {}, []
    specification = json.loads((here / "image-spec.json").read_text())
    settings = specification["artifact_range_download"]
    baseline = json.loads((here / "marin-baseline.json").read_text())
    sources = dict(baseline["nemo_binary_wheels"]) if profile == "cuda13" else {}
    lock = tomllib.loads((here / "uv.lock").read_text())
    torch = [package for package in lock.get("package", []) if package.get("name") == "torch"]
    if len(torch) != 1 or len(torch[0].get("wheels", [])) != 1:
        msg = "PyTorch prefetch requires exactly one frozen direct wheel"
        raise ValueError(msg)
    wheel = torch[0]["wheels"][0]
    if (
        not isinstance(wheel.get("url"), str)
        or not wheel["url"]
        or wheel["url"] != torch[0].get("source", {}).get("url")
        or not isinstance(wheel.get("hash"), str)
        or not wheel["hash"].startswith("sha256:")
    ):
        msg = "PyTorch prefetch must retain the frozen direct source and SHA-256"
        raise ValueError(msg)
    sources["torch"] = {"url": wheel["url"], "sha256": wheel["hash"].removeprefix("sha256:")}
    cache = Path(os.environ.get("UV_CACHE_DIR", "/opt/build-cache/uv")).parent / "binary-prefetch"
    mapping, receipts = {}, []
    for name, source in sources.items():
        if source["url"] in (cached_urls or {}):
            continue
        destination = cache / urllib.parse.unquote(urllib.parse.urlsplit(source["url"]).path.rsplit("/", 1)[-1])
        receipt = download_ranges(source["url"], destination, source["sha256"], settings)
        receipts.append({"package": name, **receipt})
        mapping[source["url"]] = destination.resolve().as_uri()
        print(json.dumps({"prefetched_binary": name, **receipt}), flush=True)
    return mapping, receipts


def install(
    profile: str, *, notebook: bool = False, directory: Path | None = None, output: Path | None = None
) -> None:
    if profile not in {"cpu", "cuda13"}:
        msg = "Select cpu or cuda13"
        raise ValueError(msg)
    here = directory or Path(__file__).resolve().parent
    output = output or Path("/opt/curator-runtime")
    output.mkdir(parents=True, exist_ok=True)
    mode = os.environ.get("CURATOR_BUILD_TRANSPORT", "upstream")
    if mode not in TRANSPORT_URLS:
        msg = "Build transport must be upstream, domestic, or tuna"
        raise ValueError(msg)
    paths = [here / "uv.lock", here / "pyproject.toml"]
    original = {path: path.read_bytes() for path in paths}
    environment = dict(os.environ)
    cached_urls, cached = _cached_artifacts(here, output)
    binary_urls, prefetched = _prefetch_binary_wheels(here, cached_urls, profile=profile)
    local_urls = {**cached_urls, **binary_urls}
    transport = _transport_files(original, mode, local_urls)
    mapping = TRANSPORT_URLS[mode]
    if mapping:
        environment["UV_DEFAULT_INDEX"] = mapping["https://pypi.org/simple"]
    receipt = {
        "mode": mode,
        "profile": profile,
        "notebook": notebook,
        "build_proxy_present": bool(environment.get("https_proxy") or environment.get("HTTPS_PROXY")),
        "canonical_lock_sha256": hashlib.sha256(original[paths[0]]).hexdigest(),
        "transport_lock_sha256": hashlib.sha256(transport["uv.lock"]).hexdigest(),
        "url_mapping": {**mapping, **local_urls},
        "prefetched_binaries": prefetched,
        "cached_artifacts": cached,
        "versions_and_hashes_unchanged": True,
        "canonical_files_restored": False,
        "completed_commands": 0,
        "status": "failed",
    }
    commands = [
        ["uv", "sync", "--frozen", "--no-default-groups", "--only-group", "build"],
        [
            "uv",
            "sync",
            "--frozen",
            "--no-default-groups",
            "--group",
            "build",
            *(["--group", "notebook"] if notebook else []),
            "--group",
            profile,
            "--no-build-isolation",
        ],
        [
            "uv",
            "build",
            "--wheel",
            "--no-sources",
            "--no-build-isolation",
            "vendor/dupekit",
            "--out-dir",
            str(output / "wheels"),
        ],
    ]
    try:
        for path in paths:
            path.write_bytes(transport[path.name])
        for command in commands:
            subprocess.run(command, cwd=here, env=environment, check=True)  # noqa: S603
            receipt["completed_commands"] += 1
        receipt["status"] = "installed"
    finally:
        for path, data in original.items():
            path.write_bytes(data)
        receipt["canonical_files_restored"] = all(path.read_bytes() == data for path, data in original.items())
        (output / "transport.json").write_text(json.dumps(receipt, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=["cpu", "cuda13"], required=True)
    parser.add_argument("--notebook", action="store_true", help="Include JupyterLab and its kernel for development")
    args = parser.parse_args()
    install(args.profile, notebook=args.notebook)
