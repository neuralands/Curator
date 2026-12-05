# SPDX-License-Identifier: Apache-2.0
"""Resume bounded publisher ranges and verify the original complete artifact."""

from __future__ import annotations

import concurrent.futures
import hashlib
import http.client
import re
import shutil
import time
import urllib.parse
import urllib.request
from http import HTTPStatus
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


def _range_once(url: str, start: int, stop: int, settings: dict) -> tuple[bytes, int]:
    request = urllib.request.Request(  # noqa: S310
        url, headers={"Range": f"bytes={start}-{stop}", "Accept-Encoding": "identity"}
    )
    with urllib.request.urlopen(request, timeout=settings["timeout_seconds"]) as response:  # noqa: S310
        extent = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("Content-Range", ""))
        if (
            response.status != HTTPStatus.PARTIAL_CONTENT
            or not extent
            or tuple(map(int, extent.group(1, 2))) != (start, stop)
        ):
            msg = "Publisher did not honor the exact artifact range"
            raise ValueError(msg)
        total = int(extent[3])
        if not 0 < total <= settings["max_artifact_bytes"] or stop >= total:
            msg = "Publisher artifact length exceeds the configured bound"
            raise ValueError(msg)
        data = response.read(stop - start + 2)
    if len(data) != stop - start + 1:
        msg = "Incomplete publisher artifact range"
        raise ValueError(msg)
    return data, total


def _range_bytes(url: str, start: int, stop: int, settings: dict) -> tuple[bytes, int]:
    for attempt in range(settings["attempts_per_chunk"]):
        try:
            result = _range_once(url, start, stop, settings)
        except (OSError, ValueError, http.client.HTTPException):
            if attempt + 1 == settings["attempts_per_chunk"]:
                raise
            time.sleep(settings["retry_delay_seconds"] * (attempt + 1))
        else:
            return result
    msg = "Artifact range requires at least one attempt"
    raise ValueError(msg)


def _part(url: str, offset: int, size: int, parts: Path, settings: dict) -> Path:
    stop = min(size, offset + settings["chunk_bytes"]) - 1
    path = parts / f"{offset}.part"
    if path.is_file() and path.stat().st_size == stop - offset + 1:
        return path
    data, total = _range_bytes(url, offset, stop, settings)
    if total != size:
        msg = "Publisher artifact length changed during download"
        raise ValueError(msg)
    temporary = path.with_suffix(".tmp")
    temporary.write_bytes(data)
    temporary.replace(path)
    return path


def _digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def download_ranges(url: str, destination: Path, expected_sha256: str, settings: dict) -> dict:
    """Reuse completed parts; accept the result only at its frozen full-file hash."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" and not (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1"}):
        msg = "Artifact transport requires HTTPS or loopback HTTP"
        raise ValueError(msg)
    if any(not isinstance(value, int) or value < 1 for value in settings.values()):
        msg = "Artifact range settings must be positive integers"
        raise ValueError(msg)
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        msg = "Artifact downloads require a complete SHA-256"
        raise ValueError(msg)
    destination.parent.mkdir(parents=True, exist_ok=True)
    receipt = {"canonical_url": url, "sha256": expected_sha256, "method": "verified_ranges", "settings": settings}
    if destination.is_file() and _digest(destination) == expected_sha256:
        return {**receipt, "bytes": destination.stat().st_size, "cache_hit": True}
    _, size = _range_bytes(url, 0, 0, settings)
    parts = destination.with_name(destination.name + ".parts")
    parts.mkdir(exist_ok=True)
    offsets = range(0, size, settings["chunk_bytes"])
    with concurrent.futures.ThreadPoolExecutor(max_workers=settings["max_workers"]) as pool:
        futures = [pool.submit(_part, url, offset, size, parts, settings) for offset in offsets]
        try:
            paths = [future.result() for future in futures]
        except Exception:
            for future in futures:
                future.cancel()
            raise
    temporary = destination.with_suffix(destination.suffix + ".download")
    with temporary.open("wb") as target:
        for path in paths:
            with path.open("rb") as source:
                shutil.copyfileobj(source, target)
    if temporary.stat().st_size != size or _digest(temporary) != expected_sha256:
        temporary.unlink(missing_ok=True)
        shutil.rmtree(parts)
        msg = "Reassembled artifact differs from its frozen SHA-256"
        raise ValueError(msg)
    temporary.replace(destination)
    shutil.rmtree(parts)
    return {**receipt, "bytes": size, "cache_hit": False}
