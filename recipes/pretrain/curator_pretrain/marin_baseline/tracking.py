# SPDX-License-Identifier: Apache-2.0
"""Immutable benchmark receipts and per-file labels, outside native input leaves."""

from __future__ import annotations

import os
import platform
import socket
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import canonical_json, digest, file_sha256
from curator_pretrain.core.file_labels import write_file_labels


def save_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("wb") as output:
        output.write(canonical_json(value) + b"\n")
        output.flush()
        os.fsync(output.fileno())
    temporary.replace(path)


def host_info() -> dict:
    import psutil

    return {
        "hostname": socket.gethostname(),
        "system": platform.platform(),
        "python": platform.python_version(),
        "cpu_affinity": psutil.Process().cpu_affinity() if hasattr(psutil.Process(), "cpu_affinity") else None,
        "logical_cpus": os.cpu_count(),
        "memory_bytes": psutil.virtual_memory().total,
    }


class Journal:
    def __init__(self, root: Path, identity: dict, *, started: float | None = None):
        self.root, self.started = root, time.perf_counter() if started is None else started
        self.report = {
            "schema": "marin-cpu-benchmark-v1",
            "identity": identity,
            "host": host_info(),
            "status": "running",
            "steps": [],
            "artifacts": {},
            "cache": "fresh_run_no_step_reuse",
        }
        self.flush()

    def flush(self) -> None:
        self.report["wall_seconds"] = time.perf_counter() - self.started
        save_json(self.root / "run.json", self.report)

    @contextmanager
    def stage(self, name: str, kind: str = "algorithm") -> Iterator[dict]:
        import resource

        started, cpu = time.perf_counter(), time.process_time()
        row = {"name": name, "kind": kind, "status": "running"}
        self.report["steps"].append(row)
        self.flush()
        try:
            yield row
        except BaseException as exc:
            row.update(status="failed", error=f"{type(exc).__name__}: {exc}")
            raise
        else:
            row["status"] = "completed"
        finally:
            row.update(
                wall_seconds=time.perf_counter() - started,
                coordinator_cpu_seconds=time.process_time() - cpu,
                coordinator_peak_rss_native_units=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            )
            self.flush()

    def seal(self, path: Path, metadata: dict) -> dict:
        """Retain native bytes and bind a separate labels file to every Parquet."""
        artifact_id = "marin_" + digest({"run": self.root.name, "path": str(path), "metadata": metadata})
        targets = [
            table.relative_to(path).as_posix()
            for table in sorted(path.rglob("*.parquet"))
            if "labels" not in table.relative_to(path).parts and table.name != "file_label_index.parquet"
        ]
        write_file_labels(
            path, metadata, artifact_id, batch_rows=1024, relative_targets=targets, extra_context=metadata
        )
        files = pq.read_table(path / "file_label_index.parquet").to_pylist()
        manifest = {
            "artifact_id": artifact_id,
            "metadata": metadata,
            "files": files,
            "native_record": str(path / ".artifact.json"),
        }
        save_json(path / "baseline-manifest.json", manifest)
        self.report["artifacts"][str(path.relative_to(self.root))] = {
            "artifact_id": artifact_id,
            "manifest_sha256": file_sha256(path / "baseline-manifest.json"),
            "metadata": metadata,
        }
        self.flush()
        return manifest
