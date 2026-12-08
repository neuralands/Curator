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

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import canonical_json, digest, file_sha256
from curator_pretrain.core.file_labels import CONTEXT_KEY, label_path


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
        files = []
        artifact_id = "marin_" + digest({"run": self.root.name, "path": str(path), "metadata": metadata})
        for table_path in sorted(path.rglob("*.parquet")):
            relative = table_path.relative_to(path).as_posix()
            if relative.startswith("labels/") or relative == "file_label_index.parquet":
                continue
            checksum = file_sha256(table_path)
            labels = path / label_path(relative)
            labels.parent.mkdir(parents=True, exist_ok=True)
            with pq.ParquetFile(table_path) as parquet:
                names = [
                    key
                    for key in parquet.schema_arrow.names
                    if key
                    in {
                        "id",
                        "source_id",
                        "raw_record_id",
                        "raw_locator",
                        "content_id",
                        "decision",
                        "reason",
                        "matched_hashes",
                        "dup_doc",
                    }
                ]
                fallback = pa.table({"target_path": [relative], "target_sha256": [checksum]}) if not names else None
                base_schema = (
                    fallback.schema
                    if fallback is not None
                    else pa.schema([parquet.schema_arrow.field(name) for name in names])
                )
                schema = base_schema.with_metadata(
                    {
                        CONTEXT_KEY: canonical_json(
                            {
                                "schema_version": "file-labels-v1",
                                "artifact_id": artifact_id,
                                "target_path": relative,
                                "target_sha256": checksum,
                                "target_rows": parquet.metadata.num_rows,
                                "artifact_level": metadata.get("level"),
                                "artifact_kind": metadata.get("artifact_kind", "corpus"),
                                "source": metadata.get("source_id"),
                                "source_revision": metadata.get("revision"),
                                "data_types": metadata.get("data_types"),
                                "language": metadata.get("language"),
                                "parents": metadata.get("parents", []),
                                "lineage": metadata.get("lineage"),
                                "representation": "text",
                                "mode": "file" if fallback is not None else "records",
                            }
                        )
                    }
                )
                with pq.ParquetWriter(labels, schema, compression="zstd") as writer:
                    if fallback is not None:
                        writer.write_table(fallback.replace_schema_metadata(schema.metadata))
                    else:
                        for batch in parquet.iter_batches(columns=names, batch_size=1024, use_threads=False):
                            writer.write_table(pa.Table.from_batches([batch]).replace_schema_metadata(schema.metadata))
                count = parquet.metadata.num_rows
            files.append(
                {
                    "target_path": relative,
                    "target_sha256": checksum,
                    "target_rows": count,
                    "labels_path": label_path(relative),
                    "labels_sha256": file_sha256(labels),
                }
            )
        index_schema = pa.schema(
            [
                ("target_path", pa.string()),
                ("target_sha256", pa.string()),
                ("target_rows", pa.int64()),
                ("labels_path", pa.string()),
                ("labels_sha256", pa.string()),
            ]
        )
        pq.write_table(
            pa.Table.from_pylist(files, schema=index_schema), path / "file_label_index.parquet", compression="zstd"
        )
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
