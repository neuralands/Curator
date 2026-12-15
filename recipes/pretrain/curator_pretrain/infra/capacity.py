# SPDX-License-Identifier: Apache-2.0
"""Estimate engineering envelopes from observed rows, files and worker memory."""

from __future__ import annotations

import io
import json
import math
from collections import Counter
from pathlib import Path

import fsspec
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s01_normalize.raw_formats import raw_layout


class Sizes:
    """A bounded histogram. Quantiles are power-of-two upper edges; maximum is exact."""

    def __init__(self):
        self.count = self.total = self.maximum = 0
        self.bins = Counter()

    def add(self, n):
        self.count += 1
        self.total += n
        self.maximum = max(self.maximum, n)
        self.bins[(n - 1).bit_length() if n else -1] += 1

    def report(self):
        result = {"count": self.count, "total": self.total, "maximum": self.maximum}
        for percent in (50, 95, 99):
            target = math.ceil(self.count * percent / 100)
            seen = 0
            for position, count in sorted(self.bins.items()):
                seen += count
                if seen >= target:
                    result[f"p{percent}_upper"] = min(self.maximum, 1 << position) if position >= 0 else 0
                    break
        return result


def _line_records(kind: str, source: dict) -> bool:
    return kind == "jsonl" or (kind == "json" and source["reader"]["json_mode"] == "lines")


def _rows(path, cap, source):
    kind, codec = raw_layout(path)
    if (kind, codec) == ("parquet", None):
        with pq.ParquetFile(path) as parquet:
            remain = cap
            for batch in parquet.iter_batches(batch_size=min(32, cap) if cap > 0 else 32, use_threads=False):
                for row in batch.to_pylist():
                    yield row, len(json.dumps(row, ensure_ascii=True, default=str).encode())
                    remain -= 1
                    if remain == 0:
                        return
    elif _line_records(kind, source):
        maximum = source["reader"]["max_record_bytes"]
        with fsspec.open(str(path), "rb", compression=codec) as raw, io.BufferedReader(raw) as stream:
            count = 0
            while line := stream.readline(maximum + 1):
                size = len(line)
                row = None
                if size <= maximum:
                    try:
                        row = json.loads(line) if line.strip() else {}
                    except (ValueError, UnicodeError):
                        pass
                else:
                    # Measure an oversized logical row without accumulating its entire body.
                    while not line.endswith(b"\n") and (line := stream.readline(1024 * 1024)):
                        size += len(line)
                yield row, size
                count += 1
                if count == cap:
                    return


def profile_source(source, *, cap, host_bytes, workers, peak_factor, device_bytes, device_factor):
    records, body, chars, files, physical, groups = (Sizes() for _ in range(6))
    unsupported = []
    for filename in source["files"]:
        path = Path(filename)
        physical.add(path.stat().st_size)
        kind, codec = raw_layout(path)
        encoded = 0
        if (kind, codec) == ("parquet", None):
            with pq.ParquetFile(path) as f:
                for i in range(f.num_row_groups):
                    size = f.metadata.row_group(i).total_byte_size
                    groups.add(size)
                    encoded += size
        elif not _line_records(kind, source):
            unsupported.append(str(path))
            continue
        total = 0
        for row, n in _rows(path, cap, source):
            records.add(n)
            total += n
            text = row.get(source.get("text_field", "text")) if isinstance(row, dict) else None
            if isinstance(text, str):
                body.add(len(text.encode("utf-8")))
                chars.add(len(text))
        files.add(max(encoded, total))
    row_cap = source["reader"]["max_record_bytes"]
    file_cap = source["reader"]["max_decoded_bytes"]
    host_window = int(host_bytes // workers / peak_factor) if peak_factor and host_bytes else None
    device_window = int(device_bytes // device_factor) if device_factor and device_bytes else None
    return {
        "sample": "census" if cap == -1 and not unsupported else "prefix_per_file_or_partial_formats",
        "max_profile_rows_per_file": cap,
        "unsupported_files": unsupported,
        "record_bytes": records.report(),
        "raw_text_utf8_bytes": body.report(),
        "raw_text_codepoints": chars.report(),
        "physical_file_bytes": physical.report(),
        "row_group_encoded_bytes": groups.report(),
        "observed_file_budget_bytes": files.report(),
        "max_record_bytes": row_cap,
        "max_decoded_bytes": file_cap,
        "record_cap_exceeded": records.maximum > row_cap,
        "file_cap_exceeded": files.maximum > file_cap,
        "host_decoded_window_bytes": host_window,
        "worst_case_rows_per_worker": host_window // row_cap if host_window else None,
        "gpu_text_window_bytes": device_window,
        "largest_observed_text_fits": device_window >= body.maximum if device_window and body.count else None,
    }


def estimate(config, *, rows_per_file, corpus_bytes, host_bytes, workers, peak_factor, device_bytes, device_factor):
    if (
        rows_per_file < -1
        or workers <= 0
        or min(host_bytes, device_bytes, corpus_bytes) < 0
        or any(not math.isfinite(x) or x < 0 or 0 < x < 1 for x in (peak_factor, device_factor))
    ):
        msg = "Capacity inputs require a positive worker count, nonnegative bytes and measured growth factors >= 1"
        raise ContractError(msg)
    if rows_per_file == 0:
        return {"status": "footer_only", "corpus_bytes": corpus_bytes}
    result = {
        s["source_id"]: profile_source(
            s,
            cap=rows_per_file,
            host_bytes=host_bytes,
            workers=workers,
            peak_factor=peak_factor,
            device_bytes=device_bytes,
            device_factor=device_factor,
        )
        for s in config["sources"]
    }
    physical = sum(v["physical_file_bytes"]["total"] for v in result.values())
    return {
        "status": "profiled",
        "sources": result,
        "corpus_bytes": corpus_bytes,
        "physical_bytes_measured": physical,
        "size_ratio": corpus_bytes / physical if corpus_bytes and physical else None,
        "host_bytes_available": host_bytes,
        "concurrent_workers": workers,
        "measured_host_peak_factor": peak_factor,
        "device_bytes_available_after_resident_state": device_bytes,
        "measured_device_peak_factor": device_factor,
        "estimated_original_files": math.ceil(
            sum(len(s["files"]) for s in config["sources"]) * corpus_bytes / physical
        )
        if physical and corpus_bytes
        else None,
        "physical_byte_equivalent_packs": math.ceil(corpus_bytes / config["execution"]["raw_task_bytes"])
        if corpus_bytes and config["execution"].get("raw_task_bytes")
        else None,
        "per_worker_decoded_bytes": config["execution"]["batch_decoded_bytes"],
        "per_node_spill_ceiling_bytes": config["execution"]["spill_quota_bytes"] * workers,
        "seconds_at_target_scale": None,
    }
