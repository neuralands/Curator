# SPDX-License-Identifier: Apache-2.0
"""Bounded driver observations. These files cannot authorize a range, material, or publication."""
from __future__ import annotations

import json
import os
import socket
import threading
import time
from collections import defaultdict

import pyarrow as pa
import pyarrow.parquet as pq


class Observations:
    # Reduce metadata operations for frequent scheduling events. Transaction events retain their own journal.
    buffered = frozenset({"stream_lane", "stream_dependency", "clean_batch_ready", "baseline_batch_ready", "gpu_dispatch",
                          "stream_device", "native_reservation", "stream_consumer", "stream_material"})

    def __init__(self, ledger):
        self.ledger = ledger
        self.path = ledger.root / "observations" / ledger.temp.name
        self.path.mkdir(parents=True)
        self.lock = threading.Lock()
        self.node = socket.gethostname()
        self.zero, self.cpu = getattr(ledger.run, "stream_start", (time.monotonic(), time.process_time()))
        self.run_id = ledger.run.run_id
        self.roles = defaultdict(int)
        self.physical_nodes = defaultdict(int)
        self.workers = set()
        self.attempt = self.path.name
        self.writers, self.pending = {}, defaultdict(list)
        self.bytes = defaultdict(int)
        self.totals = defaultdict(int)
        self.visible = None
        self.max_record = 0
        self.baseline = self.driver_io()

    @staticmethod
    def driver_io():
        from pathlib import Path

        try:
            values = Path("/proc/self/io").read_text().splitlines()
            return {key: int(value) for key, value in (v.split(":") for v in values)}
        except (OSError, ValueError):
            return {}

    @staticmethod
    def process_resources():
        from pathlib import Path

        sample = {"pid": os.getpid(), "node": socket.gethostname(), "io": Observations.driver_io(),
                  "arrow_allocated_bytes": pa.total_allocated_bytes()}
        try:
            sample["open_fds"] = len(os.listdir("/proc/self/fd"))
            for item in Path("/proc/self/status").read_text().splitlines():
                if item.startswith(("VmRSS:", "VmHWM:")):
                    sample[item.split(":")[0] + "_bytes"] = int(item.split()[1])*1024
        except (OSError, ValueError):
            pass
        return sample

    def append(self, name, kind, data):
        line = json.dumps(data, separators=(",", ":"), ensure_ascii=True, default=str)
        row = {"attempt": self.path.name, "node": self.node, "pid": os.getpid(),
               "thread": threading.current_thread().name, "at_s": time.monotonic() - self.zero,
               "unix_ns": time.time_ns(), "event": kind, "fields": line}
        with self.lock:
            self.pending[name].append(row)
            self.bytes[name] += len(line)
            if kind == "result_visible" or (kind=="version_committed" and not self.ledger.run.config.get("pipeline_mode")):
                self.visible = row["at_s"]
            if kind == "clean_batch_ready":
                self.max_record = max(self.max_record, data["max_record_utf8_bytes"])
            if kind == "stream_device":
                self.totals["worker_wall_s"] += data["worker_wall_s"]
                self.totals["physical_calls"] += data["physical_calls"]
            if len(self.pending[name]) >= 512 or self.bytes[name] >= 1024 * 1024:
                self.flush(name)

    def flush(self, name):
        if not self.pending[name]:
            return
        table = pa.Table.from_pylist(self.pending[name])
        if name not in self.writers:
            self.writers[name] = pq.ParquetWriter(self.path / (name + ".partial"), table.schema, compression="zstd")
        self.writers[name].write_table(table)
        self.pending[name].clear()
        self.bytes[name] = 0

    def forbid(self, operation, ref):
        from curator_pretrain.core.contracts import ContractError

        with self.lock:
            self.physical_nodes[operation] += 1
        self.append("io-by-role", "forbidden_node", dict(operation=operation, ref=ref))
        raise ContractError(f"Physical L1 {operation} rejected in the logical path: {ref}")

    def payload(self, owner, artifact, metadata, item, direction, size):
        level = metadata.get("level")
        role = level or metadata.get("material") or metadata.get("artifact_kind", "unclassified")
        if owner != self.run_id:
            role = "historical_" + role
        channel = item["path"].split("/")[0]
        label = "label" in channel or item["path"].endswith(".labels.parquet")
        metric = f"{role.lower()}_{'labels' if label else 'body' if channel == 'data' else channel}_{direction}_bytes"
        with self.lock:
            self.roles[metric] += size
        self.append("io-by-role", "artifact_payload", dict(metric=metric, role=role, direction=direction,
                    channel=channel, path=item["path"], artifact=artifact, owner=owner, size=size,
                    declared_bytes=item["bytes"], scope="commit" if direction=="write" else "verification"))
        if level == "L1" and owner == self.run_id:
            self.forbid("physical_" + direction, artifact)

    def proof(self):
        from curator_pretrain.streaming.contract import ZERO
        from curator_pretrain.core.contracts import ContractError

        with self.lock:
            values = {metric: self.roles.get(metric, 0) for metric in ZERO}
            if any(values.values()) or any(self.physical_nodes.values()):
                raise ContractError("Physical L1 I/O or a forbidden node was observed")
        return values

    def event(self, run_id, event, fields):
        if self.ledger.run.run_id != run_id:
            return False
        if event == "stream_device":
            with self.lock:
                self.workers.add((str(fields.get("node")), str(fields.get("pid")), str(fields.get("uuid"))))
                self.totals["worker_cpu_s"] += fields.get("worker_cpu_s", 0.)
        channel = {
            "dependency_edge":"dependency-edges", "request_queued":"waits", "illegal_dependency":"dependency-edges",
            "wait_start":"waits", "wait_end":"waits", "slot_returned":"waits",
            "stream_dependency":"waits", "native_reservation":"waits", "deadlock":"waits",
            "starvation":"waits", "ray_wait":"waits", "gpu_backpressure":"waits", "stream_lane":"events",
            "branch_pause":"branch-pauses", "result_visible":"events",
            "native_started":"events", "native_failure":"events", "native_pipeline":"events",
            "native_gpu_release_wait":"waits", "stream_actor_failure":"events", "range_dispatched":"events",
            "stream_actor_warmup":"events",
            "narrow_partition":"events", "resource_sample":"resources", "file_lease":"io-by-role",
            "range_count":"id-ranges", "range_ready":"id-ranges", "keys_ready":"id-ranges",
            "registration_receipt":"verification", "verification_failure":"verification",
            "source_end":"events", "baseline_batch_ready":"events", "clean_batch_ready":"events",
            "compute_slot_returned":"events", "commit_backpressure":"waits",
            "mark_partition_ready":"events", "scope_closed":"events", "stream_resources":"events", "gpu_dispatch":"events", "stream_device":"events",
            "wait_df_prefix":"waits", "df_population_bound":"df-key-reuse",
            "df_sample_plan":"df-key-reuse", "df_fold":"df-key-reuse", "key_derivation":"df-key-reuse",
            "l2_partition_staged":"io-by-role", "body_transfer":"io-by-role",
            "raw_read":"io-by-role", "id_mapping":"id-perf", "id_difference":"id-diff",
        }.get(event, "material-events")
        self.append(channel, event, fields)
        return event in self.buffered or channel != "material-events"

    def verify(self, **info):
        self.append("verification", "sha256", info)

    def __enter__(self):
        store = self.ledger.run.store
        self.previous = getattr(store, "stream_observer", None)
        store.stream_observer = self.event
        self.previous_meter = getattr(store, "stream_meter", None)
        store.stream_meter = self
        self.ledger.trace = self
        config=self.ledger.run.config
        plan={}
        if config.get("pipeline_mode"):
            from curator_pretrain.orchestration.plans import describe
            plan=describe(config)
        (self.path / "effective-plan.json").write_text(json.dumps({
            "run":self.run_id, "attempt":self.attempt, "identity":self.ledger.plan,
            "entrypoint": "curator-pretrain run --config <frozen-config> --until "+("dedup" if config.get("test_domain") else "decontam"),"plan":plan,
            "code": store.run_info(self.run_id)["code"], "logical_graph": "logical-dag.json",
            "settings":self.ledger.settings, "routes":{s["source_id"]:s["annotation_routes"]
                   for s in self.ledger.run.config["sources"]},
            "backend":self.ledger.run.config["execution"], "scheduler":"streaming",
        }, sort_keys=True, default=str), encoding="utf-8")
        self.checks = [self.ledger.checks]
        if store._file_checks is not None:
            self.checks.append(store._file_checks)
        self.previous_observers = [checks.observer for checks in self.checks]
        for checks in self.checks:
            checks.observer = self.verify
        return self

    def __exit__(self, kind, exc, tb):
        self.ledger.run.store.stream_observer = self.previous
        self.ledger.run.store.stream_meter = self.previous_meter
        for checks, previous in zip(self.checks, self.previous_observers, strict=True):
            checks.observer = previous
        from curator_pretrain.streaming.contract import ZERO

        duration = time.monotonic() - self.zero
        cpu = time.process_time() - self.cpu
        for field, amount in self.driver_io().items():
            if field in self.baseline:
                self.append("io-by-role", "driver_proc_io", dict(metric=field,
                            value=amount - self.baseline[field], measured=True))
        self.append("io-by-role", "driver_counter", dict(metric="max_record_utf8_bytes",
                    value=self.max_record, measured=True))
        for field in ZERO:
            self.append("io-by-role", "observed_payload", dict(metric=field, value=self.roles.get(field, 0),
                        measured=True, coverage="coordinator_artifact_boundary", end_to_end_verified=False))
        for node in ("physical_reader", "physical_writer", "physical_publish"):
            self.append("io-by-role", "physical_nodes", dict(operation=node, attempts=self.physical_nodes[node],
                        coverage="coordinator_artifact_boundary"))
        logical = self.ledger.counters.get("body_utf8_bytes", 0)
        consumed = self.driver_io()
        self.append("io-by-role", "driver_amplification", {
            "denominator": "candidate_and_reference_clean_body_utf8", "body_bytes": logical,
            **{field: (consumed[field] - self.baseline[field]) / logical
               if logical and field in consumed and field in self.baseline else None
               for field in ("rchar", "wchar", "read_bytes", "write_bytes")}})
        self.append("events", "device_coverage", dict(workers=sorted(self.workers),
                    worker_cpu_s=self.totals["worker_cpu_s"], complete=False))
        for field, amount in self.ledger.counters.items():
            self.append("io-by-role", "driver_counter", dict(metric=field, value=amount, measured=True))
        self.append("material-events", "stream_drained", dict(elapsed_s=duration, driver_cpu_s=cpu,
                    error=kind.__name__ if kind else None, io_peak=self.ledger.io_peak))
        try:
            for name in list(self.pending):
                self.flush(name)
        finally:
            for writer in self.writers.values():
                writer.close()
        for name in self.writers:
            (self.path / (name + ".partial")).replace(self.path / (name + ".parquet"))
        visible = "未发布" if self.visible is None else f"{self.visible:.6f} s"
        status = "调用返回" if kind is None else "异常退出 " + kind.__name__
        summary = (
            "# 逻辑 L1 驱动观测\n\n"
            f"- 运行 {self.ledger.run.run_id}，尝试 {self.path.name}，{status}。\n"
            f"- 从入口开始到本次结果可见为 {visible}，到队列关闭为 {duration:.6f} s。\n"
            f"- 驱动进程 CPU 为 {cpu:.6f} 核秒。设备 Actor 调用累计 {self.totals['worker_wall_s']:.6f} s，"
            f"包含 {self.totals['physical_calls']} 次算子调用。重叠区间不可直接相加。\n"
            "- 计时包含预检。外层运行收尾和报告生成另计。\n"
            "- GPU 内核净时长、设备物理 I/O、逐 ID 对照和计费成本未测。L1 计数覆盖协调器产物边界，不能代替全部进程的物理审计。\n"
        )
        (self.path / "performance.md").write_text(summary, encoding="utf-8")
