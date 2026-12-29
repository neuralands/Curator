# SPDX-License-Identifier: Apache-2.0
"""Run a fresh Product diagnostic and write an independently audited private L2."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Awaitable
from dataclasses import dataclass
from pathlib import Path
from typing import TypeVar

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.orchestration.config import load_config
from curator_pretrain.shared.paths import REPOSITORY

T = TypeVar("T")


@dataclass(frozen=True)
class PrivateExport:
    work: Path
    output: Path

    def report(self, kind: str, **fields: object) -> None:
        # One local append per observation, without holding a file or lock across a Ray task.
        record = {"kind": kind, "epoch": time.time(), **fields}
        line = (json.dumps(record, ensure_ascii=True, allow_nan=False) + "\n").encode()
        with (self.work / "progress.jsonl").open("ab", buffering=0) as stream:
            if stream.write(line) != len(line):
                msg = "Short diagnostic progress write"
                raise OSError(msg)

    async def timed(self, branch: str, operation: Awaitable[T]) -> T:
        self.report("start", branch=branch, a=time.monotonic())
        try:
            result = await operation
        except BaseException:
            self.report("failed", branch=branch, b=time.monotonic())
            raise
        self.report("end", branch=branch, b=time.monotonic())
        return result


def validate(config: dict, work: Path, output: Path) -> None:
    streaming = config.get("streaming", {})
    if (
        config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or config.get("release_approval")
        or streaming.get("gpu_workers") != 1
    ):
        msg = "Private L2 requires a fresh, single-GPU Product diagnostic with cache_mode=off"
        raise ContractError(msg)
    if any(path.is_symlink() for path in (work, output, output.with_name(output.name + ".partial"))):
        msg = "A private destination cannot be a symlink"
        raise ContractError(msg)
    work, output = work.resolve(), output.resolve()
    if (
        any(path.is_relative_to(REPOSITORY) for path in (work, output))
        or work.is_relative_to(output)
        or output.is_relative_to(work)
        or any(path.exists() for path in (work, output, output.with_name(output.name + ".partial")))
    ):
        msg = "Provide separate unused work and L2 destinations outside the repository"
        raise ContractError(msg)


def _execute(config_path: Path, work: Path, output: Path) -> None:
    started = time.monotonic()
    config = load_config(config_path)
    validate(config, work, output)
    work, output = work.resolve(), output.resolve()
    if sys.platform != "linux":
        msg = "Private L2 requires the Curator Linux GPU environment"
        raise ContractError(msg)
    if os.environ.get("RAY_ADDRESS") not in (None, "", "local"):
        msg = "This diagnostic uses a local Ray instance"
        raise ContractError(msg)
    smi = shutil.which("nvidia-smi")
    if not smi:
        msg = "Required GPU management tool not present"
        raise ContractError(msg)
    devices = subprocess.check_output([smi, "--query-gpu=uuid", "--format=csv,noheader"], text=True).splitlines()  # noqa: S603
    active = subprocess.check_output([smi, "--query-compute-apps=pid", "--format=csv,noheader"], text=True).strip()  # noqa: S603
    if len(devices) != 1 or active:
        msg = "Provide an idle one-GPU node"
        raise ContractError(msg)

    from curator_pretrain.orchestration.pipeline import MainPipeline

    work.mkdir(mode=0o700)
    config["tracking_root"] = str(work / "tracking")
    config.setdefault(
        "product_execution",
        {
            "parallel_feed": True,
            "body_cache_bytes": 16 << 30,
            "check_workers": 3,
            "sql_threads": 4,
            "local_join": True,
            "fuzzy_pool": True,
        },
    )
    private = PrivateExport(work, output)
    with (work / "gpu.csv").open("xb") as samples:
        monitor = subprocess.Popen(  # noqa: S603 - resolved nvidia-smi, fixed arguments
            [
                smi,
                "--query-gpu=timestamp,utilization.gpu,memory.used",
                "--format=csv,noheader,nounits",
                "--loop-ms=200",
            ],
            stdout=samples,
        )
        product_start = time.monotonic()
        try:
            private.report("entry", a=product_start, pid=os.getpid())
            pipeline = MainPipeline(config)
            pipeline.private_export = private
            result = pipeline.run("decontam")
            finished = time.monotonic()
            private.report("return", b=finished)
        finally:
            monitor.terminate()
            monitor.wait(timeout=15)
    if (
        not result.get("diagnostic_only")
        or result.get("uncovered_scopes")
        or not result.get("completed_artifacts", {}).get("diagnostic")
    ):
        msg = "Product diagnostic did not finish all approved scopes"
        raise ContractError(msg)
    if not (output / "rehearsal-receipt.json").is_file():
        msg = "Product returned without an audited private L2"
        raise ContractError(msg)
    record = {
        "product_s": finished - product_start,
        "command_to_product_return_s": finished - started,
        "result": result,
    }
    with (work / "result.json").open("x", encoding="utf-8") as handle:
        json.dump(record, handle, indent=2)
    print(f"Product returned with audited private L2 in {record['product_s']:.2f} s")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--l2-output", type=Path, required=True)
    args = parser.parse_args()
    _execute(args.config.resolve(), args.work_dir.absolute(), args.l2_output.absolute())


if __name__ == "__main__":
    main()
