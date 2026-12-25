# SPDX-License-Identifier: Apache-2.0
"""Run a fresh Product diagnostic and write an independently audited private L2."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.orchestration.config import load_config
from curator_pretrain.shared.paths import REPOSITORY

PROFILE_SWITCHES = (
    "CPU_BUDGET",
    "EVAL_GROUP",
    "FUZZY_POOL",
    "CUDF_DF",
    "CUDF_VOTE",
    "MARK_GROUP",
    "KEY_HANDOFF",
    "FUZZY_FINAL_POOL",
    "RAW_AUDIT_PARALLEL",
    "RAW_AUDIT_LATE",
    "DF_PREFETCH",
    "DF_SMALL_CPU",
    "RESIDENT_DEDUP",
    "FEED_DIGEST_REUSE",
    "MARK_PACKED_PLAN",
    "RECONCILE_THREADS",
    "WIDE_FEATURES",
    "MATERIAL_PARENT_LEASE",
    "SIGN_PARALLEL",
    "FUZZY_OVERLAP",
    "EXTENDED_KEY_HANDOFF",
    "LSH_BAND_LEASES",
)


def validate(config, work: Path, output: Path) -> None:
    streaming = config.get("streaming", {})
    if (
        config.get("pipeline_mode") != "product"
        or config["evaluation"]["mode"] != "diagnostic"
        or config["automation"]["cache_mode"] != "off"
        or config.get("release_approval")
        or streaming.get("gpu_workers") != 1
    ):
        raise ContractError("Private L2 requires a fresh, single-GPU Product diagnostic with cache_mode=off")
    if (
        any(path.is_relative_to(REPOSITORY) for path in (work, output))
        or work.is_relative_to(output)
        or output.is_relative_to(work)
        or any(path.exists() for path in (work, output, output.with_name(output.name + ".partial")))
    ):
        raise ContractError("Provide separate unused work and L2 destinations outside the repository")


def run(config_path: Path, work: Path, output: Path) -> None:
    started = time.monotonic()
    config = load_config(config_path)
    validate(config, work, output)
    if sys.platform != "linux":
        raise ContractError("Private L2 requires the Curator Linux GPU environment")
    if os.environ.get("RAY_ADDRESS") not in (None, "", "local"):
        raise ContractError("This diagnostic uses a local Ray instance")
    devices = subprocess.check_output(
        ["nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader"], text=True
    ).splitlines()
    active = subprocess.check_output(
        ["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"], text=True
    ).strip()
    if len(devices) != 1 or active:
        raise ContractError("Provide an idle one-GPU node")

    from curator_pretrain.infra import fuzzy_pool
    from curator_pretrain.orchestration.pipeline import MainPipeline

    from . import feed, fragment_cache, material_labels, projections, rehearsal

    os.umask(0o077)
    work.mkdir(mode=0o700)
    body_cache = work / "l2-body-cache"
    body_cache.mkdir(mode=0o700)
    tracking = work / "tracking"
    config["tracking_root"] = str(tracking)
    # Keep this process and its children on the reviewed diagnostic profile.
    for key in tuple(os.environ):
        if key.startswith(("CURATOR_P0_", "CURATOR_F_")):
            del os.environ[key]
    os.environ.update({f"CURATOR_P0_{switch}": "1" for switch in PROFILE_SWITCHES})
    os.environ.update(
        CURATOR_P0_FRAGMENT_CACHE_ROOT=str(tracking / "runs"),
        CURATOR_F_WORKERS=str(min(11, max(1, len(os.sched_getaffinity(0)) - 1))),
        CURATOR_F_FEED_DENSE="1",
        CURATOR_F_L2_BODY_DIR=str(body_cache),
        CURATOR_F_L2_OUT=str(output),
        CURATOR_F_SPILL_BODY="0",
        DF_RUN=str(work),
    )
    projections.install()
    fragment_cache.install()
    feed.install()
    rehearsal.install()
    verify_final = fuzzy_pool.verify_final

    def final(log, db, readers, folder):
        return verify_final(log, db, projections.projected_readers(log, readers), folder)

    fuzzy_pool.verify_final = final
    close_labels = material_labels.install()
    try:
        with (work / "gpu.csv").open("xb") as samples:
            monitor = subprocess.Popen(
                [
                    "nvidia-smi",
                    "--query-gpu=timestamp,utilization.gpu,memory.used",
                    "--format=csv,noheader,nounits",
                    "--loop-ms=200",
                ],
                stdout=samples,
            )
            product_start = time.monotonic()
            try:
                result = MainPipeline(config).run("decontam")
                finished = time.monotonic()
            finally:
                monitor.terminate()
                monitor.wait(timeout=15)
        if not (output / "rehearsal-receipt.json").is_file():
            raise ContractError("Product returned without an audited private L2")
        record = dict(
            product_s=finished - product_start,
            command_to_product_return_s=finished - started,
            result=result,
        )
        with (work / "result.json").open("x", encoding="utf-8") as handle:
            json.dump(record, handle, indent=2)
        print(f"Product returned with audited private L2 in {record['product_s']:.2f} s")
    finally:
        close_labels()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--l2-output", type=Path, required=True)
    args = parser.parse_args()
    run(args.config.resolve(), args.work_dir.resolve(), args.l2_output.resolve())


if __name__ == "__main__":
    main()
