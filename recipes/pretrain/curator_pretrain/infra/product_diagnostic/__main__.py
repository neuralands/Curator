# SPDX-License-Identifier: Apache-2.0
"""Run the private diagnostic in its own process, including local Ray and native thread state."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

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


def run(config_path: Path, work: Path, output: Path) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CURATOR_P0_", "CURATOR_F_"))}
    env.update({f"CURATOR_P0_{switch}": "1" for switch in PROFILE_SWITCHES})
    cmd = [
        sys.executable,
        "-m",
        "curator_pretrain.infra.product_diagnostic.session",
        "--config",
        str(config_path),
        "--work-dir",
        str(work),
        "--l2-output",
        str(output),
    ]
    subprocess.run(cmd, env=env, umask=0o077, check=True)  # noqa: S603 - fixed Python module and argv


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--l2-output", type=Path, required=True)
    args = parser.parse_args()
    run(args.config.resolve(), args.work_dir.absolute(), args.l2_output.absolute())


if __name__ == "__main__":
    main()
