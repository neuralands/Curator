# SPDX-License-Identifier: Apache-2.0
"""Standalone CPU entry, avoiding imports of the NeMo execution layer."""

import argparse
import json
from pathlib import Path

from curator_pretrain.marin_baseline.pipeline import MarinPipeline, load_settings
from curator_pretrain.orchestration.config import load_config


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--marin-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--settings", type=Path)
    parser.add_argument(
        "--initial-pool",
        action="store_true",
        help="Freeze the explicitly listed first source collection as its initial comparison Pool",
    )
    parser.add_argument("--until", choices=["normalize", "dedup", "decontam"], default="decontam")
    args = parser.parse_args(argv)
    settings = load_settings(args.settings) if args.settings else load_settings()
    result = MarinPipeline(
        load_config(args.config),
        marin_root=args.marin_root,
        output=args.output,
        settings=settings,
        initial_pool=args.initial_pool,
    ).run(args.until)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
