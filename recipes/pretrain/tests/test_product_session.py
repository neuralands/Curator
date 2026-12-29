# SPDX-License-Identifier: Apache-2.0
# Standard-library runner on the minimal CPU and GPU images.
# ruff: noqa: PT009, PT027
"""A private diagnostic must not change the next Product or Domain Test call."""

import asyncio
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.infra import resident_dedup
from curator_pretrain.infra.product_diagnostic import __main__ as cli
from curator_pretrain.infra.product_diagnostic.session import PrivateExport, validate
from curator_pretrain.streaming.ledger import Ledger
from curator_pretrain.streaming.source import Source


class SessionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.cfg = {
            "pipeline_mode": "product",
            "evaluation": {"mode": "diagnostic"},
            "automation": {"cache_mode": "off"},
            "streaming": {"gpu_workers": 1},
        }

    def test_permissions_scope_and_no_overwrite(self) -> None:
        work, output = self.root / "run", self.root / "private"
        validate(self.cfg, work, output)
        for override in [
            {"pipeline_mode": "test"},
            {"evaluation": {"mode": "production"}},
            {"automation": {"cache_mode": "use"}},
            {"streaming": {"gpu_workers": 2}},
            {"release_approval": "invalid"},
        ]:
            with self.subTest(override=override), self.assertRaises(ContractError):
                validate(self.cfg | override, work, output)
        with self.assertRaises(ContractError):
            validate(self.cfg, work, work / "nested")
        (self.root / "private.partial").mkdir()
        with self.assertRaises(ContractError):
            validate(self.cfg, work, output)

    def test_process_failure_restores_bindings_and_environment(self) -> None:
        before = (Source.stage, Source.recover, Ledger.verify)
        with patch.dict(os.environ, {"CURATOR_P0_OTHER": "unchanged", "CURATOR_F_WORKERS": "99"}):
            env = dict(os.environ)
            with self.assertRaises(subprocess.CalledProcessError):
                cli.run(self.root / "missing.json", self.root / "work", self.root / "private")
            self.assertEqual(dict(os.environ), env)
            self.assertEqual(before, (Source.stage, Source.recover, Ledger.verify))
            self.assertFalse((self.root / "work").exists())

    def test_unused_private_destinations_exclude_dangling_symlinks(self) -> None:
        for name in ("work", "out", "out.partial"):
            link = self.root / name
            link.symlink_to(self.root / "missing", target_is_directory=True)
            with self.subTest(name=name), self.assertRaises(ContractError):
                validate(self.cfg, self.root / "work", self.root / "out")
            link.unlink()

    def test_failed_branch_has_no_success_event(self) -> None:
        report = PrivateExport(self.root, self.root / "other")

        async def fail() -> None:
            msg = "failed private operation"
            raise ContractError(msg)

        with self.assertRaisesRegex(ContractError, "failed private operation"):
            asyncio.run(report.timed("F", fail()))
        self.assertEqual(asyncio.run(report.timed("D", asyncio.sleep(0, result=12))), 12)
        records = [json.loads(line) for line in (self.root / "progress.jsonl").read_text().splitlines()]
        self.assertEqual(
            [(row["kind"], row["branch"]) for row in records],
            [("start", "F"), ("failed", "F"), ("start", "D"), ("end", "D")],
        )

    def test_child_has_fixed_isolated_options(self) -> None:
        before = dict(os.environ)
        with (
            patch.dict(os.environ, {"CURATOR_P0_OTHER": "unchanged", "CURATOR_F_WORKERS": "99"}),
            patch.object(cli.subprocess, "run") as child,
        ):
            cli.run(self.root / "product.json", self.root / "work", self.root / "private")
        invocation = child.call_args.kwargs
        self.assertTrue(invocation["check"])
        self.assertEqual(invocation["umask"], 0o077)
        self.assertNotIn("CURATOR_P0_OTHER", invocation["env"])
        self.assertNotIn("CURATOR_F_WORKERS", invocation["env"])
        self.assertEqual(invocation["env"]["CURATOR_P0_EVAL_GROUP"], "1")
        self.assertNotIn("CURATOR_P0_LEND_TAIL_CPUS", invocation["env"])
        self.assertEqual(invocation["env"]["CURATOR_P0_LSH_BAND_LEASES"], "1")
        self.assertEqual(before, dict(os.environ))

    def test_private_flags_are_independent_and_preserve_every_lsh_iteration(self) -> None:
        paths = ["a", "b", "c"]
        spans = [(0, 5), (5, 10), (10, 13)]
        stage = SimpleNamespace(actor_kwargs={}, output_paths=paths, get_band_iterations=lambda: iter(spans))
        config = SimpleNamespace(config=self.cfg, resuming=False)
        log = SimpleNamespace(run=config, settings={"audit_mode": "on"})
        inputs = ["s1", "s2"]
        calls = []

        def run_stage(name: str, op: SimpleNamespace, tasks: list[str]) -> list[tuple[tuple[int, int], str]]:
            self.assertIs(tasks, inputs)
            calls.append(name)
            return list(zip(op.get_band_iterations(), op.output_paths, strict=True))

        for borrow in (False, True):
            for single in (False, True):
                calls.clear()
                with patch.object(cli.subprocess, "run") as child:
                    cli.run(
                        self.root / "config",
                        self.root / "work",
                        self.root / "out",
                        lend_tail_cpus=borrow,
                        single_lsh_lease=single,
                    )
                env = child.call_args.kwargs["env"]
                self.assertEqual(env.get("CURATOR_P0_LEND_TAIL_CPUS") == "1", borrow)
                with patch.dict(os.environ, env, clear=True):
                    result = resident_dedup.native_lsh(log, stage, inputs, run_stage)
                self.assertEqual(calls, ["lsh"] if single else ["lsh_band_0", "lsh_band_1", "lsh_band_2"])
                self.assertEqual(result, list(zip(spans, paths, strict=True)))
                self.assertEqual(stage.output_paths, paths)
