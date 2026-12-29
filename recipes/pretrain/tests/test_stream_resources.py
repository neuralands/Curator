# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: PT009
"""Exercise Product preflight's configured and effective reducer limits."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from curator_pretrain.infra.stream_resources import host_windows, product_reducer_budget
from curator_pretrain.orchestration import preflight

GIB = 1 << 30


class BudgetTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        defaults = Path(__file__).parents[1] / "configs/execution/streaming.json"
        self.config = {
            "pipeline_mode": "product",
            "candidate_backend": "duckdb",
            "tracking_root": str(root / "tracking"),
            "streaming": json.loads(defaults.read_text()),
            "execution": {"batch_decoded_bytes": 128 << 20},
            "resolved_domain_plan": {
                "fuzzy_scope": "global",
                "recipes": [],
                "policies": {"general": {"decontamination": {"gpu": {"batch_bytes": 64 << 20}, "backend": "cuda"}}},
            },
            "evaluation": {"mode": "diagnostic"},
        }

    def test_configured_large_budget_reports_the_existing_runtime_reservation(self):
        self.config["streaming"].update(
            reducer_workers=3,
            reducer_memory_bytes=8 * GIB,
            reducer_spill_bytes=24 * GIB,
            host_budget_bytes=100 * GIB,
        )
        budget, errors = product_reducer_budget(self.config, check_host=False)
        self.assertFalse(errors)
        self.assertEqual(budget["driver_host_windows_bytes"], sum(host_windows(self.config).values()))
        self.assertEqual(budget["driver_reducer_memory_bytes"], 24 * GIB)
        self.assertEqual(budget["driver_reducer_spill_bytes"], 72 * GIB)
        self.assertEqual(budget["scratch_required_bytes"], 73 * GIB)
        self.assertIsNone(budget["scratch_free_bytes"])

    def test_product_preflight_blocks_insufficient_host_and_disk(self):
        config = self.config
        config["streaming"]["host_budget_bytes"] = GIB
        (Path(config["tracking_root"]) / "runs").mkdir(parents=True)
        with (
            patch.object(preflight, "_input_specs", return_value=([], [])),
            patch.object(preflight, "_reference", return_value=None),
            patch.object(preflight, "_runtime", return_value=[]),
            patch.object(preflight, "component_catalog", return_value={"selected": {}}),
            patch("curator_pretrain.infra.domain_environment.domain_environment_errors", return_value=[]),
            patch(
                "curator_pretrain.infra.stream_resources.shutil.disk_usage", return_value=SimpleNamespace(free=GIB)
            ) as disk_usage,
        ):
            report = preflight.preflight(config, until="decontam")
        disk_usage.assert_called_once_with((Path(config["tracking_root"]) / "runs").resolve())
        self.assertEqual(report["status"], "blocked")
        self.assertFalse(report["can_start_formal_run"])
        self.assertEqual(report["product_reducer_budget"]["scratch_free_bytes"], GIB)
        self.assertTrue(any("Product host windows require" in err for err in report["errors"]))
        self.assertTrue(any("Product DuckDB spill" in err for err in report["errors"]))

    def test_domain_preflight_applies_the_engine_host_gate_without_product_options(self) -> None:
        config = self.config | {"pipeline_mode": "test", "test_domain": "general"}
        config.pop("evaluation")
        with (
            patch.object(preflight, "_input_specs", return_value=([], [])),
            patch.object(preflight, "_reference", return_value=None),
            patch.object(preflight, "component_catalog", return_value={"selected": {}}),
        ):
            for size in (1, 8):
                config["streaming"]["host_budget_bytes"] = size * GIB
                report = preflight.preflight(config, until="dedup", static_only=True)
                self.assertNotIn("product_schedule", report)
                self.assertNotIn("product_reducer_budget", report)
                self.assertFalse(report["can_start_formal_run"])
                self.assertEqual(any("Domain Test host windows" in error for error in report["errors"]), size == 1)
                self.assertEqual(report["status"], "blocked" if size == 1 else "static_checks_passed")
