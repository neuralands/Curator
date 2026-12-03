# SPDX-License-Identifier: Apache-2.0
"""Stable editable-checkout and recipe locations independent of module depth."""

from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parents[1]
RECIPE_DIR = PACKAGE_DIR.parent
REPOSITORY = RECIPE_DIR.parents[1]
