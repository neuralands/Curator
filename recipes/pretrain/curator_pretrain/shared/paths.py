# SPDX-License-Identifier: Apache-2.0
"""Stable editable-checkout and recipe locations independent of module depth."""

from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parents[1]
CHECKOUT_RECIPE = PACKAGE_DIR.parent
RECIPE_DIR = CHECKOUT_RECIPE if (CHECKOUT_RECIPE / "configs").is_dir() else PACKAGE_DIR / "resources"
REPOSITORY = CHECKOUT_RECIPE.parents[1]
