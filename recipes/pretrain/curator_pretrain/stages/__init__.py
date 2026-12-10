# SPDX-License-Identifier: Apache-2.0
"""Pretraining recipe package boundary."""

import sys

from curator_pretrain.stages import s03_data_mix

# Preserve imports in existing plugins while the implementation has one name.
sys.modules[__name__ + ".s04_data_mix"] = s03_data_mix
