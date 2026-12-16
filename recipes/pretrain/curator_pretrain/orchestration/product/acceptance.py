# SPDX-License-Identifier: Apache-2.0
"""Product planning and approval-file binding. The shared policy also guards snapshot audits."""

import json
from pathlib import Path

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.core.release_policy import ITEMS, identity, require_approved_release


def describe(config: dict) -> dict:
    return {
        "pipeline_mode": "product",
        "contract": config["streaming"]["contract"],
        "candidate_backend": config["candidate_backend"],
        "branches": ["global_exact", "global_fuzzy", "global_decontamination"],
        "membership": "all_cleaned_occurrences",
        "verification": "member_domain",
        "df_view": config["df_view"],
        "mode": config["evaluation"]["mode"],
        "policy_sha256": identity(config),
        "approval_items": list(ITEMS),
        "requires_sealed_eval": True,
    }


def bind_approval(config: dict, folder: Path) -> None:
    value = config.get("release_approval")
    if not isinstance(value, str) or not value:
        msg = "Set release_approval to the reviewed Product policy JSON. Use diagnostic to obtain its digest."
        raise ContractError(msg)
    try:
        config["release_approval"] = json.loads((Path(folder) / value).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        msg = "Unreadable Product approval"
        raise ContractError(msg) from exc
    require_release(config)


def require_release(config: dict) -> None:
    """Allow Product diagnostics to run without granting publication authority."""
    if config["evaluation"]["mode"] != "diagnostic":
        require_approved_release(config)
