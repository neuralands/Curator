# SPDX-License-Identifier: Apache-2.0
"""Marin's source layout identity; independent of workers and read batches."""

from __future__ import annotations

import re
from typing import Any

from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError, digest


def normalization_layout(provenance: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    policy = profile["policy"]["normalize"]
    total = sum(entry["bytes"] for entry in provenance["files"])
    target = policy["target_partition_bytes"]
    value = {
        "schema_version": "marin-source-layout-v1",
        "source_snapshot_id": provenance["source_snapshot_id"],
        "source_id": provenance["source_id"],
        "reference_commit": MARIN_COMMIT,
        "physical_input_bytes": total,
        "target_partition_bytes": target,
        "partitions": max(1, total // target),
        "routing": "xxh3_64(msgspec.msgpack.Encoder(order=deterministic).encode(content_id)) % P",
        "sort_key": ["id"],
        "project_equal_id_tie": ["trace_record_id"],
        "dedup_mode": policy["dedup_mode"],
        "policy_sha256": profile["policy_sha256"],
    }
    return {**value, "layout_sha256": digest(value)}


def content_partition(identity: str, partitions: int) -> int:
    """Byte-identical to pinned zephyr.shard_keys, including string encoding."""
    import msgspec
    import xxhash

    if not isinstance(identity, str) or not identity or type(partitions) is not int or partitions < 1:
        msg = "Content routing requires a nonempty ID and a positive partition count"
        raise ContractError(msg)
    return xxhash.xxh3_64_intdigest(msgspec.msgpack.encode(identity, order="deterministic")) % partitions


def native_normalization_layout(provenance: dict, profile: dict, inputs: list[dict]) -> dict:
    """Pin native partitioning to the actual post-conversion input inventory."""
    if (
        not inputs
        or len({item.get("name") for item in inputs}) != len(inputs)
        or any(
            not isinstance(item.get("name"), str)
            or not item["name"]
            or type(item.get("bytes")) is not int
            or item["bytes"] < 0
            or not re.fullmatch(r"[a-f0-9]{64}", item.get("sha256", ""))
            for item in inputs
        )
    ):
        msg = "Native normalization needs its actual complete input file inventory"
        raise ContractError(msg)
    base = normalization_layout(provenance, profile)
    value = {key: value for key, value in base.items() if key != "layout_sha256"}
    total = sum(item["bytes"] for item in inputs)
    value.update(
        schema_version="marin-native-source-layout-v1",
        physical_input_bytes=total,
        partitions=max(1, total // value["target_partition_bytes"]),
        normalization_inputs=inputs,
    )
    return {**value, "layout_sha256": digest(value)}
