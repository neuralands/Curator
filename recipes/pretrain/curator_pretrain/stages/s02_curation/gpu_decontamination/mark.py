# SPDX-License-Identifier: Apache-2.0
"""GPU occurrence overlap and causal evidence, separate from DF uniqueness."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    import cudf
    import cupy as cp
    import pyarrow as pa

    from curator_pretrain.stages.s02_curation.gpu_decontamination.bloom import DeviceBloom
    from curator_pretrain.stages.s02_curation.gpu_decontamination.contracts import GPUSettings

from curator_pretrain.core.contracts import ContractError
from curator_pretrain.stages.s02_curation.gpu_decontamination.features import DeviceFeatures


@dataclass
class DeviceSelfMembership:
    """Each eval record must match its own index, not another record's features."""

    values: cudf.DataFrame

    def contains_frame(self, frame: cudf.DataFrame) -> cp.ndarray:
        import cupy as cp

        query = frame[["record", "hash"]].copy()
        query["position"] = cp.arange(len(query), dtype=cp.int64)
        members = self.values[["record", "hash"]].copy()
        members["present"] = True
        result = query.merge(members, on=["record", "hash"], how="left").sort_values("position")
        return result["present"].fillna(False).values


def mark_batch(
    table: pa.Table,
    policy: dict,
    settings: GPUSettings,
    bloom: DeviceBloom | DeviceSelfMembership,
    drops: Callable[[str], cudf.Series],
) -> list[dict]:
    import cudf
    import cupy as cp

    features = DeviceFeatures(table["text"], settings)
    sources = table["trace_source_id"].to_pylist()
    groups, evidence = [], []
    combined = hits = None
    for frame in features.blocks(index_mode=False):
        if not len(frame):
            continue
        for source in sorted(set(sources)):
            rows = cp.asarray([i for i, value in enumerate(sources) if value == source], dtype=cp.int64)
            selected = frame[frame["record"].isin(cudf.Series(rows))]
            if not len(selected):
                continue
            selected = selected[~selected["hash"].isin(drops(source))]
            if not len(selected):
                continue
            membership = (
                bloom.contains_frame(selected)
                if isinstance(bloom, DeviceSelfMembership)
                else bloom.contains(selected["hash"].values)
            )
            selected["hit"] = membership.astype(cp.int64)
            selected["features"] = 1
            groups.append(
                selected.groupby(["record", "group", "fallback", "ngram"], sort=False)
                .agg({"features": "sum", "hit": "sum"})
                .reset_index()
            )
            evidence.append(selected[selected["hit"] > 0][["record", "group", "hash"]].drop_duplicates())
        if groups:
            combined = (
                cudf.concat(([combined] if combined is not None else []) + groups)
                .groupby(["record", "group", "fallback", "ngram"], sort=False)
                .agg({"features": "sum", "hit": "sum"})
                .reset_index()
            )
            groups.clear()
        if evidence:
            hits = cudf.concat(([hits] if hits is not None else []) + evidence).drop_duplicates()
            evidence.clear()
            if len(hits) > settings.max_evidence_hashes:
                msg = "GPU causal-evidence working set exceeds its declared budget"
                raise ContractError(msg)
    return _decide(combined, hits, features, policy)


def _decide(
    combined: cudf.DataFrame | None, hits: cudf.DataFrame | None, features: DeviceFeatures, policy: dict
) -> list[dict]:
    import cudf
    import cupy as cp

    output = [
        {"contaminated": False, "max_overlap": 0.0, "matched_hashes_uint64": []} for _ in range(features.records)
    ]
    if combined is None:
        return output
    if hits is None:
        hits = cudf.DataFrame(
            {
                "record": cudf.Series([], dtype="int64"),
                "group": cudf.Series([], dtype="int64"),
                "hash": cudf.Series([], dtype="uint64"),
            }
        )
    distinct = hits.groupby("group").size().reset_index(name="distinct")
    stats = combined.merge(distinct, on="group", how="left")
    stats["distinct"] = stats["distinct"].fillna(0)
    stats["score"] = stats["hit"] / stats["features"]
    single = cp.asarray(features.pc) == 1
    stats["single"] = single[stats["record"].values]
    ordinary = (stats["score"] >= policy["overlap_threshold"]) & (
        (stats["distinct"] >= policy["min_matched_features"])
        | ((stats["features"] == 1) & (stats["hit"] == 1) & (stats["single"] | stats["fallback"]))
    )
    causal = hits.merge(stats[ordinary][["group"]], on="group", how="inner")[["record", "hash"]]
    ngram_stats = (
        stats[stats["ngram"] & ~stats["fallback"]]
        .groupby("record")
        .agg({"features": "sum", "hit": "sum"})
        .reset_index()
    )
    special = ngram_stats[(ngram_stats["features"] == 1) & (ngram_stats["hit"] > 0)][["record"]]
    eligible_groups = stats[stats["ngram"] & ~stats["fallback"]][["record", "group"]].merge(
        special, on="record", how="inner"
    )
    extra = hits.merge(eligible_groups, on=["record", "group"], how="inner")[["record", "hash"]]
    causal = cudf.concat([causal, extra]).drop_duplicates().sort_values(["record", "hash"])
    scores = stats.groupby("record")["score"].max().reset_index()
    for row in scores.to_arrow().to_pylist():
        output[row["record"]]["max_overlap"] = row["score"]
    if len(causal):
        marked = causal.groupby("record").agg({"hash": list}).reset_index()
        for row in marked.to_arrow().to_pylist():
            values = sorted(row["hash"])
            output[row["record"]]["contaminated"] = True
            output[row["record"]]["matched_hashes_uint64"] = [str(value) for value in values]
    return output
