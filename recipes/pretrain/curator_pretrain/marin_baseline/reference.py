# SPDX-License-Identifier: Apache-2.0
"""Import a frozen project Pool using Zephyr sorting, preserving source identities."""

from __future__ import annotations

from pathlib import Path

from curator_pretrain.core.contracts import ContractError, digest


def export_partition(key: tuple[str, int], rows, output: str) -> dict:  # noqa: ANN001
    from zephyr.writers import write_parquet_file

    source_id, partition = key
    destination = Path(output) / digest(source_id)[:16] / "outputs" / "main" / f"part-{partition:05d}.parquet"
    labels = {}

    def checked():  # noqa: ANN202
        for row in rows:
            current = {
                "source_id": source_id,
                "revision": row.get("trace_source_revision"),
                "data_types": row.get("data_types", ["other"]),
                "language": row.get("language"),
                "keep_fuzzy_duplicates": row["trace_keep_fuzzy_duplicates"],
            }
            if labels and labels != current:
                msg = "A frozen reference source cannot mix source labels or fuzzy-retention policies"
                raise ContractError(msg)
            labels.update(current)
            yield row

    result = write_parquet_file(checked(), str(destination))
    return {
        "source_id": source_id,
        "partition": partition,
        "path": str(destination),
        "count": result["count"],
        **labels,
    }


def import_reference(pipeline) -> list[dict]:  # noqa: ANN001
    from functools import partial

    from marin.datakit.normalize import NormalizedData
    from zephyr.dataset import Dataset

    from curator_pretrain.core.artifacts import ArtifactStore
    from curator_pretrain.stages.s02_curation.decontamination import normalized_df_inputs

    identity = pipeline.config["dedup"].get("reference_pool_artifact_id")
    if not identity:
        return []
    store = ArtifactStore(pipeline.config["tracking_root"], create=False)
    reference = store.resolve(identity)
    manifest = store.verify(reference)
    if manifest["metadata"].get("level") not in {"L1", "L2"}:
        msg = "The frozen reference Pool must be a verified L1 or L2 snapshot"
        raise ContractError(msg)
    pipeline.journal.report["identity"]["reference_pool"] = reference.to_dict()
    directory = store.root / reference.relative_path
    files = sorted(str(path) for path in (directory / "data").glob("*.parquet"))
    destination = pipeline.root / "reference-pool"
    with pipeline.journal.stage("reference_pool_export", "reference_io"):
        ds = (
            Dataset.from_list(files)
            .load_parquet()
            .group_by(
                key=lambda row: (row["trace_source_id"], row.get("trace_normalize_partition", 0)),
                reducer=partial(_export, output=str(destination)),
                sort_by=lambda row: row["id"],
                num_output_shards=pipeline.settings["max_workers"],
            )
        )
        outputs = pipeline.context.execute(ds).results
    sources = {}
    for result in outputs:
        name = result["source_id"]
        if name in pipeline.normalized:
            msg = "Candidate and reference contain the same source_id. Freeze a non-overlapping comparison scope instead of silently renaming a source"
            raise ContractError(msg)
        label = {
            key: result[key] for key in ("source_id", "revision", "data_types", "language", "keep_fuzzy_duplicates")
        }
        if name in sources and sources[name] != label:
            msg = "Reference source labels differ between its normalized partitions"
            raise ContractError(msg)
        sources[name] = label
    for name, labels in sources.items():
        path = destination / digest(name)[:16]
        pipeline.normalized[name] = NormalizedData(
            main_output_dir=str(path / "outputs" / "main"), dup_output_dir=str(path / "outputs" / "dups"), counters={}
        )
        pipeline.source_paths[name] = path
        with pipeline.journal.stage("labels:reference:" + name, "tracking_io"):
            pipeline.journal.seal(
                path,
                {
                    "level": "L1",
                    **labels,
                    "parents": [reference.to_dict()],
                    "lineage": str(directory),
                    "reference_export": True,
                },
            )
    for ref in normalized_df_inputs(store, reference):
        meta = store.verify(ref)["metadata"]
        name = meta["source_id"]
        pipeline.df_inputs[name] = str(store.root / ref.relative_path / "data")
    return [{**source, "lineage": str(directory)} for source in sources.values()]


def _export(key: tuple[str, int], rows, output: str):  # noqa: ANN001,ANN202
    yield export_partition(key, rows, output)
