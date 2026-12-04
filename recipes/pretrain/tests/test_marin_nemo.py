# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S101

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import pytest


@pytest.mark.gpu
def test_run_exact_publishes_cross_file_decisions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("cudf")
    pytest.importorskip("msgspec")
    from nemo_curator.core.client import RayClient

    recipe = Path(__file__).resolve().parents[1]
    monkeypatch.syspath_prepend(str(recipe))
    monkeypatch.setenv("PYTHONPATH", str(recipe), prepend=os.pathsep)
    monkeypatch.delenv("RAY_ADDRESS", raising=False)

    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.config import load_config
    from curator_pretrain.orchestration.pipeline import MainPipeline

    sources = []
    for version, texts in enumerate((["shared", "left", "shared"], ["shared", "right"]), start=1):
        path = tmp_path / f"code-{version}.parquet"
        pq.write_table(pa.table({"content": texts, "sha1_git": [f"{version}-{i}" for i in range(len(texts))]}), path)
        sources.append(
            {"source_id": f"nemotron_code_v{version}/content", "files": [str(path)], "data_types": ["code"]}
        )
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps(
            {
                "schema_version": "1.0",
                "tracking_root": str(tmp_path / "tracking"),
                "stage_parameters": {"normalize": str(recipe / "configs/stages/01-normalize-partitioned.json")},
                "execution": {"backend": "ray_data", "parquet_batch_rows": 1},
                "artifact_io": {"partition_shard_rows": 1},
                "sources": sources,
            }
        )
    )
    run = MainPipeline(load_config(config))
    with (
        TemporaryDirectory(prefix="curator-exact-ray-") as ray_dir,
        RayClient(include_dashboard=False, num_gpus=1, num_cpus=4, ray_temp_dir=ray_dir),
    ):
        result = run.run("exact")

    assert result["target_satisfied"], result["nodes"]
    (artifact,) = result["artifacts"]
    final = ArtifactRef(**artifact)
    retained = run.store.read_rows(final)
    assert sorted(row["text"] for row in retained) == ["left", "right", "shared"]

    rejected = run.store.read_rows(final, "rejected")
    assert [row["text"] for row in rejected] == ["shared", "shared"]
    representative = next(row for row in retained if row["text"] == "shared")
    assert representative["trace_source_id"] == "nemotron_code_v1/content"
    assert {row["exact_representative_record_id"] for row in rejected} == {representative["trace_record_id"]}

    manifest = run.store.verify(final)
    evidence = run.store.resolve(manifest["metadata"]["exact_evidence_artifact_id"])
    count = len(retained) + len(rejected)
    assert run.store.verify(evidence)["counts"]["attributes"] == count
    assert manifest["counts"]["lineage"] == 2 * count
    assert sorted(row["reason_code"] for row in run.store.iter_rows(final, channel="decisions")) == [
        "exact_duplicate",
        "exact_duplicate",
        "exact_representative",
        "exact_representative",
        "exact_representative",
    ]
