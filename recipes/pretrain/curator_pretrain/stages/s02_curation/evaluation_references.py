# SPDX-License-Identifier: Apache-2.0
"""Protected Parquet references, separate from native originals and training data."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, digest, file_sha256
from curator_pretrain.stages.s01_normalize.source_readers import EVAL_ROLE_KEY

if TYPE_CHECKING:
    from pathlib import Path


def create_reference_tables(source: Path, entry: dict[str, Any], output: Path, *, batch_rows: int) -> list[Path]:
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage
    from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
    from nemo_curator.tasks import DocumentBatch

    fields = (
        "target_id",
        "reference_id",
        "dataset_id",
        "revision",
        "split",
        "extraction_policy_version",
        "text_field",
        "record_id_field",
        "sha256",
    )
    if (
        type(batch_rows) is not int
        or batch_rows < 1
        or type(entry.get("record_count")) is not int
        or entry["record_count"] < 0
        or any(not isinstance(entry.get(key), str) or not entry[key] for key in fields)
    ):
        msg = "An eval reference needs fixed source, ID/text mapping, split, revision and extraction policy"
        raise ContractError(msg)
    if file_sha256(source) != entry["sha256"]:
        msg = "Eval reference source differs from its frozen checksum"
        raise ContractError(msg)
    writer = ParquetWriter(path=str(output), mode="error", write_kwargs={"compression": "zstd"})
    results, count = [], 0
    with pq.ParquetFile(source) as parquet:
        columns = [entry["text_field"], entry["record_id_field"]]
        if entry.get("leaf_task_field"):
            columns.append(entry["leaf_task_field"])
        for index, batch in enumerate(
            ParquetReaderStage.iter_file_batches(parquet, batch_size=batch_rows, fields=columns, use_threads=False)
        ):
            size = batch.num_rows
            text, identity = batch[entry["text_field"]], batch[entry["record_id_field"]]
            if (
                text.null_count
                or identity.null_count
                or not (pa.types.is_string(text.type) or pa.types.is_large_string(text.type))
                or not (pa.types.is_string(identity.type) or pa.types.is_large_string(identity.type))
                or any(not value.strip() for value in text.to_pylist())
                or any(not value for value in identity.to_pylist())
            ):
                msg = "Protected eval text and IDs must be nonempty strings"
                raise ContractError(msg)
            values = {
                "protected_text": text,
                "record_id": identity,
                "benchmark": pa.array([entry["dataset_id"]] * size),
                "target_id": pa.array([entry["target_id"]] * size),
                "reference_id": pa.array([entry["reference_id"]] * size),
                "split": pa.array([entry["split"]] * size),
                "revision": pa.array([entry["revision"]] * size),
                "extraction_policy_version": pa.array([entry["extraction_policy_version"]] * size),
                "source_parquet_sha256": pa.array([entry["sha256"]] * size),
            }
            if entry.get("leaf_task_field"):
                values["leaf_task"] = batch[entry["leaf_task_field"]]
            table = pa.table(values).replace_schema_metadata(
                {EVAL_ROLE_KEY: b"evaluation_reference", b"reference_policy_sha256": digest(entry).encode()}
            )
            path = output / f"part-{index:06d}.parquet"
            writer.write_data(DocumentBatch(dataset_name="protected_evaluation_reference", data=table), str(path))
            results.append(path)
            count += size
    if count != entry["record_count"] or file_sha256(source) != entry["sha256"]:
        msg = "Eval source changed or reference rows do not cover its complete declared records"
        raise ContractError(msg)
    return results
