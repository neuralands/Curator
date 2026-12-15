# SPDX-License-Identifier: Apache-2.0
"""Occurrence-preserving, copartitioned attribute joins on native batches."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.core.contracts import ContractError, file_sha256
from curator_pretrain.core.labels import BASE_LABEL_FIELDS
from curator_pretrain.shared.arrow import _physical_table

if TYPE_CHECKING:
    from collections.abc import Iterator


def _attribute_batches(path: str) -> Iterator[pa.RecordBatch]:
    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(batch_size=1024, use_threads=False):
            if batch.num_rows:
                yield batch


@dataclass
class CopartitionedAttributeJoin(ProcessingStage[DocumentBatch, DocumentBatch]):
    manifest_path: str
    manifest_sha256: str
    name: str = "copartitioned_attribute_join"

    def inputs(self) -> tuple[list[str], list[str]]:
        return ["data"], ["trace_record_id"]

    def outputs(self) -> tuple[list[str], list[str]]:
        return ["data"], []

    def teardown(self) -> None:
        if hasattr(self, "_batches"):
            self._batches.close()
            self._pending = None

    def process(self, batch: DocumentBatch) -> DocumentBatch:
        if not hasattr(self, "_manifest"):
            path = Path(self.manifest_path)
            if file_sha256(path) != self.manifest_sha256:
                msg = "Detection attribute manifest changed"
                raise ContractError(msg)
            self._manifest = json.loads(path.read_text())
        source = str(Path(batch._metadata["project_read_source_path"]).resolve())
        offset = batch._metadata["project_read_row_offset"]
        if source not in self._manifest:
            msg = "No attribute completion proof for an input shard"
            raise ContractError(msg)
        proof = self._manifest[source]
        if offset == 0:
            self._open(source, proof)
        if source != self._source or offset != self._offset:
            msg = "Attribute join must follow its frozen input shard/row order"
            raise ContractError(msg)
        table = _physical_table(batch)
        if self._offset + table.num_rows > proof["rows"]:
            raise ContractError("Attribute join extends beyond its frozen shard")
        attrs = self._take(table.num_rows)
        if (
            not attrs["trace_record_id"]
            .cast(pa.large_string())
            .equals(table["trace_record_id"].cast(pa.large_string()))
        ):
            msg = "Attribute occurrence IDs/order do not match their exact input records"
            raise ContractError(msg)
        self._offset += table.num_rows
        if self._offset == proof["rows"] and (
            self._pending is not None
            or next(self._batches, None) is not None
            or file_sha256(Path(proof["path"])) != proof["sha256"]
        ):
            msg = "Attribute file changed or contains extra occurrences"
            raise ContractError(msg)
        for name in attrs.column_names:
            if name == "trace_record_id":
                continue
            position = table.schema.get_field_index(name)
            table = (
                table.set_column(position, name, attrs[name])
                if position >= 0
                else table.append_column(name, attrs[name])
            )
        return DocumentBatch(
            dataset_name=batch.dataset_name, data=table, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )

    def _take(self, count: int) -> pa.Table:
        """Align Arrow batches to the incoming frame without materializing Python records."""
        parts = []
        while count:
            if self._pending is None:
                self._pending = next(self._batches, None)
                if self._pending is None:
                    raise ContractError("Attribute shard ended before its frozen input")
            take = min(count, self._pending.num_rows)
            parts.append(self._pending.slice(0, take))
            self._pending = self._pending.slice(take) if take < self._pending.num_rows else None
            count -= take
        return pa.Table.from_batches(parts, schema=self._schema)

    def _open(self, source: str, proof: dict) -> None:
        self.teardown()
        if file_sha256(Path(proof["path"])) != proof["sha256"]:
            msg = "Copartitioned attribute payload changed"
            raise ContractError(msg)
        with pq.ParquetFile(proof["path"]) as parquet:
            self._schema = parquet.schema_arrow
            if parquet.metadata.num_rows != proof["rows"]:
                msg = "Attribute shard row count changed"
                raise ContractError(msg)
        if proof["rows"] != pq.ParquetFile(source).metadata.num_rows:
            msg = "Attributes do not cover the complete input shard"
            raise ContractError(msg)
        if (set(self._schema.names) - {"trace_record_id"}) & BASE_LABEL_FIELDS:
            msg = "Detection attributes cannot replace identity/source labels"
            raise ContractError(msg)
        self._pending = None
        self._batches = _attribute_batches(proof["path"])
        self._source, self._offset = source, 0
