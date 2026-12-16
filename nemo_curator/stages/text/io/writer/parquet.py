# Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from fsspec.core import split_protocol

from nemo_curator.tasks import DocumentBatch

from .base import BaseWriter

# TODO(NMCUR-432): Use the same deterministic partitioned-dataset layout for pandas and Arrow inputs.
_PANDAS_ONLY_WRITE_OPTIONS = {"partition_cols"}


@dataclass
class ParquetWriter(BaseWriter):
    """Writer that writes a DocumentBatch to a Parquet file."""

    # Additional kwargs for the selected Parquet writer
    write_kwargs: dict[str, Any] = field(default_factory=dict)
    file_extension: str = "parquet"
    name: str = "parquet_writer"

    def write_batches(
        self,
        batches: Iterable[pa.Table | pa.RecordBatch],
        file_path: str,
        *,
        schema: pa.Schema,
        row_group_size: int = 65536,
        target_buffer_bytes: int = 67108864,
        record_batch_bytes: bool = False,
    ) -> int:
        """Consume bounded Arrow batches into one file, including empty streams.

        The caller owns publication/atomic rename, as for ``write_data``. No
        iterator is returned to a backend and no complete input is collected.
        Schema changes are errors; callers must freeze a common schema before
        opening a stream. ``row_group_size`` bounds rows, not decoded bytes.
        """
        if any(type(value) is not int or value < 1 for value in (row_group_size, target_buffer_bytes)):
            msg = "row_group_size and target_buffer_bytes must be positive integers"
            raise ValueError(msg)
        options = self.write_kwargs.copy()
        engine = options.pop("engine", None)
        index = options.pop("index", None)
        options.pop("storage_options", None)
        if engine not in {None, "pyarrow"} or index is True or _PANDAS_ONLY_WRITE_OPTIONS.intersection(options):
            msg = "Streaming writes require Arrow-compatible options and an explicit physical schema"
            raise ValueError(msg)
        if self.fields is not None:
            schema = pa.schema([schema.field(name) for name in self.fields], metadata=schema.metadata)
        _, fs_path = split_protocol(file_path)
        count = peak = 0
        with pq.ParquetWriter(fs_path, schema, filesystem=self.fs, **options) as writer:
            buffered, size = [], 0
            for value in batches:
                table = pa.Table.from_batches([value]) if isinstance(value, pa.RecordBatch) else value
                if self.fields is not None:
                    table = table.select(self.fields)
                if not table.schema.equals(schema, check_metadata=False):
                    table = table.cast(schema)
                if buffered and size + table.nbytes > target_buffer_bytes:
                    writer.write_table(pa.concat_tables(buffered), row_group_size=row_group_size)
                    buffered, size = [], 0
                buffered.append(table)
                size += table.nbytes
                count += table.num_rows
                peak = max(peak, size)
            if buffered:
                writer.write_table(pa.concat_tables(buffered), row_group_size=row_group_size)
            if record_batch_bytes:
                writer.add_key_value_metadata({"nemo.max_written_batch_bytes": str(peak)})
        return count

    def write_data(self, task: DocumentBatch, file_path: str) -> None:
        """Write Arrow batches directly and retain pandas compatibility."""
        if isinstance(task.data, pa.Table) and self._write_arrow(task.data, file_path):
            return

        df = task.to_pandas()  # Convert to pandas DataFrame if needed
        if self.fields is not None:
            df = df[self.fields]
        # Build kwargs for to_parquet with explicit options
        write_kwargs = {
            "index": None,
        }

        # Add any additional kwargs, allowing them to override defaults
        write_kwargs.update(self.write_kwargs)
        df.to_parquet(file_path, **write_kwargs)

    def _write_arrow(self, table: pa.Table, file_path: str) -> bool:
        """Write directly unless the caller requested pandas-only behavior."""
        if self.fields is not None:
            table = table.select(self.fields)

        write_kwargs = self.write_kwargs.copy()
        engine = write_kwargs.pop("engine", None)
        index = write_kwargs.pop("index", None)
        write_kwargs.pop("storage_options", None)
        if engine not in {None, "pyarrow"} or index is True:
            return False

        if _PANDAS_ONLY_WRITE_OPTIONS.intersection(write_kwargs):
            return False

        _, fs_path = split_protocol(file_path)
        pq.write_table(table, fs_path, filesystem=self.fs, **write_kwargs)
        return True
