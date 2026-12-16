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

from itertools import pairwise
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR
from nemo_curator.stages.resources import Resources
from nemo_curator.tasks import FileGroupTask
from nemo_curator.utils.file_utils import create_or_overwrite_dir, get_fs


class BucketsToEdgesStage(ProcessingStage[FileGroupTask, FileGroupTask]):
    """
    Stage that takes in a file consiting of LSH bucket ids and document ids belonging to the bucket
    and outputs a file consisting of edges between documents with the same bucket id.

    Args:
        document_id_field: The field name containing the document ids for each bucket.
        output_path: The directory to write the output file to.
        read_kwargs: Keyword arguments to pass for reading the input files.
            Only the storage_options key is supported for now.
        edge_chunk_rows: Optional maximum number of consecutive edges to buffer before writing.
        write_kwargs: Keyword arguments to pass for writing the output files.
            Only the storage_options key is supported for now.
    """

    name = "BucketsToEdgesStage"
    resources = Resources(cpus=1.0)

    def __init__(
        self,
        output_path: str,
        document_id_field: str = CURATOR_DEDUP_ID_STR,
        read_kwargs: dict[str, Any] | None = None,
        write_kwargs: dict[str, Any] | None = None,
        *,
        edge_chunk_rows: int | None = None,
    ):
        if edge_chunk_rows is not None and (type(edge_chunk_rows) is not int or edge_chunk_rows < 1):
            raise ValueError("edge_chunk_rows must be a positive integer")
        self.edge_chunk_rows = edge_chunk_rows
        self.document_id_field = document_id_field
        self._check_io_kwargs(read_kwargs)
        self._check_io_kwargs(write_kwargs)
        self.read_storage_options = read_kwargs.get("storage_options") if read_kwargs is not None else None
        self.write_storage_options = write_kwargs.get("storage_options") if write_kwargs is not None else None

        self.output_fs = get_fs(output_path, self.write_storage_options)
        self.output_path = self.output_fs.sep.join([output_path, self.name])

        # Handle output directory cleanup logic
        create_or_overwrite_dir(self.output_path, fs=self.output_fs)

    def _check_io_kwargs(self, kwargs: dict[str, Any] | None) -> None:
        if kwargs is not None:
            unused_keys = set(kwargs.keys()) - {"storage_options"}
            if len(unused_keys) > 0:
                logger.warning(f"{unused_keys} will be ignored as this stage only supports 'storage_options'.")

    def _flat_edges(self, file, writer, schema, limit):
        """A shuffler partition owns complete buckets. Carry exactly the last member across pages."""
        import numpy as np
        import pyarrow.compute as pc

        from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_LSH_BUCKET_FIELD as bucket

        last_key = last_value = None
        run = largest = edges = 0
        for batch in file.iter_batches(columns=[bucket, self.document_id_field], batch_size=limit, use_threads=False):
            keys = batch.column(batch.schema.get_field_index(bucket))
            ids = batch.column(batch.schema.get_field_index(self.document_id_field)).cast(pa.int64(), safe=True)
            if keys.null_count or ids.null_count:
                raise ValueError("Incomplete flat bucket")
            if not len(ids):
                continue
            same = pc.equal(keys.slice(0, len(keys)-1), keys.slice(1)).to_numpy(zero_copy_only=False)
            carry = last_key is not None and last_key == keys[0].as_py()
            if carry:
                keep = pa.array(np.r_[True, same])
                left = pa.concat_arrays([pa.array([last_value], pa.int64()), ids.slice(0, len(ids)-1)])
                right = ids
            else:
                keep = pa.array(same)
                left, right = ids.slice(0, len(ids)-1), ids.slice(1)
            left = pc.filter(left, keep)
            if len(left):
                writer.write_table(pa.Table.from_arrays([left, pc.filter(right, keep)], schema=schema))
                edges += len(left)
            sizes = np.diff(np.r_[0, np.flatnonzero(~same)+1, len(keys)])
            if carry:
                sizes[0] += run
            largest = max(largest, int(sizes.max()))
            run = int(sizes[-1])
            last_key, last_value = keys[-1].as_py(), ids[-1].as_py()
        return edges, largest

    def _stream_edges(self, task: FileGroupTask, input_fs, limit: int) -> FileGroupTask:
        """Emit the same pairwise chain across windows. Never link different buckets."""
        import numpy as np
        import pyarrow.compute as pc

        field = self.document_id_field
        schema = pa.schema([(field + "_x", pa.int64()), (field + "_y", pa.int64())])
        output = self.output_fs.sep.join([self.output_path, f"{task.task_id}.parquet"])
        edges = largest = 0
        with pq.ParquetWriter(output, schema, filesystem=self.output_fs, compression="zstd") as writer:
            for path in task.data:
                with pq.ParquetFile(path, filesystem=input_fs) as file:
                    if pa.types.is_integer(file.schema_arrow.field(field).type):
                        size, peak = self._flat_edges(file, writer, schema, limit)
                        edges += size
                        largest = max(largest, peak)
                        continue
                    for batch in file.iter_batches(columns=[field], batch_size=min(limit, 256), use_threads=False):
                        lists = batch.column(0)
                        if lists.null_count or not (pa.types.is_list(lists.type) or pa.types.is_large_list(lists.type)):
                            raise ValueError("Expected non-null lists of bucket members")
                        offsets = lists.offsets.to_numpy()
                        largest = max(largest, int(np.diff(offsets).max(initial=0)))
                        first, stop = int(offsets[0]), int(offsets[-1])
                        # Exclude the final member of each list as an edge start. At the end of
                        # a window use one element of lookahead to keep the boundary edge.
                        for base in range(first, stop - 1, limit):
                            n = min(stop - 1 - base, limit)
                            members = lists.values.slice(base, n + 1).cast(pa.int64(), safe=True)
                            if members.null_count:
                                raise ValueError("Null document ID in LSH bucket")
                            valid = np.ones(n, dtype=np.bool_)
                            lo, hi = np.searchsorted(offsets, [base + 1, base + n + 1])
                            valid[offsets[lo:hi] - base - 1] = False
                            keep = pa.array(valid)
                            left = pc.filter(members.slice(0, n), keep)
                            if len(left):
                                right = pc.filter(members.slice(1, n), keep)
                                writer.write_table(pa.Table.from_arrays([left, right], schema=schema))
                                edges += len(left)
        return FileGroupTask(
            dataset_name=f"{task.dataset_name}_edges", data=[output],
            _metadata={**task._metadata, "storage_options": self.write_storage_options,
                       "task_weight": edges, "largest_bucket": largest},
            _stage_perf=task._stage_perf,
        )

    def process(self, task: FileGroupTask) -> FileGroupTask:
        input_fs = get_fs(task.data[0], self.read_storage_options)
        if self.edge_chunk_rows is not None:
            return self._stream_edges(task, input_fs, self.edge_chunk_rows)
        df = pq.read_table(task.data, filesystem=input_fs)
        edges = []
        for bucket_docs in df[self.document_id_field]:
            edges.extend(pairwise(bucket_docs))
        edges = [list(edge) for edge in edges]
        edges = pa.Table.from_pandas(
            pd.DataFrame(edges, columns=[f"{self.document_id_field}_x", f"{self.document_id_field}_y"])
        )

        output_path = self.output_fs.sep.join([self.output_path, f"{task.task_id}.parquet"])
        pq.write_table(edges, output_path, filesystem=self.output_fs)
        return FileGroupTask(
            dataset_name=f"{task.dataset_name}_edges",
            data=[output_path],
            _metadata={
                **task._metadata,
                "storage_options": self.write_storage_options,
                "task_weight": len(edges),
            },
            _stage_perf=task._stage_perf,
        )
