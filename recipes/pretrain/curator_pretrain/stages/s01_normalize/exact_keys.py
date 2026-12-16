# SPDX-License-Identifier: Apache-2.0
"""Attach the native NeMo MD5 of finalized text before source and global decisions."""

from dataclasses import dataclass, field

import pyarrow as pa
from nemo_curator.stages.base import ProcessingStage
from nemo_curator.stages.resources import Resources
from nemo_curator.tasks import DocumentBatch

from curator_pretrain.shared.arrow import _physical_table

KEY = "trace_native_exact_md5"
CONTENT = "trace_md5_content_hash"


@dataclass
class NativeExactKeys(ProcessingStage[DocumentBatch, DocumentBatch]):
    name: str = "nemo_shared_exact_keys"
    resources: Resources = field(default_factory=lambda: Resources(cpus=1, gpus=1))
    scratch: str = "."
    accepts_empty_schema = True
    compact_gpu_safe = True

    def inputs(self):
        return ["data"], ["trace_record_id", "text", "trace_content_hash"]

    def outputs(self):
        return ["data"], [KEY, CONTENT]

    def process(self, batch):
        import cudf
        from nemo_curator.stages.deduplication.exact.identification import (
            EXACT_DUPLICATE_GROUP_FIELD,
            ExactDuplicateIdentification,
        )

        table = _physical_table(batch)
        if len(table):
            native = ExactDuplicateIdentification(
                output_path=self.scratch, text_field="text", id_field="trace_record_id", assign_id=False, normalize_text=False
            )
            frame = cudf.DataFrame.from_arrow(table.select(["trace_record_id", "text"]))
            keys = native.hash_frame(frame)[EXACT_DUPLICATE_GROUP_FIELD].to_arrow().cast(pa.string())
        else:
            keys = pa.array([], type=pa.string())
        for name, data in ((KEY, keys), (CONTENT, table["trace_content_hash"])):
            column = table.schema.get_field_index(name)
            table = table.set_column(column, name, data) if column >= 0 else table.append_column(name, data)
        return DocumentBatch(
            data=table, dataset_name=batch.dataset_name, _metadata=batch._metadata, _stage_perf=batch._stage_perf
        )


def prepare_keys(pipeline, parent):
    meta = pipeline.store.verify(parent)["metadata"]
    return pipeline._map(
        "nemo_prepare_exact_keys",
        parent,
        [NativeExactKeys()],
        {"hash": "nemo_md5", "normalize_text": False},
        metadata={**meta, "processing_role": "source_exact_keys", "exact_keys_parent": parent.to_dict()},
    )
