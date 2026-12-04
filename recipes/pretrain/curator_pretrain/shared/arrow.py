# SPDX-License-Identifier: Apache-2.0
"""NeMo extensions for source provenance, complete channels and artifact receipts."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import pyarrow as pa
    from nemo_curator.tasks import DocumentBatch


def _physical_table(batch: DocumentBatch) -> pa.Table:
    """Keep physical fields, without fragile Pandas extension-dtype/index metadata."""
    table = batch.to_pyarrow()
    metadata = table.schema.metadata
    if metadata and b"pandas" in metadata:
        table = table.replace_schema_metadata({key: value for key, value in metadata.items() if key != b"pandas"})
    return table
