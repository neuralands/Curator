# SPDX-License-Identifier: Apache-2.0
"""Column-only projections at the Product worker boundary. The original key rows remain authoritative."""

import pyarrow as pa
import pyarrow.compute as pc

from curator_pretrain.core.contracts import ContractError


def pack_text(keys: pa.Table, text: pa.Table, domains: pa.Table) -> pa.Table:
    """Transport identity and domain columns once. Never infer them from positions alone."""
    if not (
        keys["rid"].equals(text["trace_record_id"])
        and keys["version"].equals(text["trace_content_hash"])
        and keys["domain"].equals(domains["domain"])
    ):
        msg = "Prepared text, domains and occurrence keys have different order or versions"
        raise ContractError(msg)
    return text.select(["text"])


def restore_text(keys: pa.Table, payload: pa.Table) -> tuple[pa.Table, pa.Table]:
    if len(keys) != len(payload) or payload.column_names != ["text"]:
        msg = "Unexpected compact text coverage"
        raise ContractError(msg)
    text = pa.table({"trace_record_id": keys["rid"], "text": payload["text"], "trace_content_hash": keys["version"]})
    return text, keys.select(["domain"])


def domain_groups(table: pa.Table) -> dict[str, pa.Array | None]:
    """One domain uses the original table. Multi-domain gathers preserve occurrence order."""
    domains = table["domain"]
    if domains.null_count:
        msg = "Missing route for prepared occurrence"
        raise ContractError(msg)
    names = sorted(pc.unique(domains).to_pylist())
    if len(names) == 1:
        return {names[0]: None}
    return {name: pc.indices_nonzero(pc.equal(domains, name)) for name in names}
