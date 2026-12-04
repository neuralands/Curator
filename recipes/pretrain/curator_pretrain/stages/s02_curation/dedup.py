# SPDX-License-Identifier: Apache-2.0
"""Bounded Marin-compatible detection; candidate generation never deletes data."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import xxhash

from curator_pretrain._vendor.marin_cluster import (
    ClusterDedupParams,
    find_candidate_duplicates,
    resolve_duplicate_clusters,
)
from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError

if TYPE_CHECKING:
    from types import ModuleType


@dataclass(frozen=True)
class MinHashParams:
    ngram_size: int = 5
    num_perms: int = 286
    num_bands: int = 26
    seed: int = 42
    text_cap_chars: int | None = 500_000

    def __post_init__(self) -> None:
        if any(
            not isinstance(value, int) or isinstance(value, bool)
            for name, value in self.__dict__.items()
            if name != "text_cap_chars" or value is not None
        ):
            msg = "Native MinHash parameters must be integers"
            raise ContractError(msg)
        if (
            self.ngram_size < 1
            or self.num_perms < 1
            or self.num_bands < 1
            or self.num_perms % self.num_bands
            or (self.text_cap_chars is not None and self.text_cap_chars < 1)
            or not 0 <= self.seed < 2**64
        ):
            msg = "Invalid character MinHash parameters"
            raise ContractError(msg)


def content_id(text: str) -> str:
    return xxhash.xxh3_128_hexdigest(text.encode("utf-8"))


def arrow_text_prefix(texts: pa.Array, maximum_chars: int | None) -> pa.Array:
    """Match Python's normalized-text prefix without per-document string objects."""
    prefix = texts if maximum_chars is None else pc.utf8_slice_codeunits(texts, start=0, stop=maximum_chars)
    return pc.cast(prefix, pa.string())


def lsh_band_keys(buckets: pa.Array, band: int) -> pa.Array:
    """Keep NeMo's exact band-prefixed decimal keys in Arrow's native kernels."""
    return pc.binary_join_element_wise(f"b{band}_", pc.cast(pc.list_element(buckets, band), pa.string()), "")


def canonical_source_order(row: dict[str, Any]) -> tuple[Any, ...]:
    locator = json.loads(row["trace_source_locator"])
    return (
        row["trace_source_id"],
        locator["file_order"],
        locator.get("row_group", 0),
        locator["row_index"],
        row["trace_record_id"],
    )


def normalized_source_order(row: dict[str, Any]) -> tuple[str, int, str, str]:
    """Use frozen normalized shard/row positions; retain the legacy one-shard view."""
    position = (
        f"{row['trace_normalize_row_index']:020d}" if "trace_normalize_row_index" in row else row["trace_content_hash"]
    )
    return row["trace_source_id"], row.get("trace_normalize_partition", 0), position, row["trace_record_id"]


def mark_exact(rows: list[dict[str, Any]], *, normalized_order: bool = False) -> list[dict[str, Any]]:
    representatives: dict[str, str] = {}
    attributes = []

    for row in sorted(rows, key=normalized_source_order if normalized_order else canonical_source_order):
        key = row["trace_content_hash"]
        record_id = row["trace_record_id"]
        representative = representatives.setdefault(key, record_id)
        attributes.append(
            {
                "trace_record_id": record_id,
                "exact_duplicate": representative != record_id,
                "exact_group": key,
                "exact_representative_record_id": representative,
            }
        )
    return attributes


def _check_native(dupekit: ModuleType) -> None:
    """Known outputs from the pinned Marin tests detect incompatible native wheels."""
    probes = [b"", b"ascii shingle", "naïve 中文".encode(), b"\x00\xff", b"long shingle " * 64]
    if list(dupekit.hash_xxh3_64_batch(probes)) != [xxhash.xxh3_64_intdigest(value) for value in probes] or any(
        dupekit.hash_xxh3_128(value) != xxhash.xxh3_128_intdigest(value) for value in probes
    ):
        msg = "XXH3 adapters differ from Marin's native 64/128-bit hashing"
        raise ContractError(msg)
    vectors = ["ascii text for minhash", "naïve café text", "tiny", ""]
    expected = [
        [141685336939587008, 1496994699323061486, 1651319965729644324, 683409266644494111],
        [796668610022495371, 1478408615390012735, 2970420477520494696, 3003677083264146706],
        [16072872466350250770, 14657179075576985902, 12503415097090635938, 8969363072275430507],
        [2476109827587840581, 5300362173287906356, 8828609975635180869, 801036783346226840],
    ]
    stage = dupekit.Transformation.MinHash(input_col="text", output_col="sig", num_perms=4, ngram_size=5, seed=1)
    actual = dupekit.transform(pa.RecordBatch.from_pydict({"text": vectors}), [stage])["sig"].to_pylist()
    if actual != expected:
        msg = "Native MinHash differs from the pinned Marin golden vectors"
        raise ContractError(msg)
    clean = dupekit.Transformation.CleanText(input_col="text", output_col="clean")
    actual_clean = dupekit.transform(pa.RecordBatch.from_pydict({"text": ["  NAÏVE\u2003CAFÉ...  ", "ΟΣ"]}), [clean])
    if actual_clean["clean"].to_pylist() != ["naïve café", "ος"]:
        msg = "Native CleanText differs from the pinned Marin Unicode rules"
        raise ContractError(msg)
    # Pinned Rust compute_lsh hashes eleven native uint64s per band with XXH3-64.
    band_batch = pa.RecordBatch.from_pydict(
        {"signature": [list(range(286))]}, schema=pa.schema([("signature", pa.list_(pa.uint64()))])
    )
    band_stage = dupekit.Transformation.MinHashLSH(input_col="signature", output_col="buckets", num_bands=26)
    expected_bands = [
        1824298142554521503,
        12753869249253939112,
        17743060507621617101,
        13336528436800100030,
        8557510033260007857,
        11541467642399405938,
        1208335052637171467,
        3109772628214570102,
        6185006077646788784,
        8902089963106785520,
        7507493445892881606,
        17392752796330395544,
        12366048273753586802,
        5747140003173259985,
        17198170675529431796,
        15054546803165574566,
        5875254662553544532,
        12166180957480275701,
        8923876191862859119,
        7694700664712688849,
        7118596160840616832,
        4102064853720607932,
        15362925997944397246,
        1309622814484381650,
        7575265451723902658,
        17831449458628746141,
    ]
    if dupekit.transform(band_batch, [band_stage])["buckets"][0].as_py() != expected_bands:
        msg = "Native LSH band hashing differs from the pinned Marin little-endian baseline"
        raise ContractError(msg)


def minhash_attributes(rows: list[dict[str, Any]], params: MinHashParams) -> list[dict[str, Any]]:
    if not rows:
        return []
    try:
        import dupekit
    except ImportError as exc:
        msg = "Marin's pinned dupekit native backend is required; see the README native setup"
        raise ContractError(msg) from exc
    _check_native(dupekit)
    batch = pa.RecordBatch.from_pydict({"text": [row["text"][: params.text_cap_chars] for row in rows]})
    steps = [
        dupekit.Transformation.CleanText(input_col="text", output_col="clean_text"),
        dupekit.Transformation.MinHash(
            input_col="clean_text",
            output_col="signature",
            num_perms=params.num_perms,
            ngram_size=params.ngram_size,
            seed=params.seed,
        ),
        dupekit.Transformation.MinHashLSH(input_col="signature", output_col="buckets", num_bands=params.num_bands),
    ]
    result = dupekit.transform(batch, steps)
    return [
        {
            "trace_record_id": row["trace_record_id"],
            "minhash_signature_uint64": [str(value) for value in (signature or [])],
            "lsh_buckets_uint64": [str(value) for value in (buckets or [])],
            "text_truncated": params.text_cap_chars is not None and len(row["text"]) > params.text_cap_chars,
            "compared_prefix_chars": min(len(row["text"]), params.text_cap_chars)
            if params.text_cap_chars is not None
            else len(row["text"]),
        }
        for row, signature, buckets in zip(
            rows, result["signature"].to_pylist(), result["buckets"].to_pylist(), strict=True
        )
    ]


def cluster_candidates(rows: list[dict[str, Any]], signatures: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_id = {row["trace_record_id"]: row for row in signatures}
    if len(signatures) != len(rows) or len(by_id) != len(rows) or set(by_id) != {r["trace_record_id"] for r in rows}:
        msg = "MinHash attributes must cover every distinct business record"
        raise ContractError(msg)
    buckets = [by_id[row["trace_record_id"]]["lsh_buckets_uint64"] for row in rows]
    parents = list(range(len(rows)))

    def root(index: int) -> int:
        while parents[index] != index:
            parents[index] = parents[parents[index]]
            index = parents[index]
        return index

    seen: dict[tuple[int, int], int] = {}
    for index, values in enumerate(buckets):
        for band, value in enumerate(values or []):
            previous = seen.setdefault((band, value), index)
            left, right = root(previous), root(index)
            parents[max(left, right)] = min(left, right)
    groups: dict[int, list[int]] = defaultdict(list)
    for index in range(len(rows)):
        groups[root(index)].append(index)
    result = []
    for members in groups.values():
        cluster_id = min(rows[index]["trace_record_id"] for index in members)
        for index in members:
            result.append(
                {
                    "trace_record_id": rows[index]["trace_record_id"],
                    "dup_cluster_id": cluster_id,
                    "candidate_cluster_size": len(members),
                    "text_truncated": by_id[rows[index]["trace_record_id"]]["text_truncated"],
                    "compared_prefix_chars": by_id[rows[index]["trace_record_id"]]["compared_prefix_chars"],
                    "cc_converged": True,
                    "cc_backend": "bounded_union_find",
                }
            )
    return result


def verify_candidates(  # noqa: PLR0913
    rows: list[dict[str, Any]],
    candidates: list[dict[str, Any]],
    params: ClusterDedupParams | None = None,
    maximum_document_chars: int = 8_388_608,
    maximum_cluster_chars: int = 268_435_456,
    max_cluster_size: int = 100_000,
) -> list[dict[str, Any]]:
    params = params or ClusterDedupParams()
    by_id = {row["trace_record_id"]: row for row in rows}
    if (
        len(by_id) != len(rows)
        or len(candidates) != len(rows)
        or {a["trace_record_id"] for a in candidates} != set(by_id)
    ):
        msg = "Candidate attributes must cover every distinct business record"
        raise ContractError(msg)
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for attribute in candidates:
        groups[attribute["dup_cluster_id"]].append(attribute)
    output = []
    for cluster_id, attributes in sorted(groups.items()):
        if (
            len(attributes) >= max_cluster_size
            or sum(min(len(by_id[a["trace_record_id"]]["text"]), maximum_document_chars) for a in attributes)
            > maximum_cluster_chars
        ):
            msg = "Marin large-cluster splitting/batching requires distributed integration; no silent truncation"
            raise ContractError(msg)
        attributes.sort(
            key=lambda a: (
                by_id[a["trace_record_id"]]["trace_content_hash"],
                normalized_source_order(by_id[a["trace_record_id"]]),
            )
        )
        texts = [by_id[a["trace_record_id"]]["text"][:maximum_document_chars] for a in attributes]
        removals = resolve_duplicate_clusters(texts, find_candidate_duplicates(texts, params), params)
        removed = {r.member_index: r for r in removals}
        for index, attribute in enumerate(attributes):
            removal = removed.get(index)
            row = by_id[attribute["trace_record_id"]]
            representative = attributes[removal.representative_index]["trace_record_id"] if removal else None
            output.append(
                {
                    **attribute,
                    "dup_cluster_id": cluster_id,
                    "fuzzy_duplicate": removal is not None,
                    "dup_representative_record_id": representative,
                    "dup_representative_source": by_id[representative]["trace_source_id"] if representative else None,
                    "dup_containment": removal.containment if removal else None,
                    "dup_jaccard": removal.jaccard if removal else None,
                    "dup_novel_words": removal.novel_tokens if removal else None,
                    "dup_comparisons_until_removal": removal.comparisons if removal else None,
                    "verification_prefix_chars": min(len(row["text"]), maximum_document_chars),
                    "coverage_limited": len(row["text"]) > maximum_document_chars
                    or len(attributes) > params.exact_scan_maximum,
                    "reference_commit": MARIN_COMMIT,
                }
            )
    return output


def select_dedup_preview(
    rows: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """A pending-eval preview; exemptions never erase detection evidence."""
    kept, rejected, decisions = [], [], []
    for row in rows:
        exempt = bool(row.get("trace_keep_fuzzy_duplicates", False))
        if row.get("exact_duplicate"):
            reason, keep = "exact_duplicate", False
        elif row.get("fuzzy_duplicate") and not exempt:
            reason, keep = "fuzzy_duplicate", False
        else:
            reason, keep = ("fuzzy_exempt_source" if row.get("fuzzy_duplicate") else "not_marked_duplicate"), True
        result = {**row, "fuzzy_exempt_source": exempt, "decontamination_status": "eval_pending"}
        (kept if keep else rejected).append(result)
        decisions.append(
            {
                "trace_record_id": row["trace_record_id"],
                "decision": "keep" if keep else "reject",
                "reason_code": reason,
            }
        )
    return kept, rejected, decisions
