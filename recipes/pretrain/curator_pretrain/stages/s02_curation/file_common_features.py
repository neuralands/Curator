# SPDX-License-Identifier: Apache-2.0
"""Disk DF counters with the same frozen-prefix and per-document Marin semantics."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, file_sha256
from curator_pretrain.stages.s02_curation.decontamination import _bloom_hash, _extract_features, ngram_config

if TYPE_CHECKING:
    from collections.abc import Container, Iterable, Iterator

EVIDENCE_SCHEMA = pa.schema(
    [
        ("trace_record_id", pa.string()),
        ("source_id", pa.string()),
        ("sample_kind", pa.string()),
        ("sample_order", pa.int64()),
        ("feature_hash_uint64", pa.string()),
        ("local_df", pa.int64()),
        ("global_df_contribution", pa.int64()),
        ("local_documents", pa.int64()),
        ("global_documents", pa.int64()),
        ("local_threshold", pa.int64()),
        ("local_drop", pa.bool_()),
        ("global_df", pa.int64()),
        ("source_df", pa.int64()),
        ("global_drop", pa.bool_()),
    ]
)


@dataclass
class DropSetFiles:
    sources: dict[str, tuple[str, str]]
    global_file: tuple[str, str]

    def __contains__(self, source: str) -> bool:
        return source in self.sources

    def __getitem__(self, source: str) -> frozenset[int]:
        return _load_drop_pair(self.global_file, self.sources[source])


@lru_cache(maxsize=1)
def _load_drop_pair(global_file: tuple[str, str], local_file: tuple[str, str]) -> frozenset[int]:
    values = set()
    for filename, sha in (global_file, local_file):
        path = Path(filename)
        if file_sha256(path) != sha:
            msg = "Common-feature drop file changed"
            raise ContractError(msg)
        with pq.ParquetFile(path) as parquet:
            for batch in parquet.iter_batches(columns=["feature_hash_uint64"], batch_size=1024):
                values.update(int(value) for value in batch["feature_hash_uint64"].to_pylist())
        if file_sha256(path) != sha:
            msg = "Common-feature drop file changed while reading"
            raise ContractError(msg)
    return frozenset(values)


class CommonFeatureIndex:
    def __init__(self, folder: Path, policy: dict, *, cache_kib: int, quota_bytes: int):
        folder.mkdir(parents=True, exist_ok=False)
        self.folder, self.settings, self.quota_bytes = folder, policy["common_features"], quota_bytes
        self.ngram = ngram_config(policy)
        self.path = folder / "counts.sqlite"
        self.db = sqlite3.connect(self.path)
        for sql in (
            "PRAGMA journal_mode=OFF",
            "PRAGMA synchronous=OFF",
            "PRAGMA temp_store=FILE",
            "PRAGMA mmap_size=0",
        ):
            self.db.execute(sql)
        self.db.execute(f"PRAGMA cache_size=-{int(cache_kib)}")
        self.db.execute(
            "CREATE TABLE features (source TEXT, feature BLOB, local_df INTEGER, global_df INTEGER, PRIMARY KEY(source,feature)) WITHOUT ROWID"
        )
        self.db.execute(
            "CREATE TABLE samples (source TEXT, ordinal INTEGER, identity TEXT, local INTEGER, PRIMARY KEY(source,ordinal)) WITHOUT ROWID"
        )
        self.sources = {}

    def build(self, rows: Iterable[dict], membership: Container[int]) -> None:
        for row in rows:
            source = row["trace_source_id"]
            state = self.sources.setdefault(source, {"seen": 0, "local": 0, "global": 0})
            ordinal = state["seen"]
            state["seen"] += 1
            if ordinal >= self.settings["global_sample_docs"] or not row["text"]:
                continue
            local = ordinal < self.settings["source_sample_docs"]
            state["global"] += 1
            state["local"] += int(local)
            hashes = {_bloom_hash(feature) for feature in _extract_features(row["text"], self.ngram)}
            self.db.executemany(
                "INSERT INTO features VALUES (?,?,?,1) ON CONFLICT(source,feature) DO UPDATE SET local_df=local_df+excluded.local_df,global_df=global_df+1",
                ((source, value.to_bytes(8, "big"), int(local)) for value in hashes if value in membership),
            )
            self.db.execute(
                "INSERT INTO samples VALUES (?,?,?,?)", (source, ordinal, row["trace_record_id"], int(local))
            )
            if state["global"] % 1024 == 0:
                self._quota()
        self.db.execute(
            "CREATE TABLE global_features AS SELECT feature,sum(global_df) AS documents,count(*) AS sources FROM features GROUP BY feature"
        )
        self.db.execute("CREATE UNIQUE INDEX global_feature_key ON global_features(feature)")
        self._quota()

    def _quota(self) -> None:
        self.db.commit()
        if self.path.stat().st_size > self.quota_bytes:
            msg = "Common-feature scratch quota exhausted; no partial decontamination result"
            raise ContractError(msg)

    def _threshold(self, source: str) -> int:
        return max(
            self.settings["source_common_min_abs"],
            int(self.settings["source_common_fraction"] * self.sources[source]["local"]),
        )

    def _global(self) -> Iterator[tuple]:
        return iter(
            self.db.execute(
                "SELECT feature,documents,sources FROM global_features WHERE documents>=? AND sources>=? ORDER BY feature",
                (self.settings["global_common_min_abs"], self.settings["global_common_min_sources"]),
            )
        )

    def evidence(self) -> Iterator[dict]:
        for source, state in sorted(self.sources.items()):
            threshold = self._threshold(source)
            for ordinal, identity, local in self.db.execute(
                "SELECT ordinal,identity,local FROM samples WHERE source=? ORDER BY ordinal", (source,)
            ):
                yield {
                    "trace_record_id": identity,
                    "source_id": source,
                    "sample_kind": "local_and_global" if local else "global",
                    "sample_order": ordinal,
                }
            for feature, local, global_ in self.db.execute(
                "SELECT feature,local_df,global_df FROM features WHERE source=? ORDER BY feature", (source,)
            ):
                yield {
                    "source_id": source,
                    "feature_hash_uint64": str(int.from_bytes(feature, "big")),
                    "local_df": local,
                    "global_df_contribution": global_,
                    "local_documents": state["local"],
                    "global_documents": state["global"],
                    "local_threshold": threshold,
                    "local_drop": local >= threshold,
                }
        for feature, documents, sources in self._global():
            yield {
                "source_id": "_global",
                "feature_hash_uint64": str(int.from_bytes(feature, "big")),
                "global_df": documents,
                "source_df": sources,
                "global_drop": True,
            }

    def drop_files(self) -> DropSetFiles:
        from nemo_curator.stages.text.io.writer.parquet import ParquetWriter

        from curator_pretrain.infra.external_sort import table_batches

        writer = ParquetWriter(path=str(self.folder), write_kwargs={"compression": "zstd"})
        schema = pa.schema([("feature_hash_uint64", pa.string())])
        global_path = self.folder / "global-drop.parquet"
        writer.write_batches(
            table_batches(
                ({"feature_hash_uint64": str(int.from_bytes(key, "big"))} for key, _, _ in self._global()),
                schema,
                1024,
            ),
            str(global_path),
            schema=schema,
        )
        sources = {}
        for number, source in enumerate(sorted(self.sources)):
            path = self.folder / f"local-drop-{number:06d}.parquet"
            values = self.db.execute(
                "SELECT feature FROM features WHERE source=? AND local_df>=? ORDER BY feature",
                (source, self._threshold(source)),
            )
            writer.write_batches(
                table_batches(
                    ({"feature_hash_uint64": str(int.from_bytes(row[0], "big"))} for row in values), schema, 1024
                ),
                str(path),
                schema=schema,
            )
            sources[source] = str(path), file_sha256(path)
        return DropSetFiles(sources, (str(global_path), file_sha256(global_path)))

    def close(self) -> None:
        self.db.close()
