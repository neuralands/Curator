# SPDX-License-Identifier: Apache-2.0
"""Disk-backed occurrence links between native rows and project record labels."""

from __future__ import annotations

import json
import sqlite3
from collections import OrderedDict
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import ContractError
from curator_pretrain.core.handoffs import row_fingerprint
from curator_pretrain.infra.arrow_spool import ArrowSpool, bounded_tables
from curator_pretrain.infra.partitioned import partitioned_settings

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

PRIVATE = frozenset({"_marin_channel", "_marin_row_key"})
MAX_CACHED_FRAMES = 2
FUZZY_PROOF_FIELDS = (
    "dup_cluster_id",
    "dup_representative_id",
    "dup_representative_source_tag",
    "dup_containment",
    "dup_jaccard",
    "dup_novel_tokens",
    "dup_comparisons",
)


def native_row_key(row: dict) -> str:
    """Parquet represents absent optional struct fields as nulls."""

    def physical(value):  # noqa: ANN001,ANN202
        if isinstance(value, dict):
            return {key: physical(item) for key, item in value.items() if item is not None}
        if isinstance(value, (tuple, list)):
            return [physical(item) for item in value]
        return value

    return row_fingerprint(physical(row))


def parquet_rows(path: Path, batch_rows: int = 1024) -> Iterator[dict]:
    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(batch_size=batch_rows, use_threads=False):
            yield from batch.to_pylist()


class NativeRecordIndex:
    """Native signatures select occurrences; project business IDs never change."""

    def __init__(self, root: Path, config: dict):
        root.mkdir(parents=True)
        engineering = partitioned_settings(config.get("execution", {}))
        self.spool = ArrowSpool(
            root / "records.arrow",
            quota_bytes=engineering["spill_quota_bytes"],
            frame_bytes=engineering["batch_decoded_bytes"],
        )
        self.db = sqlite3.connect(root / "records.sqlite")
        self.db.execute("PRAGMA temp_store=FILE")
        self.db.execute(f"PRAGMA cache_size=-{config['artifact_io']['sqlite_cache_kib']}")
        self.db.executescript(
            "CREATE TABLE records (trace TEXT PRIMARY KEY, row_key TEXT, channel TEXT, frame INTEGER, slot INTEGER, "
            "id TEXT, native_file TEXT, native_row INTEGER, local_keep INTEGER DEFAULT 0, "
            "exact INTEGER DEFAULT 0, fuzzy INTEGER DEFAULT 0, contaminated INTEGER DEFAULT 0, "
            "matched TEXT, proof TEXT, exact_trace TEXT, exact_source TEXT, flags_loaded INTEGER DEFAULT 0) WITHOUT ROWID;"
            "CREATE INDEX signatures ON records(row_key, native_file, trace);"
            "CREATE INDEX content_ids ON records(id);"
            "CREATE UNIQUE INDEX occurrences ON records(native_file,native_row) WHERE native_file IS NOT NULL;"
        )
        self.cache: OrderedDict[int, pa.Table] = OrderedDict()
        self.schema = None

    def add(self, table: pa.Table) -> None:
        for frame in bounded_tables(table, self.spool.frame_bytes):
            offset = self.spool.bytes
            self.spool.append(frame)
            self.db.executemany(
                "INSERT INTO records(trace,row_key,channel,frame,slot,id) VALUES (?,?,?,?,?,?)",
                (
                    (
                        row["trace_record_id"],
                        row.get("_marin_row_key"),
                        row["_marin_channel"],
                        offset,
                        slot,
                        row.get("id"),
                    )
                    for slot, row in enumerate(frame.to_pylist())
                ),
            )

    def finish(self) -> None:
        self.spool.close()
        self.schema = pa.schema([f for f in self.spool.schema(table_from_rows([]).schema) if f.name not in PRIVATE])
        self.db.commit()

    def row(self, frame: int, slot: int) -> dict:
        if frame not in self.cache:
            self.cache[frame] = self.spool.read_frame(frame)
            if len(self.cache) > MAX_CACHED_FRAMES:
                self.cache.popitem(last=False)
        self.cache.move_to_end(frame)
        return {k: v for k, v in self.cache[frame].slice(slot, 1).to_pylist()[0].items() if k not in PRIVATE}

    def rows(self, kind: str = "all", basename: str | None = None) -> Iterator[dict]:
        queries = {
            "all": ("SELECT frame,slot FROM records ORDER BY trace", ()),
            "excluded": ("SELECT frame,slot FROM records WHERE channel!='data' OR local_keep=0 ORDER BY trace", ()),
            "partition": (
                "SELECT frame,slot FROM records WHERE native_file=? AND local_keep=1 ORDER BY id,trace",
                (basename,),
            ),
        }
        query, parameters = queries[kind]
        for frame, slot in self.db.execute(query, parameters):
            yield self.row(frame, slot)

    def take(self, native: dict, filename: str, offset: int, *, retained: bool) -> None:
        key = native_row_key(native)
        found = self.db.execute(
            "SELECT trace FROM records WHERE row_key=? AND channel='data' AND native_file IS NULL ORDER BY trace LIMIT 1",
            (key,),
        ).fetchone()
        if found is None:
            msg = "A native normalized occurrence has no matching source body and original record"
            raise ContractError(msg)
        self.db.execute(
            "UPDATE records SET native_file=?,native_row=?,local_keep=? WHERE trace=?",
            (filename, offset, int(retained), found[0]),
        )

    def verify_normalize(self) -> None:
        if self.db.execute("SELECT 1 FROM records WHERE channel='errors' LIMIT 1").fetchone():
            msg = "Parsing/construction errors cannot be relabeled as completed normalization exclusions"
            raise ContractError(msg)
        if self.db.execute("SELECT 1 FROM records WHERE channel='data' AND native_file IS NULL LIMIT 1").fetchone():
            msg = "Native Normalize omitted a prepared record from both main and duplicate outputs"
            raise ContractError(msg)
        self.db.commit()

    def load_marks(self, folder: Path, batch_rows: int) -> None:
        for file in sorted(folder.glob("*/decisions.parquet")):
            basename = file.parent.name + ".parquet"
            for row in parquet_rows(file, batch_rows):
                if (
                    any(
                        type(row.get(key)) is not bool
                        for key in ("exact_duplicate", "fuzzy_duplicate", "contaminated")
                    )
                    or not isinstance(row.get("matched_hashes"), list)
                    or any(type(value) is not int or not 0 <= value < 2**64 for value in row["matched_hashes"])
                ):
                    msg = "Native decision flags and match hashes must be definite typed evidence"
                    raise ContractError(msg)
                if row["fuzzy_duplicate"] and any(row.get(key) is None for key in FUZZY_PROOF_FIELDS):
                    msg = "A positive fuzzy deletion needs its actual native representative and containment proof"
                    raise ContractError(msg)
                cursor = self.db.execute(
                    "UPDATE records SET exact=?,fuzzy=?,contaminated=?,matched=?,proof=?,flags_loaded=1 "
                    "WHERE native_file=? AND native_row=? AND row_key=? AND id=? AND local_keep=1 AND flags_loaded=0",
                    (
                        int(row["exact_duplicate"]),
                        int(row["fuzzy_duplicate"]),
                        int(row["contaminated"]),
                        json.dumps(row["matched_hashes"]),
                        json.dumps({key: row.get(key) for key in FUZZY_PROOF_FIELDS}),
                        basename,
                        row["native_row_index"],
                        row["native_row_key"],
                        row["id"],
                    ),
                )
                if cursor.rowcount != 1:
                    msg = "Native decisions do not identify each actual normalized occurrence exactly once"
                    raise ContractError(msg)
        if self.db.execute("SELECT 1 FROM records WHERE local_keep=1 AND flags_loaded=0 LIMIT 1").fetchone():
            msg = "Native detection evidence does not cover the full normalized input"
            raise ContractError(msg)
        self.db.commit()

    def marks(self, identity: str) -> dict:
        value = self.db.execute(
            "SELECT exact,fuzzy,contaminated,matched,proof,exact_trace,exact_source FROM records WHERE trace=? AND local_keep=1 AND flags_loaded=1",
            (identity,),
        ).fetchone()
        if value is None:
            msg = "A project document has no completed native occurrence evidence"
            raise ContractError(msg)
        return {
            "exact_duplicate": bool(value[0]),
            "fuzzy_duplicate": bool(value[1]),
            "contaminated": bool(value[2]),
            "matched_hashes": json.loads(value[3]),
            **json.loads(value[4]),
            "exact_representative_record_id": value[5],
            "exact_representative_source": value[6],
        }

    def representative(self, content_id: str) -> str:
        found = self.db.execute(
            "SELECT trace FROM records WHERE id=? AND local_keep=1 ORDER BY exact,native_file,native_row,trace LIMIT 1",
            (content_id,),
        ).fetchone()
        if found is None:
            msg = "A native fuzzy representative is absent from its actual source"
            raise ContractError(msg)
        return found[0]

    def verify_selection(self, files: Iterable[Path], *, keep_fuzzy: bool, decontam: bool, batch_rows: int) -> None:
        self.db.execute("CREATE TABLE actual_selection (signature TEXT PRIMARY KEY, n INTEGER) WITHOUT ROWID")
        for file in files:
            self.db.executemany(
                "INSERT INTO actual_selection VALUES (?,1) ON CONFLICT(signature) DO UPDATE SET n=n+1",
                ((native_row_key(row),) for row in parquet_rows(file, batch_rows)),
            )
        self.db.execute(
            "CREATE TABLE expected_selection AS SELECT row_key AS signature,COUNT(*) AS n FROM records "
            "WHERE local_keep=1 AND exact=0 AND (?=1 OR fuzzy=0) AND (?=0 OR contaminated=0) GROUP BY row_key",
            (int(keep_fuzzy), int(decontam)),
        )
        for query in (
            "SELECT * FROM actual_selection EXCEPT SELECT * FROM expected_selection LIMIT 1",
            "SELECT * FROM expected_selection EXCEPT SELECT * FROM actual_selection LIMIT 1",
        ):
            if self.db.execute(query).fetchone():
                msg = "Native consolidated bodies/multiplicities differ from the complete native decisions"
                raise ContractError(msg)

    def close(self) -> None:
        if not self.spool.stream.closed:
            self.spool.close()
        self.db.close()
        self.cache.clear()
