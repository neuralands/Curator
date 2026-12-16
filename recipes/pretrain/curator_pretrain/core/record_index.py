# SPDX-License-Identifier: Apache-2.0
"""Disposable, single-coordinator spill indexes for exact cohort validation.

This is not a lease database. No WAL, shared transaction or durable state is
used; artifact publication remains the only transaction boundary.
"""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING, Self

from curator_pretrain.core.contracts import ContractError

if TYPE_CHECKING:
    from collections.abc import Iterable


class EvidenceIndex:
    def __init__(self, *, cache_kib: int = 16384):
        self.cache_kib = cache_kib

    def __enter__(self) -> Self:
        # An empty filename creates a private, spillable SQLite database that
        # SQLite itself disposes of on close. A caller-managed directory can
        # still contain a deferred NFS unlink when the evidence check returns.
        self.connection = sqlite3.connect("")
        try:
            for statement in (
                "PRAGMA journal_mode=OFF",
                "PRAGMA synchronous=OFF",
                "PRAGMA temp_store=FILE",
                "PRAGMA mmap_size=0",
            ):
                self.connection.execute(statement)
            self.connection.execute(f"PRAGMA cache_size=-{int(self.cache_kib)}")
            self.connection.execute(
                "CREATE TABLE records (cohort TEXT, identity TEXT, row_hash TEXT, flag INTEGER, "
                "PRIMARY KEY(cohort, identity)) WITHOUT ROWID"
            )
        except BaseException:
            self.connection.close()
            raise
        return self

    def add(self, cohort: str, records: Iterable[tuple[str, str, int | None]]) -> None:
        self.add_cohorts((cohort, identity, row_hash, flag) for identity, row_hash, flag in records)

    def add_cohorts(self, records: Iterable[tuple[str, str, str, int | None]]) -> None:
        def checked() -> Iterable[tuple[str, str, str, int | None]]:
            for cohort, identity, row_hash, flag in records:
                if not isinstance(identity, str) or not identity:
                    msg = "Record evidence requires nonempty string identities"
                    raise ContractError(msg)
                yield cohort, identity, row_hash, flag

        try:
            self.connection.executemany("INSERT INTO records VALUES (?,?,?,?)", checked())
        except sqlite3.IntegrityError as exc:
            msg = "Duplicate record identity in a frozen evidence cohort"
            raise ContractError(msg) from exc

    def count(self, cohort: str) -> int:
        return self.connection.execute("SELECT COUNT(*) FROM records WHERE cohort=?", (cohort,)).fetchone()[0]

    def mismatch(self, left: str, right: str, *, compare_hash: bool = True, flag: int | None = None) -> bool:
        return (
            self.connection.execute(
                "SELECT 1 FROM records a LEFT JOIN records b ON b.cohort=? AND a.identity=b.identity "
                "WHERE a.cohort=? AND (? IS NULL OR a.flag=?) "
                "AND (b.identity IS NULL OR (? AND a.row_hash != b.row_hash)) LIMIT 1",
                (right, left, flag, flag, int(compare_hash)),
            ).fetchone()
            is not None
        )

    def equal(self, left: str, right: str, *, compare_hash: bool = True) -> bool:
        return self.count(left) == self.count(right) and not self.mismatch(left, right, compare_hash=compare_hash)

    def contains(self, cohort: str, identity: str) -> bool:
        return (
            self.connection.execute(
                "SELECT 1 FROM records WHERE cohort=? AND identity=?", (cohort, identity)
            ).fetchone()
            is not None
        )

    def __exit__(self, *_: object) -> None:
        self.connection.close()
