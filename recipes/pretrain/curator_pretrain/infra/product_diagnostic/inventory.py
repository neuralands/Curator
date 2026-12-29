# SPDX-License-Identifier: Apache-2.0
"""L2 private diagnostic storage/byte accounting; original row and label builders stay unchanged."""

from __future__ import annotations

import hashlib
import os
import stat
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Self

from curator_pretrain.core.artifacts import file_sha256
from curator_pretrain.core.contracts import ContractError, canonical_json
from curator_pretrain.infra.sealed_files import SealedFileChecks

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from curator_pretrain.core.artifacts import Snapshot
    from curator_pretrain.core.contracts import ArtifactRef


def row_memory(value: object) -> int:
    # Conservative charge for the live Python rows and their Arrow conversion.
    # It is independent of the JSON escape expansion and does not change row bytes.
    if isinstance(value, str):
        return sys.getsizeof(value) + (len(value) if value.isascii() else 4 * len(value))
    if isinstance(value, dict):
        return sys.getsizeof(value) + sum(row_memory(k) + row_memory(v) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return sys.getsizeof(value) + sum(row_memory(v) for v in value)
    return 2 * sys.getsizeof(value)


def _parallel_ordered[T, R](items: Iterable[T], fn: Callable[[T], R], workers: int = 6) -> Iterator[R]:
    pending = deque()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for item in items:
            if len(pending) >= workers:
                yield pending.popleft().result()
            pending.append(pool.submit(fn, item))
        while pending:
            yield pending.popleft().result()


def inventory(snapshot: Snapshot, metadata: dict, *, receipts: dict | None = None, workers: int = 6) -> list[dict]:
    import pyarrow.parquet as pq

    from curator_pretrain.infra.route_index import route_inventory

    def one(path: Path) -> dict:
        with path.open("rb") as f:
            os.fsync(f.fileno())
        rel = path.relative_to(snapshot.work).as_posix()
        st = path.stat()
        fact = (receipts or {}).get(rel)
        if fact is not None and fact["bytes"] != st.st_size:
            msg = "Completed shard size changed"
            raise ContractError(msg)
        item = {"path": rel, "bytes": st.st_size, "sha256": fact["sha256"] if fact is not None else file_sha256(path)}
        if path.suffix == ".parquet" and not rel.startswith("raw/"):
            with pq.ParquetFile(path) as parquet:
                item["rows"] = parquet.metadata.num_rows
                item["schema"] = str(parquet.schema_arrow)
                if rel.startswith("data/") and metadata.get("level") in {"L1", "L2"}:
                    routes = route_inventory(parquet)
                    if routes:
                        item["route_index"] = routes
        return item

    files = (p for p in sorted(snapshot.work.rglob("*")) if p.is_file())
    result = list(_parallel_ordered(files, one, workers))
    with (snapshot.work / "files.jsonl").open("xb") as f:
        for item in result:
            f.write(canonical_json(item) + b"\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class PipelinedCopy:
    """Bounded asynchronous copy of closed private shards; commit requires all original audits."""

    def __init__(self, source: Path, out: Path, workers: int = 4) -> None:
        self.source = source
        self.out = out
        self.workers = workers
        self.stage = out.with_name(out.name + ".partial")
        self.stage.mkdir(mode=0o700)
        self._root = self.stage.lstat()
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="l2-copy-coordinator")
        self.waves = []
        self.copied = {}
        self.scheduled = set()
        self.wall_total = 0.0

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.pool.shutdown(wait=True, cancel_futures=True)

    def copy_one(self, rel: str | Path) -> tuple[str, int, str]:
        self._check_root()
        rel = Path(rel)
        if rel.is_absolute() or ".." in rel.parts:
            msg = "Invalid L2 inventory relative path"
            raise ContractError(msg)
        a = self.source / rel
        b = self.stage / rel
        b.parent.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        size = 0
        with a.open("rb") as inp, b.open("xb") as out:
            while data := inp.read(4 << 20):
                digest.update(data)
                out.write(data)
                size += len(data)
            out.flush()
            os.fsync(out.fileno())
        sha = digest.hexdigest()
        return rel.as_posix(), size, sha

    def start(self, paths: Iterable[Path]) -> None:
        # The input is only closed data/label files. The list contains small path descriptors.
        paths = tuple(Path(p).relative_to(self.source).as_posix() for p in paths)
        if len(set(paths)) != len(paths) or self.scheduled.intersection(paths):
            msg = "Duplicate copy scheduling"
            raise ContractError(msg)
        self.scheduled.update(paths)

        def wave() -> tuple[list[tuple[str, int, str]], float]:
            began = time.monotonic()
            results = list(_parallel_ordered(paths, self.copy_one, self.workers))
            return results, time.monotonic() - began

        self.waves.append(self.pool.submit(wave))

    def _check_root(self) -> None:
        current = self.stage.lstat()
        if not stat.S_ISDIR(current.st_mode) or not os.path.samestat(current, self._root):
            msg = "Private L2 staging directory was replaced"
            raise ContractError(msg)

    def _verify(self, expected: dict[str, tuple[int, str]], checks: SealedFileChecks, *, fresh: bool) -> None:
        self._check_root()
        files = set()
        for path in self.stage.rglob("*"):
            mode = path.lstat().st_mode
            if stat.S_ISREG(mode):
                files.add(path.relative_to(self.stage).as_posix())
            elif not stat.S_ISDIR(mode):
                msg = "Invalid file in private L2 staging directory"
                raise ContractError(msg)
        if files != expected.keys():
            msg = "Final shared files do not match full audited inventory"
            raise ContractError(msg)

        def verify(member: tuple[str, tuple[int, str]]) -> None:
            relative, proof = member
            digest, _, size = checks.checksum(self.stage / relative, fresh=fresh)
            if (size, digest) != proof:
                msg = f"Final shared output checksum mismatch: {relative}"
                raise ContractError(msg)

        for _ in _parallel_ordered(expected.items(), verify, self.workers):
            pass

    def finish(
        self, items: list[dict], build_receipt: Callable[[str], dict], *, parents: tuple[ArtifactRef, ...] = ()
    ) -> dict:
        for future in self.waves:
            receipts, elapsed = future.result()
            self.wall_total += elapsed
            for rel, size, sha in receipts:
                self.copied[rel] = (size, sha)
        expected = {item["path"]: (item["bytes"], item["sha256"]) for item in items}
        if len(items) != len(expected) or self.copied != expected:
            msg = "Final shared files do not match full audited inventory"
            raise ContractError(msg)
        inventory = hashlib.sha256()
        inventory_bytes = 0
        for item in items:
            line = canonical_json(item) + b"\n"
            inventory.update(line)
            inventory_bytes += len(line)
        inventory_proof = (inventory_bytes, inventory.hexdigest())
        if self.copy_one("files.jsonl")[1:] != inventory_proof:
            msg = "L2 inventory copy differs from audited contents"
            raise ContractError(msg)
        expected["files.jsonl"] = inventory_proof
        checks = SealedFileChecks()
        self._verify(expected, checks, fresh=True)
        receipt = build_receipt(inventory_proof[1])
        if not isinstance(receipt, dict) or receipt.get("inventory_sha256") != inventory_proof[1]:
            msg = "Private L2 receipt does not bind the audited inventory"
            raise ContractError(msg)
        if (
            receipt.get("status") != "diagnostic_l2_payload_audited"
            or receipt.get("formal_l2_satisfied") is not False
            or receipt.get("eligible_for_training") is not False
            or receipt.get("input_refs") != [ref.to_dict() for ref in parents]
        ):
            msg = "Private L2 receipt has inconsistent authority or input references"
            raise ContractError(msg)
        self._check_root()
        payload = canonical_json(receipt) + b"\n"
        name = "rehearsal-receipt.json"
        expected[name] = len(payload), hashlib.sha256(payload).hexdigest()
        with (self.stage / name).open("xb") as file:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
        directories = (p for p in self.stage.rglob("*") if p.is_dir() and not p.is_symlink())
        for path in [*sorted(directories, key=lambda p: len(p.parts), reverse=True), self.stage]:
            _sync_directory(path)
        # The receipt builder and directory sync run after the first audit. Recheck
        # membership and the receipt too. Whole-second versions are rehashed.
        self._verify(expected, checks, fresh=False)
        if self.out.exists() or self.out.is_symlink():
            msg = "L2 output already exists"
            raise ContractError(msg)
        self.stage.rename(self.out)
        _sync_directory(self.out.parent)
        return receipt
