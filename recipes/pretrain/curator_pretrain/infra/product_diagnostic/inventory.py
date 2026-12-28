# SPDX-License-Identifier: Apache-2.0
"""L2 private diagnostic storage/byte accounting; original row and label builders stay unchanged."""

import hashlib
import os
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from curator_pretrain.core.artifacts import file_sha256
from curator_pretrain.core.contracts import ContractError, canonical_json


def row_memory(value):
    # Conservative charge for the live Python rows and their Arrow conversion.
    # It is independent of the JSON escape expansion and does not change row bytes.
    if isinstance(value, str):
        return sys.getsizeof(value) + (len(value) if value.isascii() else 4 * len(value))
    if isinstance(value, dict):
        return sys.getsizeof(value) + sum(row_memory(k) + row_memory(v) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return sys.getsizeof(value) + sum(row_memory(v) for v in value)
    return 2 * sys.getsizeof(value)


def _parallel_ordered(items, fn, workers=6):
    pending = deque()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for item in items:
            if len(pending) >= workers:
                yield pending.popleft().result()
            pending.append(pool.submit(fn, item))
        while pending:
            yield pending.popleft().result()


def inventory(snapshot, metadata, *, receipts=None, workers=6):
    import pyarrow.parquet as pq

    from curator_pretrain.infra.route_index import route_inventory

    def one(path):
        with path.open("rb") as f:
            os.fsync(f.fileno())
        rel = path.relative_to(snapshot.work).as_posix()
        st = path.stat()
        fact = (receipts or {}).get(rel)
        if fact is not None and fact["bytes"] != st.st_size:
            raise ContractError("Completed shard size changed")
        item = dict(path=rel, bytes=st.st_size, sha256=fact["sha256"] if fact is not None else file_sha256(path))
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


def publish_verified_copy(source, out, items):
    """Make the audited private L2 payload durable on its final filesystem; verify every copied file."""
    stage = out.with_name(out.name + ".partial")
    stage.mkdir(mode=0o700)

    def copy(item):
        rel = Path(item["path"])
        if rel.is_absolute() or ".." in rel.parts:
            raise ContractError("Invalid L2 inventory relative path")
        a = source / rel
        b = stage / rel
        b.parent.mkdir(parents=True, exist_ok=True)
        h = hashlib.sha256()
        size = 0
        with a.open("rb") as inp, b.open("xb") as dest:
            while buf := inp.read(8 << 20):
                h.update(buf)
                dest.write(buf)
                size += len(buf)
            dest.flush()
            os.fsync(dest.fileno())
        if size != item["bytes"] or h.hexdigest() != item["sha256"] or file_sha256(b) != item["sha256"]:
            raise ContractError("L2 final durable copy digest mismatch")

    index = source / "files.jsonl"
    inventory_file = dict(path="files.jsonl", bytes=index.stat().st_size, sha256=file_sha256(index))
    for _ in _parallel_ordered([*items, inventory_file], copy, workers=6):
        pass
    for path in sorted((p for p in stage.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True) + [
        stage
    ]:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    if out.exists():
        raise ContractError("L2 output already exists")
    stage.rename(out)
    fd = os.open(out.parent, os.O_RDONLY)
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
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="l2-copy-coordinator")
        self.waves = []
        self.copied = {}
        self.scheduled = set()
        self.wall_total = 0.0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.pool.shutdown(wait=True, cancel_futures=True)

    def copy_one(self, rel):
        rel = Path(rel)
        if rel.is_absolute() or ".." in rel.parts:
            raise ContractError("Invalid L2 inventory relative path")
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

    def start(self, paths):
        # The input is only closed data/label files. The list contains small path descriptors.
        paths = tuple(Path(p).relative_to(self.source).as_posix() for p in paths)
        if len(set(paths)) != len(paths) or self.scheduled.intersection(paths):
            raise ContractError("Duplicate copy scheduling")
        self.scheduled.update(paths)

        def wave():
            began = time.monotonic()
            results = list(_parallel_ordered(paths, self.copy_one, self.workers))
            return results, time.monotonic() - began

        self.waves.append(self.pool.submit(wave))

    def finish(self, items, build_receipt):
        for future in self.waves:
            receipts, elapsed = future.result()
            self.wall_total += elapsed
            for rel, size, sha in receipts:
                self.copied[rel] = (size, sha)
        expected = {item["path"]: (item["bytes"], item["sha256"]) for item in items}
        if self.copied != expected:
            raise ContractError("Final shared files do not match full audited inventory")
        inventory = hashlib.sha256()
        inventory_bytes = 0
        for item in items:
            line = canonical_json(item) + b"\n"
            inventory.update(line)
            inventory_bytes += len(line)
        inventory_proof = (inventory_bytes, inventory.hexdigest())
        if self.copy_one("files.jsonl")[1:] != inventory_proof:
            raise ContractError("L2 inventory copy differs from audited contents")
        expected["files.jsonl"] = inventory_proof
        files = set()
        for path in self.stage.rglob("*"):
            if path.is_symlink() or not (path.is_file() or path.is_dir()):
                raise ContractError("Invalid file in private L2 staging directory")
            if path.is_file():
                files.add(path.relative_to(self.stage).as_posix())
        if files != expected.keys():
            raise ContractError("Final shared files do not match full audited inventory")

        def verify(member):
            relative, (size, sha) = member
            path = self.stage / relative
            if path.stat().st_size != size or file_sha256(path) != sha:
                raise ContractError(f"Final shared output checksum mismatch: {relative}")

        for _ in _parallel_ordered(expected.items(), verify, self.workers):
            pass
        receipt = build_receipt(inventory_proof[1])
        with (self.stage / "rehearsal-receipt.json").open("xb") as file:
            file.write(canonical_json(receipt) + b"\n")
            file.flush()
            os.fsync(file.fileno())
        for path in sorted(
            (p for p in self.stage.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True
        ) + [self.stage]:
            fd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        if self.out.exists() or self.out.is_symlink():
            raise ContractError("L2 output already exists")
        self.stage.rename(self.out)
        fd = os.open(self.out.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return receipt
