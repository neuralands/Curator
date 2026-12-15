# SPDX-License-Identifier: Apache-2.0
"""File-referenced native dedup; disk occurrence maps never become driver lists."""

from __future__ import annotations

import json
import sqlite3
from contextlib import nullcontext
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, canonical_json, file_sha256

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from curator_pretrain.core.artifacts import ArtifactStore, Snapshot
    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.infra.runtime import NativeSession
    from curator_pretrain.stages.s02_curation.dedup import MinHashParams

EXACT_SCHEMA = pa.schema(
    [
        ("trace_record_id", pa.string()),
        ("trace_native_dedup_id", pa.int64()),
        ("exact_duplicate", pa.bool_()),
        ("exact_group", pa.string()),
        ("exact_representative_record_id", pa.string()),
        ("trace_clean_keep", pa.bool_()),
        ("trace_selection_reason", pa.string()),
    ]
)


EXACT_PROTECTION_SCHEMA = EXACT_SCHEMA.append(pa.field("trace_exact_protection_domains", pa.list_(pa.string())))


class DetectionIndex:
    """A single producer's disposable scratch index; workers consume Parquet.

    There is no shared WAL or live database on worker nodes. The stable numeric
    ID is assigned by the frozen priority ordering, not insertion/completion
    order. Text is absent from exact inputs and exact shuffle payloads.
    """

    def __init__(self, folder: Path, *, cache_kib: int, quota_bytes: int):
        folder.mkdir(parents=True, exist_ok=False)
        self.folder, self.quota_bytes = folder, quota_bytes
        self.path = folder / "occurrences.sqlite"
        self.db = sqlite3.connect(self.path)
        for statement in (
            "PRAGMA journal_mode=OFF",
            "PRAGMA synchronous=OFF",
            "PRAGMA temp_store=FILE",
            "PRAGMA mmap_size=0",
        ):
            self.db.execute(statement)
        self.db.execute(f"PRAGMA cache_size=-{int(cache_kib)}")
        self.db.execute(
            "CREATE TABLE raw (identity TEXT PRIMARY KEY, hash TEXT, source TEXT, part INTEGER, position TEXT, file INTEGER, row INTEGER, body TEXT, verify_chars INTEGER) WITHOUT ROWID"
        )
        self.db.execute("CREATE TABLE attributes (identity TEXT PRIMARY KEY, payload TEXT) WITHOUT ROWID")

    def quota(self) -> None:
        self.db.commit()
        if self.path.stat().st_size + getattr(self, "mapping_bytes", 0) > self.quota_bytes:
            msg = "Detection scratch quota exhausted; no detection result is published"
            raise ContractError(msg)

    def prepare(
        self,
        store: ArtifactStore,
        parent: ArtifactRef,
        *,
        normalized: bool,
        include_text: bool = False,
        text_cap: int | None = None,
        verification_chars: int | None = None,
        shared_md5: bool = False,
        payload_fields: tuple[str, ...] | None = None,
        source_priority: tuple[str, ...] = (),
    ) -> None:
        columns = {"trace_record_id", "trace_content_hash", "trace_source_id", "trace_source_locator"}
        if shared_md5:
            columns.update(("trace_native_exact_md5", "trace_md5_content_hash"))
        self.paths = sorted((store.root / parent.relative_path / "data").glob("*.parquet"))
        for file, path in enumerate(self.paths):
            with pq.ParquetFile(path) as parquet:
                selected = (
                    columns
                    | {
                        "trace_keep_fuzzy_duplicates",
                        "primary_domain",
                        "processing_domain",
                        "trace_processing_routes",
                        "trace_exact_protection_domains",
                    }
                    | ({"text"} if include_text else set())
                )
                selected |= {name for name in parquet.schema_arrow.names if name.startswith("trace_normalize_")}
                if payload_fields is not None:
                    missing = set(payload_fields) - set(parquet.schema_arrow.names)
                    if missing:
                        raise ContractError(f"Occurrence payload fields are missing: {sorted(missing)}")
                    selected = columns | set(payload_fields)
                    if normalized:
                        selected.update(("trace_normalize_partition", "trace_normalize_row_index"))
                    if include_text:
                        selected.add("text")
                ordinal = 0
                for batch in store.iter_batches(parquet, sorted(selected & set(parquet.schema_arrow.names))):
                    values = []
                    for row in batch.to_pylist():
                        if shared_md5:
                            key = row.get("trace_native_exact_md5")
                            if (
                                not isinstance(key, str)
                                or len(key) != 32
                                or any(c not in "0123456789abcdef" for c in key)
                                or row.get("trace_md5_content_hash") != row["trace_content_hash"]
                            ):
                                raise ContractError("Native MD5 is missing or belongs to a different body")
                        locator = json.loads(row["trace_source_locator"])
                        part = row.get("trace_normalize_partition", 0) if normalized else locator["file_order"]
                        if normalized:
                            position = (
                                f"{row['trace_normalize_row_index']:020d}"
                                if "trace_normalize_row_index" in row
                                else row["trace_content_hash"]
                            )
                        else:
                            position = f"{locator.get('row_group', 0):020d}:{locator['row_index']:020d}"
                        payload = row if payload_fields is None else {name: row[name] for name in payload_fields}
                        if include_text:
                            payload = {
                                **payload,
                                "text": row["text"] if text_cap is None else row["text"][:text_cap],
                                "original_text_chars": len(row["text"]),
                            }
                        values.append(
                            (
                                row["trace_record_id"],
                                row["trace_content_hash"],
                                row["trace_source_id"],
                                part,
                                position,
                                file,
                                ordinal,
                                canonical_json(payload).decode(),
                                min(len(row["text"]), verification_chars)
                                if include_text and verification_chars is not None
                                else len(row["text"])
                                if include_text
                                else 0,
                            )
                        )
                        ordinal += 1
                    try:
                        self.db.executemany("INSERT INTO raw VALUES (?,?,?,?,?,?,?,?,?)", values)
                    except sqlite3.IntegrityError as exc:
                        msg = "Duplicate occurrence identity in frozen dedup input"
                        raise ContractError(msg) from exc
                    # File size checks still run on every bounded frame. Avoid
                    # transaction boundaries for every tiny Parquet tail.
                    if self.path.stat().st_size > self.quota_bytes:
                        self.quota()
                self.quota()
        self._rank_occurrences(source_priority)

    def _rank_occurrences(self, source_priority: tuple[str, ...]) -> None:
        cases = " ".join("WHEN ? THEN ?" for _ in source_priority)
        order = f"CASE source {cases} ELSE {len(source_priority)} END," if cases else ""
        # Rank the narrow key view only. Retain the original identity PK rather
        # than copying all JSON payloads through a second sorted table.
        self.db.execute("ALTER TABLE raw RENAME TO documents")
        self.db.execute("ALTER TABLE documents ADD COLUMN numeric_id INTEGER")
        self.db.execute(
            f"CREATE TABLE ranks AS SELECT identity,row_number() OVER (ORDER BY {order}source,part,position,identity)-1 AS numeric_id FROM documents",
            tuple(value for rank, source in enumerate(source_priority) for value in (source, rank)),
        )
        self.quota()
        self.db.execute(
            "UPDATE documents AS d SET numeric_id=r.numeric_id FROM ranks AS r WHERE d.identity=r.identity"
        )
        self.db.execute("DROP TABLE ranks")
        if self.db.execute("SELECT 1 FROM documents WHERE numeric_id IS NULL LIMIT 1").fetchone():
            message = "Incomplete numeric identity mapping"
            raise ContractError(message)
        self.db.execute("CREATE UNIQUE INDEX document_numeric_id ON documents(numeric_id)")
        self.db.execute("CREATE INDEX document_hash ON documents(hash,numeric_id)")
        self.db.execute("CREATE UNIQUE INDEX document_file_row ON documents(file,row)")
        self.count = self.db.execute("SELECT COUNT(*) FROM documents").fetchone()[0]
        self.quota()

    def native_input_tasks(self, *, target_bytes: int, shard_rows: int) -> list:
        """Persist small ID maps; text stays in the original frozen Parquet files."""
        from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR
        from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
        from nemo_curator.tasks import DocumentBatch, FileGroupTask

        if hasattr(self, "_native_tasks"):
            return self._native_tasks
        folder = self.folder / "native-id-maps"
        writer = ParquetWriter(path=str(folder), write_kwargs={"compression": "zstd"})
        tasks = []
        for file, path in enumerate(self.paths):
            with pq.ParquetFile(path) as parquet:
                metadata = parquet.metadata
                projected = sum(
                    metadata.row_group(g).column(c).total_uncompressed_size
                    for g in range(metadata.num_row_groups)
                    for c in range(metadata.num_columns)
                    if metadata.schema.column(c).path in {"text", "trace_record_id"}
                )
                rows_per_task = min(
                    shard_rows, max(1, target_bytes // max(1, 4 * projected // max(1, metadata.num_rows)))
                )
            cursor = self.db.execute(
                "SELECT numeric_id,identity,row FROM documents WHERE file=? ORDER BY row", (file,)
            )
            while values := cursor.fetchmany(rows_per_task):
                start = values[0][2]
                if [value[2] for value in values] != list(range(start, start + len(values))):
                    msg = "Native ID map is not a complete contiguous source range"
                    raise ContractError(msg)
                destination = folder / f"file-{file:09d}-row-{start:015d}.parquet"
                table = pa.table(
                    {
                        "trace_record_id": [v[1] for v in values],
                        CURATOR_DEDUP_ID_STR: pa.array([v[0] for v in values], type=pa.int64()),
                    }
                )
                writer.write_data(DocumentBatch(dataset_name="native_occurrence_ids", data=table), str(destination))
                self.mapping_bytes = getattr(self, "mapping_bytes", 0) + destination.stat().st_size
                self.quota()
                tasks.append(
                    FileGroupTask(
                        dataset_name="native_original_parquet",
                        data=[str(path)],
                        _metadata={
                            "native_occurrence_mapping": {
                                "path": str(destination),
                                "sha256": file_sha256(destination),
                                "start": start,
                                "rows": len(values),
                                "budget_bytes": target_bytes,
                            },
                        },
                    )
                )
        self._native_tasks = tasks
        return tasks

    def input_tasks(
        self,
        *,
        text_chars: int | None,
        target_bytes: int,
        shard_rows: int,
        include_text: bool = False,
        hash_field: str = "trace_content_hash",
    ) -> list:
        from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR
        from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
        from nemo_curator.tasks import DocumentBatch, FileGroupTask

        destination = self.folder / ("text-input" if include_text else "id-input")
        writer = ParquetWriter(path=str(destination), write_kwargs={"compression": "zstd"})
        tasks, rows, size = [], [], 0

        def flush() -> None:
            nonlocal rows, size
            if not rows:
                return
            path = destination / f"part-{len(tasks):09d}.parquet"
            writer.write_data(
                DocumentBatch(dataset_name="ranked_occurrences", data=pa.Table.from_pylist(rows)), str(path)
            )
            tasks.append(FileGroupTask(dataset_name="ranked_occurrences", data=[str(path)]))
            rows, size = [], 0

        for number, content, body in self.db.execute("SELECT numeric_id,hash,body FROM documents ORDER BY numeric_id"):
            row = {
                CURATOR_DEDUP_ID_STR: number,
                hash_field: (content if hash_field == "trace_content_hash" else json.loads(body)[hash_field]),
            }
            if include_text:
                if body is None:
                    msg = "MinHash input requires text retained in the occurrence map"
                    raise ContractError(msg)
                text = json.loads(body)["text"]
                row["text"] = text if text_chars is None else text[:text_chars]
            measured = len(canonical_json(row))
            if measured > target_bytes:
                msg = "One signature input exceeds its task byte budget; increase resources explicitly, never truncate"
                raise ContractError(msg)
            if rows and (size + measured > target_bytes or len(rows) >= shard_rows):
                flush()
            rows.append(row)
            size += measured
        flush()
        return tasks

    def add_attributes(self, rows: Iterable[dict]) -> None:
        self.db.executemany(
            "INSERT INTO attributes VALUES (?,?)",
            ((row["trace_record_id"], canonical_json(row).decode()) for row in rows),
        )

    def export(self, snapshot: Snapshot, schema: pa.Schema) -> Path:
        from nemo_curator.stages.text.io.writer.parquet import ParquetWriter

        if self.db.execute("SELECT COUNT(*) FROM attributes").fetchone()[0] != self.count:
            msg = "Detection attributes must cover precisely the complete occurrence map"
            raise ContractError(msg)
        destination = self.folder / "copartitioned"
        writer = ParquetWriter(path=str(destination), write_kwargs={"compression": "zstd"})
        manifest = {}
        for file, body in enumerate(self.paths):
            path = destination / f"part-{file:09d}.parquet"

            def batches(file: int = file) -> Iterator[pa.Table]:
                cursor = self.db.execute(
                    "SELECT a.payload FROM documents d JOIN attributes a ON a.identity=d.identity WHERE d.file=? ORDER BY d.row",
                    (file,),
                )
                while rows := cursor.fetchmany(snapshot.store.read_batch_rows):
                    yield pa.Table.from_pylist([json.loads(row[0]) for row in rows], schema=schema)

            count = writer.write_batches(batches(), str(path), schema=schema)
            if count != pq.ParquetFile(body).metadata.num_rows:
                msg = "Copartitioned detection attributes omitted an occurrence"
                raise ContractError(msg)
            sha = file_sha256(path)
            snapshot.import_parquet("attributes", path, sha)
            manifest[str(body.resolve())] = {"path": str(path), "sha256": sha, "rows": count}
        path = self.folder / "attribute-manifest.json"
        path.write_bytes(canonical_json(manifest) + b"\n")
        return path

    def close(self) -> None:
        self.db.close()


def task_rows(tasks: list) -> Iterator[dict]:
    for task in tasks:
        for path in task.data:
            with pq.ParquetFile(path) as parquet:
                for batch in parquet.iter_batches(batch_size=1024, use_threads=False):
                    yield from batch.to_pylist()


def selected_exact(index: DetectionIndex) -> None:
    """Fuzzy consumes a checked Global Exact selection. Duplicates here are an error."""
    index.db.execute("CREATE TABLE excluded (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    index.db.execute("CREATE TABLE winners AS SELECT hash, numeric_id AS representative FROM documents")
    try:
        index.db.execute("CREATE UNIQUE INDEX winners_hash ON winners(hash)")
    except sqlite3.IntegrityError as exc:
        msg = "Global Exact selection still contains duplicate content IDs"
        raise ContractError(msg) from exc
    index.quota()


def native_exact(
    index: DetectionIndex,
    *,
    target_bytes: int,
    shard_rows: int,
    shared_md5: bool = False,
    precomputed: bool = False,
    compact_work_bytes: int = 0,
    shuffle_pool_bytes: int = 0,
    session: NativeSession | None = None,
) -> None:
    from nemo_curator.stages.deduplication.exact.workflow import ExactDeduplicationWorkflow
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    key_field = "trace_native_exact_md5" if shared_md5 else "trace_content_hash" if precomputed else None
    if key_field:
        tasks = index.input_tasks(
            text_chars=None, target_bytes=target_bytes, shard_rows=shard_rows, hash_field=key_field
        )
        factory = ExactDeduplicationWorkflow
    else:
        from curator_pretrain.stages.s02_curation.native_inputs import exact_workflow

        tasks = index.native_input_tasks(target_bytes=target_bytes, shard_rows=shard_rows)
        factory = exact_workflow
    index.db.execute("CREATE TABLE excluded (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    if tasks and session and index.count * 128 + sum(p.stat().st_size for p in index.paths) <= compact_work_bytes:
        removed = session.exact(tasks, str(index.folder / "native-exact"), key_field)
        index.db.executemany("INSERT INTO excluded VALUES (?)", ((i,) for i in removed))
    elif tasks:
        with session.distributed() if session else nullcontext():
            result = factory(
                output_path=str(index.folder / "native-exact"),
                assign_id=False,
                id_field=CURATOR_DEDUP_ID_STR,
                precomputed_hash_field=key_field,
                rmm_pool_size=shuffle_pool_bytes or "auto",
                order_fields=[CURATOR_DEDUP_ID_STR],
            ).run(initial_tasks=tasks)
        try:
            index.db.executemany(
                "INSERT INTO excluded VALUES (?)",
                ((row[CURATOR_DEDUP_ID_STR],) for row in task_rows(result.pipeline_tasks["identification"])),
            )
        except sqlite3.IntegrityError as exc:
            msg = "NeMo exact emitted duplicate removal IDs"
            raise ContractError(msg) from exc
    if index.db.execute(
        "SELECT 1 FROM excluded e LEFT JOIN documents d USING(numeric_id) WHERE d.numeric_id IS NULL LIMIT 1"
    ).fetchone():
        msg = "NeMo exact emitted an ID outside its frozen occurrence map"
        raise ContractError(msg)
    index.db.execute(
        "CREATE TABLE winners AS SELECT hash,min(numeric_id) AS representative FROM documents LEFT JOIN excluded USING(numeric_id) WHERE excluded.numeric_id IS NULL GROUP BY hash"
    )
    index.db.execute("CREATE UNIQUE INDEX winners_hash ON winners(hash)")
    if index.db.execute(
        "SELECT hash FROM documents d LEFT JOIN excluded e USING(numeric_id) GROUP BY hash HAVING SUM(e.numeric_id IS NULL) != 1 LIMIT 1"
    ).fetchone():
        msg = "Native exact must retain exactly one representative for every content ID"
        raise ContractError(msg)
    if index.db.execute(
        "SELECT 1 FROM (SELECT hash,min(numeric_id) AS expected FROM documents GROUP BY hash) e JOIN winners w USING(hash) WHERE e.expected!=w.representative LIMIT 1"
    ).fetchone():
        msg = "Native exact representative differs from the frozen first-occurrence priority"
        raise ContractError(msg)
    index.quota()


def exact_attributes(index: DetectionIndex) -> Iterator[dict]:
    # Group only domain keys and hashes. The native winner and ordered occurrences are unchanged.
    index.db.execute("""CREATE TEMP TABLE IF NOT EXISTS protection AS
        SELECT hash,group_concat(DISTINCT tag.value) AS domains FROM documents AS d,
        json_each(COALESCE(NULLIF(json_extract(d.body,'$.trace_exact_protection_domains'),'[]'),
          json_extract(d.body,'$.primary_domain'),json_extract(d.body,'$.trace_processing_routes'),json_array(json_extract(d.body,'$.processing_domain')))) AS tag
        GROUP BY hash""")
    index.db.execute("CREATE INDEX IF NOT EXISTS protection_by_hash ON protection(hash)")
    for numeric, identity, content, excluded, representative, domains in index.db.execute(
        "SELECT d.numeric_id,d.identity,d.hash,e.numeric_id,r.identity,p.domains FROM documents d LEFT JOIN protection p ON p.hash=d.hash JOIN winners w ON d.hash=w.hash JOIN documents r ON w.representative=r.numeric_id LEFT JOIN excluded e ON d.numeric_id=e.numeric_id ORDER BY d.numeric_id"
    ):
        yield {
            "trace_record_id": identity,
            "trace_native_dedup_id": numeric,
            "exact_group": content,
            "trace_exact_protection_domains": sorted(domains.split(",")) if domains else [],
            "exact_duplicate": excluded is not None,
            "exact_representative_record_id": representative,
            "trace_clean_keep": excluded is None,
            "trace_selection_reason": "exact_duplicate" if excluded is not None else "exact_representative",
        }


FUZZY_SCHEMA = pa.schema(
    [
        *EXACT_SCHEMA,
        ("dup_cluster_id", pa.string()),
        ("candidate_cluster_size", pa.int64()),
        ("text_truncated", pa.bool_()),
        ("compared_prefix_chars", pa.int64()),
        ("cc_converged", pa.bool_()),
        ("cc_backend", pa.string()),
        ("fuzzy_duplicate", pa.bool_()),
        ("dup_representative_record_id", pa.string()),
        ("dup_representative_source", pa.string()),
        ("dup_containment", pa.float64()),
        ("dup_jaccard", pa.float64()),
        ("dup_novel_words", pa.int64()),
        ("dup_comparisons_until_removal", pa.int64()),
        ("verification_prefix_chars", pa.int64()),
        ("coverage_limited", pa.bool_()),
        ("reference_commit", pa.string()),
        ("fuzzy_retained_by_profile", pa.bool_()),
    ]
)


def legacy_fuzzy(index: DetectionIndex, policy: dict, *, target_bytes: int, shard_rows: int) -> None:
    """Native signatures/LSH/CC, disk completeness checks, then whole-cluster verification."""
    from nemo_curator.backends.ray_actor_pool import RayActorPoolExecutor
    from nemo_curator.pipeline import Pipeline
    from nemo_curator.stages.deduplication.fuzzy.buckets_to_edges import BucketsToEdgesStage
    from nemo_curator.stages.deduplication.fuzzy.connected_components import ConnectedComponentsStage
    from nemo_curator.stages.text.io.reader.parquet import ParquetReaderStage

    from curator_pretrain.stages.s02_curation.dedup import MinHashParams
    from curator_pretrain.stages.s02_curation.marin_nemo import MarinLSHStage, MarinMinHashStage

    params = MinHashParams(**policy["minhash"])
    tasks = index.input_tasks(
        text_chars=params.text_cap_chars, target_bytes=target_bytes, shard_rows=shard_rows, include_text=True
    )
    index.db.execute("CREATE TABLE signatures (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    index.db.execute("CREATE TABLE vertices (numeric_id INTEGER PRIMARY KEY) WITHOUT ROWID")
    index.db.execute("CREATE TABLE components (numeric_id INTEGER PRIMARY KEY, label TEXT NOT NULL) WITHOUT ROWID")
    folder = index.folder / "native-fuzzy"
    executor = RayActorPoolExecutor()
    signatures = (
        Pipeline(
            name="marin_minhash_files",
            stages=[ParquetReaderStage(allow_empty=True), MarinMinHashStage(str(folder), params)],
        ).run(executor=executor, initial_tasks=tasks)
        if tasks
        else []
    )
    _signature_proof(index, signatures or [], params)
    lsh = MarinLSHStage(
        num_bands=params.num_bands,
        minhashes_per_band=params.num_perms // params.num_bands,
        output_path=str(folder),
        bands_per_iteration=min(5, params.num_bands),
    )
    buckets = (
        Pipeline(name="marin_lsh_files", stages=[lsh]).run(executor=executor, initial_tasks=signatures)
        if tasks
        else []
    )
    if tasks and {Path(path).parent.resolve() for task in buckets or [] for path in task.data} != {
        Path(path).resolve() for path in lsh.output_paths
    }:
        msg = "Native LSH omitted a planned band partition"
        raise ContractError(msg)
    edges = (
        Pipeline(name="marin_edges_files", stages=[BucketsToEdgesStage(output_path=str(folder))]).run(
            executor=executor, initial_tasks=buckets
        )
        if buckets
        else []
    )
    if len(edges or []) != len(buckets or []):
        msg = "Every LSH partition requires a completed edge output"
        raise ContractError(msg)
    nonempty = [task for task in edges or [] if any(pq.ParquetFile(path).metadata.num_rows for path in task.data)]
    _vertex_proof(index, nonempty)
    components = (
        Pipeline(name="marin_cc_files", stages=[ConnectedComponentsStage(output_path=str(folder))]).run(
            executor=executor, initial_tasks=nonempty
        )
        if nonempty
        else []
    )
    _component_proof(index, components or [])
    index.db.execute(
        "CREATE TABLE grouped AS SELECT d.numeric_id,coalesce('cc:'||c.label,'single:'||d.numeric_id) AS cluster_key FROM documents d LEFT JOIN components c USING(numeric_id)"
    )
    index.db.execute("CREATE INDEX grouped_key ON grouped(cluster_key,numeric_id)")
    index.quota()


def verify_file_clusters(index: DetectionIndex, policy: dict, keep_fuzzy: Callable[[dict], bool]) -> None:
    from curator_pretrain._vendor.marin_cluster import ClusterDedupParams
    from curator_pretrain.stages.s02_curation.dedup import MinHashParams, verify_candidates

    params, limits = ClusterDedupParams(**policy["verification"]), policy["limits"]
    minhash = MinHashParams(**policy["minhash"])
    groups = index.db.execute(
        "SELECT g.cluster_key,min(d.identity),count(*),sum(d.verify_chars) FROM grouped g JOIN documents d USING(numeric_id) GROUP BY g.cluster_key ORDER BY min(d.identity)"
    )
    for key, cluster_id, count, chars in groups:
        if count >= limits["max_cluster_size"] or chars > limits["maximum_cluster_chars"]:
            msg = "Cluster exceeds the unchanged Marin verification budget; no silent singleton or local splitting"
            raise ContractError(msg)
        rows = [
            json.loads(row[0])
            for row in index.db.execute(
                "SELECT d.body FROM grouped g JOIN documents d USING(numeric_id) WHERE g.cluster_key=? ORDER BY d.numeric_id",
                (key,),
            )
        ]
        candidates = [
            {
                "trace_record_id": row["trace_record_id"],
                "dup_cluster_id": cluster_id,
                "candidate_cluster_size": count,
                "text_truncated": minhash.text_cap_chars is not None
                and row["original_text_chars"] > minhash.text_cap_chars,
                "compared_prefix_chars": row["original_text_chars"]
                if minhash.text_cap_chars is None
                else min(row["original_text_chars"], minhash.text_cap_chars),
                "cc_converged": True,
                "cc_backend": "nemo_cugraph",
            }
            for row in rows
        ]
        exact = {
            identity: (content, removed is not None, representative)
            for identity, content, removed, representative in index.db.execute(
                "SELECT d.identity,d.hash,e.numeric_id,r.identity FROM grouped g JOIN documents d USING(numeric_id) JOIN winners w ON d.hash=w.hash JOIN documents r ON w.representative=r.numeric_id LEFT JOIN excluded e ON d.numeric_id=e.numeric_id WHERE g.cluster_key=?",
                (key,),
            )
        }
        by_id = {row["trace_record_id"]: row for row in rows}
        attributes = verify_candidates(rows, candidates, params, **limits)
        for value in attributes:
            identity = value["trace_record_id"]
            content, removed, representative = exact[identity]
            exempt = keep_fuzzy(by_id[identity])
            reason = (
                "exact_duplicate"
                if removed
                else "fuzzy_duplicate"
                if value["fuzzy_duplicate"] and not exempt
                else "fuzzy_retained_by_profile"
                if value["fuzzy_duplicate"]
                else "not_marked_duplicate"
            )
            value.update(
                {
                    "exact_group": content,
                    "exact_duplicate": removed,
                    "exact_representative_record_id": representative,
                    "trace_clean_keep": reason not in {"exact_duplicate", "fuzzy_duplicate"},
                    "trace_selection_reason": reason,
                    "fuzzy_retained_by_profile": exempt,
                    "coverage_limited": value["coverage_limited"]
                    or by_id[identity]["original_text_chars"] > limits["maximum_document_chars"],
                }
            )
        index.add_attributes(attributes)
        index.quota()


def _signature_proof(index: DetectionIndex, signatures: list, params: MinHashParams) -> None:
    import pyarrow.compute as pc
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_DEFAULT_MINHASH_FIELD
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    for task in signatures or []:
        for path in task.data:
            for batch in pq.ParquetFile(path).iter_batches(
                batch_size=1024, columns=[CURATOR_DEDUP_ID_STR, CURATOR_DEFAULT_MINHASH_FIELD]
            ):
                signature = batch[CURATOR_DEFAULT_MINHASH_FIELD]
                if (
                    not pa.types.is_list(signature.type)
                    or signature.type.value_type
                    != (pa.uint64() if getattr(params, "use_64_bit_hash", True) else pa.uint32())
                    or signature.null_count
                    or signature.flatten().null_count
                    or pc.any(pc.not_equal(pc.list_value_length(signature), params.num_perms)).as_py()
                ):
                    msg = "Native signatures must be complete uint64 vectors"
                    raise ContractError(msg)
                try:
                    index.db.executemany(
                        "INSERT INTO signatures VALUES (?)",
                        ((value,) for value in batch[CURATOR_DEDUP_ID_STR].to_pylist()),
                    )
                except sqlite3.IntegrityError as exc:
                    msg = "Native signatures contain duplicate document IDs"
                    raise ContractError(msg) from exc
    if (
        index.db.execute("SELECT COUNT(*) FROM signatures").fetchone()[0] != index.count
        or index.db.execute(
            "SELECT 1 FROM signatures LEFT JOIN documents USING(numeric_id) WHERE documents.numeric_id IS NULL LIMIT 1"
        ).fetchone()
    ):
        msg = "Native MinHash omitted or invented occurrences"
        raise ContractError(msg)


def _vertex_proof(index: DetectionIndex, nonempty: list) -> None:
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    for task in nonempty:
        for path in task.data:
            for batch in pq.ParquetFile(path).iter_batches(
                columns=[CURATOR_DEDUP_ID_STR + "_x", CURATOR_DEDUP_ID_STR + "_y"], batch_size=1024
            ):
                for column in batch.columns:
                    if column.null_count:
                        msg = "Native edges cannot contain null occurrence IDs"
                        raise ContractError(msg)
                    index.db.executemany(
                        "INSERT OR IGNORE INTO vertices VALUES (?)", ((value,) for value in column.to_pylist())
                    )
    if index.db.execute(
        "SELECT 1 FROM vertices LEFT JOIN documents USING(numeric_id) WHERE documents.numeric_id IS NULL LIMIT 1"
    ).fetchone():
        msg = "Native edges refer to an unknown occurrence"
        raise ContractError(msg)


def _component_proof(index: DetectionIndex, components: list) -> None:
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_FUZZY_DUPLICATE_GROUP_FIELD
    from nemo_curator.stages.deduplication.id_generator import CURATOR_DEDUP_ID_STR

    def labels() -> Iterator[tuple[int, str]]:
        for row in task_rows(components or []):
            identity, label = row[CURATOR_DEDUP_ID_STR], row[CURATOR_FUZZY_DUPLICATE_GROUP_FIELD]
            if type(identity) is not int or type(label) is not int:
                msg = "Native CC requires definite integer occurrence IDs and component labels"
                raise ContractError(msg)
            yield identity, str(label)

    try:
        index.db.executemany(
            "INSERT INTO components VALUES (?,?)",
            labels(),
        )
    except sqlite3.IntegrityError as exc:
        msg = "Native CC repeated an occurrence label"
        raise ContractError(msg) from exc
    if (
        index.db.execute("SELECT COUNT(*) FROM components").fetchone()[0]
        != index.db.execute("SELECT COUNT(*) FROM vertices").fetchone()[0]
        or index.db.execute(
            "SELECT 1 FROM components LEFT JOIN vertices USING(numeric_id) WHERE vertices.numeric_id IS NULL LIMIT 1"
        ).fetchone()
    ):
        msg = "Native CC omitted edge vertices; failed work cannot be treated as singleton"
        raise ContractError(msg)
