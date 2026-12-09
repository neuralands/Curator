# SPDX-License-Identifier: Apache-2.0
"""Publish native CPU results through the existing project transactions and gates."""

from __future__ import annotations

import json
import shutil
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.artifacts import table_from_rows
from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest, file_sha256
from curator_pretrain.core.labels import decision_record, write_lineage
from curator_pretrain.core.normalization import native_normalization_layout
from curator_pretrain.infra.arrow_spool import align_table
from curator_pretrain.marin_baseline.record_index import NativeRecordIndex, native_row_key, parquet_rows
from curator_pretrain.orchestration.tracked_run import TrackedRun
from curator_pretrain.registry.eval_catalog import check_eval_manifest
from curator_pretrain.registry.profiles import source_profile
from curator_pretrain.stages.s02_curation.decontamination import _freeze_coverage_reports, normalized_df_inputs

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from curator_pretrain.core.artifacts import Snapshot


def batches(rows: Iterable[dict], size: int) -> Iterator[list[dict]]:
    iterator = iter(rows)
    while piece := list(islice(iterator, size)):
        yield piece


def project_decontamination_result(flags: dict) -> dict:
    """Use the main pipeline's lossless uint64 serialization for project tables."""
    return {
        "contaminated": flags["contaminated"],
        "matched_hashes_uint64": [str(value) for value in flags["matched_hashes"]],
    }


class ProjectPublication(TrackedRun):
    """The native pipeline computes; shared ArtifactStore decides publication."""

    def __init__(self, pipeline):  # noqa: ANN001
        self.pipeline = pipeline
        config = {
            **pipeline.config,
            "automation": {**pipeline.config["automation"], "cache_mode": "off"},
        }
        super().__init__(
            config,
            execution_mode="marin_cpu",
            execution_context={
                "runtime": pipeline.journal.report["identity"]["runtime"],
                "native_settings": pipeline.settings,
                "initial_pool": pipeline.initial_pool,
            },
        )
        self.raw, self.normalized, self.indexes = {}, {}, {}
        self.reference = None
        self.references = {}
        self.results = {}
        self.batch_rows = pipeline.settings["batch_rows"]

    def _run(self, until: str) -> dict:
        try:
            return self.pipeline._run_native(until)
        finally:
            for index in self.indexes.values():
                index.close()

    def ingest(self, source: dict, inventory: list[dict]) -> Path:
        ref = self._ingest(source, inventory)
        self.raw[source["source_id"]] = ref
        self.results.setdefault("L0", {})[source["source_id"]] = ref.to_dict()
        return self.store.root / ref.relative_path

    def provenance(self, source: dict) -> dict:
        return self.store.verify(self.raw[source["source_id"]])["metadata"]

    def _receipt(self, path: Path) -> dict:
        native = path / ".artifact.json"
        if not native.is_file():
            msg = "Native publication requires its actual completed operator receipt"
            raise ContractError(msg)
        return {
            "native_record_sha256": file_sha256(native),
            "files": [
                {
                    "path": file.relative_to(path).as_posix(),
                    "sha256": file_sha256(file),
                    "bytes": file.stat().st_size,
                    "rows": pq.read_metadata(file).num_rows,
                }
                for file in sorted(path.rglob("*.parquet"))
                if "labels" not in file.relative_to(path).parts and file.name != "file_label_index.parquet"
            ],
        }

    def normalize(self, source: dict, prepared: Path, native: Path, input_path: Path) -> ArtifactRef:  # noqa: C901
        name = source["source_id"]
        profile, raw = source_profile(self.config, name), self.raw[name]
        provenance = self.provenance(source)
        index = NativeRecordIndex(self.pipeline.root / "scratch" / "project-index" / digest(name)[:16], self.config)
        self.indexes[name] = index
        for file in sorted((prepared / "project-records").glob("*.parquet")):
            with pq.ParquetFile(file) as parquet:
                for batch in parquet.iter_batches(batch_size=self.batch_rows, use_threads=False):
                    index.add(pa.Table.from_batches([batch]))
        index.finish()
        main_files = sorted((native / "outputs" / "main").glob("*.parquet"))
        for retained, folder in ((True, native / "outputs" / "main"), (False, native / "outputs" / "dups")):
            for file in sorted(folder.glob("*.parquet")):
                for offset, row in enumerate(parquet_rows(file, self.batch_rows)):
                    index.take(row, file.name if retained else "dups/" + file.name, offset, retained=retained)
        index.verify_normalize()
        inputs = [
            {"name": file.name, "bytes": file.stat().st_size, "sha256": file_sha256(file)}
            for file in sorted(input_path.iterdir())
            if file.is_file()
        ]
        layout = native_normalization_layout(provenance, profile, inputs)
        if len(main_files) != layout["partitions"]:
            msg = "Native Normalize did not complete every declared logical partition"
            raise ContractError(msg)
        receipt = self._receipt(native)

        def apply(snapshot: Snapshot) -> dict:
            for partition, file in enumerate(main_files):
                schema = (
                    index.schema.append(pa.field("trace_normalize_partition", pa.int64()))
                    .append(pa.field("trace_normalize_row_index", pa.int64()))
                    .append(pa.field("trace_normalize_layout_sha256", pa.string()))
                )

                def tables(file=file, partition=partition, schema=schema):  # noqa: ANN001,ANN202
                    row_index = 0
                    for rows in batches(index.rows("partition", file.name), self.batch_rows):
                        output = []
                        for row in rows:
                            output.append(
                                {
                                    **row,
                                    "trace_normalize_partition": partition,
                                    "trace_normalize_row_index": row_index,
                                    "trace_normalize_layout_sha256": layout["layout_sha256"],
                                }
                            )
                            row_index += 1
                        write_lineage(snapshot, raw, output)
                        yield align_table(table_from_rows(output), schema)

                snapshot.write_tables("data", tables(), schema)
            for rows in batches(index.rows("excluded"), self.batch_rows):
                excluded = [
                    {**row, "level": "L0", "reason_code": row.get("reason_code", "normalize_exact_duplicate")}
                    for row in rows
                ]
                snapshot.write_rows("rejected", excluded)
                write_lineage(snapshot, raw, excluded, "rejected")
            for rows in batches(index.rows(), self.batch_rows):
                decisions = []
                for row in rows:
                    kept = index.db.execute(
                        "SELECT local_keep FROM records WHERE trace=?", (row["trace_record_id"],)
                    ).fetchone()[0]
                    decision = decision_record(
                        row,
                        raw,
                        "keep" if kept else "reject",
                        "source_record_accepted" if kept else row.get("reason_code", "normalize_exact_duplicate"),
                    )
                    decisions.append({**decision, "level": "L0", "id": None, "trace_content_hash": None})
                snapshot.write_rows("decisions", decisions)
                write_lineage(snapshot, raw, decisions, "decisions")
            snapshot.write_rows("reports", [{"payload_json": json.dumps(receipt, sort_keys=True)}])
            return {
                "level": "L1",
                "normalization_status": "completed",
                "source_id": name,
                "raw_parent_artifact_id": raw.artifact_id,
                "processing_profile": profile,
                "normalization_order_status": "completed",
                "selection_status": "completed",
                "source_local_exact_status": "completed"
                if profile["policy"]["normalize"]["dedup_mode"] == "exact"
                else "disabled_by_profile",
                "normalization_layout": layout,
                "native_normalization_inputs": inputs,
                "native_receipt_sha256": digest(receipt),
            }

        ref = self._execute(
            "normalize:marin_cpu:" + name,
            {
                "processing_profile": profile,
                "reader": source["reader"],
                "source_recipe": source["resolved_source_recipe"],
                "sublabel_policy": source["resolved_sublabel_profile"],
                "native_normalization_inputs": inputs,
                "native_receipt": receipt,
            },
            (raw,),
            apply,
        )
        self.normalized[name] = ref
        self.results.setdefault("L1", {})[name] = ref.to_dict()
        return ref

    def reference_rows(self, reference: ArtifactRef, sources: list[dict]) -> None:
        self.reference = reference
        for source in sources:
            name = source["source_id"]
            index = NativeRecordIndex(
                self.pipeline.root / "scratch" / "project-index" / digest(name)[:16], self.config
            )
            self.indexes[name] = index
            for rows in batches(
                (row for row in self.store.iter_rows(reference) if row["trace_source_id"] == name), self.batch_rows
            ):
                index.add(
                    table_from_rows(
                        [{**row, "_marin_channel": "data", "_marin_row_key": native_row_key(row)} for row in rows]
                    )
                )
            index.finish()
            folder = Path(self.pipeline.normalized[name].main_output_dir)
            for file in sorted(folder.glob("*.parquet")):
                for offset, row in enumerate(parquet_rows(file, self.batch_rows)):
                    index.take(row, file.name, offset, retained=True)
            index.verify_normalize()
        for ref in normalized_df_inputs(self.store, reference):
            name = self.store.verify(ref)["metadata"]["source_id"]
            self.references[name] = ref

    def _merge(self) -> ArtifactRef:
        parents = (*self.normalized.values(), *((self.reference,) if self.reference else ()))

        def apply(snapshot: Snapshot) -> dict:
            for parent in parents:
                for rows in batches(self.store.iter_rows(parent), self.batch_rows):
                    output = [{**row, "level": "L1"} for row in rows]
                    snapshot.write_rows("data", output)
                    write_lineage(snapshot, parent, output)
            if not snapshot.counts.get("data"):
                snapshot.write_rows("data", [])
            return {"level": "L1", "normalization_status": "completed", "selection_status": "completed"}

        return self._execute("marin_cpu_merge_sources", {"initial_pool": self.pipeline.initial_pool}, parents, apply)

    def _select(self, marked: ArtifactRef, metadata: dict, *, level: str = "L1") -> ArtifactRef:
        def apply(snapshot: Snapshot) -> dict:
            for rows in batches(self.store.iter_rows(marked), self.batch_rows):
                kept, rejected, decisions = [], [], []
                for row in rows:
                    keep = row["trace_clean_keep"]
                    (kept if keep else rejected).append({**row, "level": level if keep else "L1"})
                    decisions.append(
                        decision_record(row, marked, "keep" if keep else "reject", row["trace_selection_reason"])
                    )
                for channel, records in (("data", kept), ("rejected", rejected), ("decisions", decisions)):
                    snapshot.write_rows(channel, records)
                    write_lineage(snapshot, marked, records, channel)
            if "data" not in snapshot.counts:
                snapshot.write_rows("data", [])
            return {
                "level": level,
                "normalization_status": "completed",
                "selection_status": "completed",
                "selection_parent_artifact_id": marked.artifact_id,
                **metadata,
            }

        return self._execute("marin_cpu_select:" + level, metadata, (marked,), apply)

    def publish(self, *, decontam: bool) -> ArtifactRef:  # noqa: C901
        if self.reference is None and not self.pipeline.initial_pool:
            msg = "A formal CPU Pool requires its fixed reference, or explicit --initial-pool for the first full source set"
            raise ContractError(msg)
        self._exact_survivors()
        union = self._merge()
        reference = self.reference or union

        def detect(snapshot: Snapshot) -> dict:
            snapshot.write_rows(
                "reports", [{"payload_json": json.dumps({"native_receipts": receipts}, sort_keys=True)}]
            )
            for rows in batches(self.store.iter_rows(union), self.batch_rows):
                output, attributes = [], []
                for row in rows:
                    flags = self.indexes[row["trace_source_id"]].marks(row["trace_record_id"])
                    flags = {
                        key: value for key, value in flags.items() if key not in {"contaminated", "matched_hashes"}
                    }
                    flags = self._fuzzy_attributes(flags)
                    fuzzy = flags["fuzzy_duplicate"] and not row["trace_keep_fuzzy_duplicates"]
                    keep = not (flags["exact_duplicate"] or fuzzy)
                    attrs = {
                        "trace_record_id": row["trace_record_id"],
                        **flags,
                        "trace_clean_keep": keep,
                        "trace_selection_reason": "exact_duplicate"
                        if flags["exact_duplicate"]
                        else "fuzzy_duplicate"
                        if fuzzy
                        else "fuzzy_retained_by_profile"
                        if flags["fuzzy_duplicate"]
                        else "not_marked_duplicate",
                    }
                    attributes.append(attrs)
                    output.append({**row, **attrs})
                snapshot.write_rows("data", output)
                snapshot.write_rows("attributes", attributes)
                write_lineage(snapshot, union, output)
            if "data" not in snapshot.counts:
                snapshot.write_rows("data", [])
            return {
                "level": "L1",
                "normalization_status": "completed",
                "processing_role": "dedup_detection",
                "selection_status": "pending",
                "dedup_reference_pool_artifact_id": reference.artifact_id,
            }

        receipts = {
            name: self._receipt(path)
            for name in ("global-exact", "fuzzy-verified")
            for path in (self.pipeline.root / "native" / name,)
        }
        marked = self._execute(
            "marin_cpu_dedup_detection",
            {
                "reference_pool": reference.to_dict(),
                "policy": self.pipeline.policy["dedup"],
                "native_receipts": receipts,
            },
            (union,),
            detect,
        )
        dedup_meta = {
            "deduplication_status": "completed",
            "dedup_reference_pool_artifact_id": reference.artifact_id,
            "dedup_evidence_artifact_id": marked.artifact_id,
        }
        selected = self._select(marked, dedup_meta)
        self.results.update(
            reference_pool=reference.to_dict(), dedup_evidence=marked.to_dict(), dedup_result=selected.to_dict()
        )
        if not decontam:
            return selected
        evaluation = check_eval_manifest(self.config.get("eval_manifest"), Path(self.config["eval_catalog"]))
        df_refs = {**self.normalized, **self.references}
        df_ids = [df_refs[name].artifact_id for name in sorted(df_refs)]

        def decon_detect(snapshot: Snapshot) -> dict:
            self._freeze_eval(snapshot, evaluation)
            for rows in batches(self.store.iter_rows(selected), self.batch_rows):
                output, attributes = [], []
                for row in rows:
                    flags = self.indexes[row["trace_source_id"]].marks(row["trace_record_id"])
                    attrs = {
                        "trace_record_id": row["trace_record_id"],
                        "trace_decon_result": project_decontamination_result(flags),
                        "trace_clean_keep": not flags["contaminated"],
                        "trace_selection_reason": "benchmark_contamination"
                        if flags["contaminated"]
                        else "decontam_retained",
                    }
                    attributes.append(attrs)
                    output.append({**row, **attrs})
                snapshot.write_rows("data", output)
                snapshot.write_rows("attributes", attributes)
                write_lineage(snapshot, selected, output)
            if "data" not in snapshot.counts:
                snapshot.write_rows("data", [])
            return {
                "level": "L1",
                "normalization_status": "completed",
                "processing_role": "decontamination_detection",
                "selection_status": "pending",
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "df_normalized_source_artifact_ids": df_ids,
            }

        decon = self._execute(
            "marin_cpu_decontamination_detection",
            {
                "eval_manifest": evaluation,
                "df_normalized_source_artifact_ids": df_ids,
                "policy": self.pipeline.policy["decontamination"],
            },
            tuple({ref.artifact_id: ref for ref in (selected, *[df_refs[name] for name in sorted(df_refs)])}.values()),
            decon_detect,
        )
        result = self._select(
            decon,
            {
                **dedup_meta,
                "dedup_result_artifact_id": selected.artifact_id,
                "decontamination_evidence_artifact_id": decon.artifact_id,
                "evaluation_manifest_sha256": evaluation["manifest_sha256"],
                "eval_catalog_sha256": evaluation["catalog_sha256"],
                "decontamination_status": "completed",
                "quality_scoring_status": "not_run",
                "clustering_status": "not_run",
            },
            level="L2",
        )
        self.results.update(decontamination_evidence=decon.to_dict(), L2=result.to_dict())
        return result

    def _exact_survivors(self) -> None:
        from curator_pretrain.core.record_index import EvidenceIndex

        with EvidenceIndex(cache_kib=self.config["artifact_io"]["sqlite_cache_kib"]) as audit:
            audit.connection.execute(
                "CREATE TABLE exact_groups(id TEXT PRIMARY KEY, survivors INTEGER, representative TEXT, source TEXT) WITHOUT ROWID"
            )
            for source, index in sorted(self.indexes.items()):
                for identity, count in index.db.execute(
                    "SELECT id,SUM(exact=0) FROM records WHERE local_keep=1 GROUP BY id"
                ):
                    canonical = index.db.execute(
                        "SELECT trace FROM records WHERE id=? AND local_keep=1 AND exact=0 ORDER BY native_file,native_row LIMIT 1",
                        (identity,),
                    ).fetchone()
                    audit.connection.execute(
                        "INSERT INTO exact_groups VALUES (?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
                        "survivors=survivors+excluded.survivors, "
                        "representative=CASE WHEN excluded.survivors>0 THEN excluded.representative ELSE representative END, "
                        "source=CASE WHEN excluded.survivors>0 THEN excluded.source ELSE source END",
                        (identity, count, canonical[0] if canonical else None, source if canonical else None),
                    )
            if audit.connection.execute("SELECT 1 FROM exact_groups WHERE survivors=0 LIMIT 1").fetchone():
                msg = "Pinned native Exact removed every occurrence of a content ID; original results retained, formal publication refused"
                raise ContractError(msg)
            if audit.connection.execute("SELECT 1 FROM exact_groups WHERE survivors!=1 LIMIT 1").fetchone():
                msg = "Native Exact did not identify exactly one canonical occurrence for every content group"
                raise ContractError(msg)
            audit.connection.commit()
            for index in self.indexes.values():
                index.db.execute(
                    "ATTACH DATABASE ? AS exact_proof", (str(Path(audit.temporary.name) / "index.sqlite"),)
                )
                index.db.execute(
                    "UPDATE records SET exact_trace=(SELECT representative FROM exact_proof.exact_groups g WHERE g.id=records.id), "
                    "exact_source=(SELECT source FROM exact_proof.exact_groups g WHERE g.id=records.id) WHERE local_keep=1"
                )
                index.db.commit()
                index.db.execute("DETACH DATABASE exact_proof")

    def _fuzzy_attributes(self, flags: dict) -> dict:
        if not flags["fuzzy_duplicate"]:
            return {**flags, "dup_representative_record_id": None, "dup_representative_source": None}
        source = self.pipeline.source_tags.get(flags["dup_representative_source_tag"])
        if source is None:
            msg = "A native fuzzy representative does not name a consumed source view"
            raise ContractError(msg)
        return {
            **flags,
            "dup_representative_source": source,
            "dup_representative_record_id": self.indexes[source].representative(flags["dup_representative_id"]),
        }

    def _freeze_eval(self, snapshot: Snapshot, evaluation: dict) -> None:
        root = snapshot.work / "eval-index"
        root.mkdir()
        _freeze_coverage_reports(evaluation, root / "sealed-coverage")
        sealed = root / "sealed-inputs"
        sealed.mkdir()
        for entry in evaluation["files"]:
            source = Path(evaluation["manifest_directory"]) / entry["path"]
            target = sealed / f"{entry['sha256']}.parquet"
            if not target.exists():
                with source.open("rb") as reader, target.open("xb") as writer:
                    shutil.copyfileobj(reader, writer)
            if file_sha256(source) != entry["sha256"] or file_sha256(target) != entry["sha256"]:
                msg = "Actual eval bytes changed during formal publication"
                raise ContractError(msg)
        hash_index = self.pipeline.root / "native" / "eval-bloom" / "_bloom" / "eval_hash_index.parquet"
        if not hash_index.is_file():
            msg = "Formal decontamination needs the actual native hash-to-eval attribution index"
            raise ContractError(msg)
        references = []
        for file in [hash_index, *sorted((self.pipeline.root / "eval-references" / "data").glob("*.parquet"))]:
            checksum = file_sha256(file)
            copied = snapshot.import_parquet("attributes", file, checksum)
            references.append({"path": copied.relative_to(snapshot.work).as_posix(), "source_sha256": checksum})
        snapshot.write_rows("reports", [{"payload_json": json.dumps({"evaluation_reference_files": references})}])
