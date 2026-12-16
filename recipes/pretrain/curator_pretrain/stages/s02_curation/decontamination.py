# SPDX-License-Identifier: Apache-2.0
"""Marin decontamination semantics; NeMo supplies the distributed map/IO path."""

from __future__ import annotations

import shutil
from collections import Counter
from contextlib import closing
from functools import lru_cache
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain._vendor.marin_decon import (
    NGramConfig,
    _bloom_hash,
    _document_overlap_and_matches,
    _extract_features,
)
from curator_pretrain.core.contracts import ArtifactRef, ContractError, digest, file_sha256

if TYPE_CHECKING:
    from collections.abc import Callable, Container, Iterable, Iterator

    from nemo_curator.backends.base import BaseExecutor
    from nemo_curator.stages.base import ProcessingStage
    from nemo_curator.tasks import FileGroupTask

    from curator_pretrain.core.artifacts import ArtifactStore
    from curator_pretrain.infra.runtime import NativeSession
    from curator_pretrain.stages.s02_curation.file_common_features import DropSetFiles


def normalized_sources(store: ArtifactStore, parent: ArtifactRef) -> tuple[ArtifactRef, ...]:
    """Find source layouts through the corpus ancestry, excluding statistical inputs."""
    pending, seen, sources = [(parent, None)], set(), {}
    while pending:
        ref, selected_source = pending.pop()
        if (ref.artifact_id, selected_source) in seen:
            continue
        seen.add((ref.artifact_id, selected_source))
        manifest = store.verify(ref)
        metadata, operation = manifest["metadata"], manifest["operation"]["name"]
        if (
            operation.startswith(("nemo_normalization_order:", "normalize:"))
            and metadata.get("normalization_order_status") == "completed"
        ):
            source = metadata.get("source_id")
            if selected_source is not None and source != selected_source:
                continue
            if not source or (source in sources and sources[source] != ref):
                msg = (
                    "DF requires one fixed normalized view per source; select a consistent source version in the Pool"
                )
                raise ContractError(msg)
            sources[source] = ref
        else:
            if metadata.get("processing_role") == "corpus_view" and not metadata.get("view_domains"):
                view_source = metadata["view_source_id"]
                if selected_source is not None and selected_source != view_source:
                    continue
                selected_source = view_source
            inputs = manifest["inputs"]
            if metadata.get("processing_role") == "decontamination_detection":
                inputs = inputs[:1]
            pending.extend((ArtifactRef(**value), selected_source) for value in inputs)
    if not sources:
        msg = "No certified normalized source layout is available for Marin DF; cleaned/deduplicated text cannot substitute for it"
        raise ContractError(msg)
    return tuple(sources[source] for source in sorted(sources))


def normalized_df_inputs(store: ArtifactStore, parent: ArtifactRef, *, pipeline=None) -> tuple[ArtifactRef, ...]:
    from curator_pretrain.stages.s01_normalize.df_views import df_view

    return tuple(df_view(store, ref, pipeline=pipeline) for ref in normalized_sources(store, parent))


def ngram_config(policy: dict[str, Any]) -> NGramConfig:
    return NGramConfig(
        **{
            key: policy[key]
            for key in (
                "ngram_length",
                "stride",
                "overlap_threshold",
                "min_matched_features",
                "paragraph_delimiter",
            )
        }
    )


def normalized_df_sample(
    store: ArtifactStore, references: tuple[ArtifactRef, ...], per_source_docs: int
) -> Iterator[dict]:
    """Stop decoding after each frozen source prefix, and close integrity guards."""
    for ref in references:
        with closing(store.iter_rows(ref, columns=["trace_record_id", "trace_source_id", "text"])) as rows:
            yield from islice(rows, per_source_docs)


def _freeze_coverage_reports(manifest: dict[str, Any], folder: Path) -> None:
    from curator_pretrain.registry.eval_catalog import _inside

    folder.mkdir()
    for target in manifest["targets"]:
        if manifest.get("status") == "partial" and not (target.get("coverage_report") or {}).get("sha256"):
            continue
        entry = target["coverage_report"]
        source = _inside(Path(manifest["manifest_directory"]), entry)
        destination = folder / f"{entry['sha256']}.json"
        if not destination.exists():
            with source.open("rb") as reader, destination.open("xb") as writer:
                shutil.copyfileobj(reader, writer)
        if file_sha256(destination) != entry["sha256"]:
            msg = "Coverage evidence changed while being frozen"
            raise ContractError(msg)


def eval_feature_rows(
    rows: list[dict[str, Any]], entry: dict[str, Any], policy: dict[str, Any]
) -> Iterator[dict[str, Any]]:
    ngram = ngram_config(policy)
    for row in rows:
        hashes = sorted({_bloom_hash(feature) for feature in _extract_features(row[entry["text_field"]], ngram)})
        if entry.get("require_self_match", True) and (
            not hashes or not _document_overlap_and_matches(row[entry["text_field"]], set(hashes), ngram)[1]
        ):
            msg = "Every required eval record must emit usable features and self-match; fix its extraction policy instead of silently omitting it"
            raise ContractError(msg)
        for value in hashes:
            yield {"hash": value, "target_id": entry["target_id"], "eval_id": row[entry["record_id_field"]]}


def build_eval_index(
    manifest: dict[str, Any],
    folder: Path,
    policy: dict[str, Any],
    executor: BaseExecutor,
    *,
    session: NativeSession | None = None,
    batch_rows: int = 1024,
    index_only: bool = False,
) -> Path:
    from nemo_curator.pipeline import Pipeline
    from nemo_curator.stages.text.io.writer.parquet import ParquetWriter
    from nemo_curator.tasks import DocumentBatch, FileGroupTask

    from curator_pretrain.stages.s02_curation.eval_stages import EvalFeatureStage
    from curator_pretrain.stages.s02_curation.evaluation_references import create_reference_tables

    def execute(name: str, stage: ProcessingStage, tasks: list[FileGroupTask]) -> list[FileGroupTask]:
        # The main graph owns Ray. Let the same scheduler reserve the GPU for
        # both index operations and isolate executors which detach on return.
        if session is not None:
            return session.pipeline(name, [stage], executor, tasks)
        return Pipeline(name=name, stages=[stage]).run(executor=executor, initial_tasks=tasks) or []

    folder.mkdir(parents=True, exist_ok=False)
    sealed = folder / "sealed-inputs"
    sealed.mkdir()
    _freeze_coverage_reports(manifest, folder / "sealed-coverage")
    cuda = policy.get("backend", "cpu") == "cuda"
    index_paths = []
    if cuda:
        from curator_pretrain.stages.s02_curation.gpu_decontamination.stages import (
            GPUBloomBuildStage,
            GPUFeatureIndexStage,
        )

        feature_stage = GPUFeatureIndexStage
        bloom = None
    else:
        import dupekit

        feature_stage = EvalFeatureStage
        bloom = dupekit.Bloom(policy["estimated_feature_count"], policy["false_positive_rate"])
    features = 0
    reference_policies = manifest["reference_validation_policies"]
    for index, entry in enumerate(manifest["files"]):
        path = Path(manifest["manifest_directory"]) / entry["path"]
        if file_sha256(path) != entry["sha256"]:
            msg = "Evaluation input changed after preflight"
            raise ContractError(msg)
        frozen = sealed / f"{entry['sha256']}.parquet"
        if not frozen.exists():
            with path.open("rb") as reader, frozen.open("xb") as writer:
                shutil.copyfileobj(reader, writer)
        if file_sha256(frozen) != entry["sha256"]:
            msg = "Evaluation input changed while being frozen"
            raise ContractError(msg)
        references = create_reference_tables(
            frozen, entry, folder / "reference-tables" / digest(entry), batch_rows=batch_rows
        )
        outputs = execute(
            f"marin_eval_index_{index}",
            feature_stage(
                entry={
                    **entry,
                    "text_field": "protected_text",
                    "record_id_field": "record_id",
                    "require_self_match": reference_policies[entry["reference_id"]]["require_self_match"],
                },
                policy=policy,
                output_folder=str(folder / f"index-{index:06d}"),
                batch_rows=batch_rows,
            ),
            [FileGroupTask(data=[str(path)], dataset_name="sealed_eval") for path in references],
        )
        if len(outputs or []) != len(references):
            msg = "Every sealed evaluation input must have an index receipt"
            raise ContractError(msg)
        for task in outputs:
            for filename in task.data:
                if cuda:
                    index_paths.append(filename)
                    continue
                for batch in pq.ParquetFile(filename).iter_batches(columns=["hash"]):
                    for value in batch["hash"].to_pylist():
                        bloom.add(value)
                        features += 1
        if file_sha256(path) != entry["sha256"]:
            msg = "Evaluation input changed while its index was being built"
            raise ContractError(msg)
    if index_only:
        if not cuda or not index_paths:
            raise ContractError("A standalone GPU Eval index needs feature receipts")
        import json

        (folder / "index-files.json").write_text(json.dumps([str(Path(p).relative_to(folder)) for p in index_paths]))
        return folder
    if cuda:
        cache = folder / "bloom-cache.parquet"
        outputs = execute(
            "marin_cuda_bloom",
            GPUBloomBuildStage(policy, str(cache)),
            [FileGroupTask(data=index_paths, dataset_name="eval_feature_union")],
        )
        if len(outputs or []) != 1 or outputs[0].data != [str(cache)] or not cache.is_file():
            msg = "GPU Bloom build did not return its complete artifact"
            raise ContractError(msg)
        return cache
    if not features:
        msg = "The complete eval union emitted no matchable features"
        raise ContractError(msg)
    cache = folder / "bloom-cache.parquet"
    ParquetWriter(path=str(folder), mode="ignore").write_data(
        DocumentBatch(dataset_name="rebuildable_bloom_cache", data=pa.table({"payload": [bloom.save_bytes()]})),
        str(cache),
    )
    return cache


@lru_cache(maxsize=2)
def load_bloom(path: str, sha256: str) -> Container[int]:
    import dupekit

    payload = Path(path)
    if file_sha256(payload) != sha256:
        msg = "Bloom cache bytes differ from the frozen index"
        raise ContractError(msg)
    return dupekit.Bloom.load_bytes(pq.ParquetFile(payload).read(columns=["payload"])["payload"][0].as_py())


def common_feature_drop_sets(
    rows: Iterable[dict[str, Any]],
    membership: Container[int],
    policy: dict[str, Any],
) -> tuple[dict[str, frozenset[int]], list[dict[str, Any]]]:
    """Consume frozen normalized shard/row order with Marin's per-document DF."""
    ngram, settings = ngram_config(policy), policy["common_features"]
    by_source: dict[str, dict[str, Any]] = {}
    for row in rows:
        source = row["trace_source_id"]
        if source not in by_source:
            by_source[source] = {
                "seen": 0,
                "local": Counter(),
                "global": Counter(),
                "local_docs": 0,
                "global_docs": 0,
                "sample": [],
            }
        state = by_source[source]
        index = state["seen"]
        state["seen"] += 1
        if index >= settings["global_sample_docs"] or not row["text"]:
            continue
        hashes = {_bloom_hash(feature) for feature in _extract_features(row["text"], ngram)}
        hashes = {value for value in hashes if value in membership}
        state["global"].update(hashes)
        state["global_docs"] += 1
        local = index < settings["source_sample_docs"]
        if local:
            state["local_docs"] += 1
            state["local"].update(hashes)
        state["sample"].append(
            {
                "trace_record_id": row["trace_record_id"],
                "source_id": source,
                "sample_kind": "local_and_global" if local else "global",
                "sample_order": index,
            }
        )
    local_drops, global_counts, global_sources, evidence = {}, Counter(), Counter(), []
    for source, state in sorted(by_source.items()):
        local_counts, source_global_counts = state["local"], state["global"]
        local_documents, global_documents = state["local_docs"], state["global_docs"]
        evidence.extend(state["sample"])
        threshold = max(settings["source_common_min_abs"], int(settings["source_common_fraction"] * local_documents))
        local_drops[source] = frozenset(value for value, count in local_counts.items() if count >= threshold)
        global_counts.update(source_global_counts)
        global_sources.update(source_global_counts.keys())
        for value in sorted(source_global_counts):
            evidence.append(
                {
                    "source_id": source,
                    "feature_hash_uint64": str(value),
                    "local_df": local_counts[value],
                    "global_df_contribution": source_global_counts[value],
                    "local_documents": local_documents,
                    "global_documents": global_documents,
                    "local_threshold": threshold,
                    "local_drop": value in local_drops[source],
                }
            )
    global_drop = frozenset(
        value
        for value, count in global_counts.items()
        if count >= settings["global_common_min_abs"]
        and global_sources[value] >= settings["global_common_min_sources"]
    )
    for value in sorted(global_drop):
        evidence.append(
            {
                "source_id": "_global",
                "feature_hash_uint64": str(value),
                "global_df": global_counts[value],
                "source_df": global_sources[value],
                "global_drop": True,
            }
        )
    return {source: values | global_drop for source, values in local_drops.items()}, evidence


def marker(
    bloom_path: Path,
    policy: dict[str, Any],
    drops: dict[str, frozenset[int]] | DropSetFiles,
) -> Callable[..., dict[str, Any]]:
    checksum, config = file_sha256(bloom_path), ngram_config(policy)

    def mark(text: str, trace_source_id: str) -> dict[str, Any]:
        if trace_source_id not in drops:
            msg = "Every source needs a frozen common-feature drop set"
            raise ContractError(msg)
        score, matches = _document_overlap_and_matches(
            text,
            load_bloom(str(bloom_path), checksum),
            config,
            drops[trace_source_id],
        )
        return {
            "contaminated": bool(matches),
            "max_overlap": score,
            "matched_hashes_uint64": [str(value) for value in matches],
        }

    return mark


def keep_uncontaminated(value: dict[str, Any]) -> bool:
    return not value["contaminated"]


def contamination_reason(value: dict[str, Any]) -> str:
    return "eval_feature_overlap" if value["contaminated"] else "no_eval_match"
