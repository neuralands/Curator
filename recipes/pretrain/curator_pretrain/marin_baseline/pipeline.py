# SPDX-License-Identifier: Apache-2.0
"""Execute the pinned Marin data operators on CPU, without a NeMo executor."""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from curator_pretrain.core.contracts import MARIN_COMMIT, ContractError, digest, file_sha256
from curator_pretrain.marin_baseline.records import (
    EVAL_REFERENCE_SCHEMA,
    evidence_for_shard,
    freeze_eval_original,
    prepare_file,
    protected_eval_rows,
    write_rows,
)
from curator_pretrain.marin_baseline.runtime import activate
from curator_pretrain.marin_baseline.tracking import Journal, save_json
from curator_pretrain.registry.eval_catalog import check_eval_manifest
from curator_pretrain.registry.profiles import common_policy, source_profile
from curator_pretrain.registry.source_recipes import validate_source_scope
from curator_pretrain.shared.paths import REPOSITORY
from curator_pretrain.stages.s01_normalize.source_adapter import source_inventory

if TYPE_CHECKING:
    from collections.abc import Callable

    from experiments.datakit.global_exact_dedup import GlobalExactDedupData
    from marin.processing.classification.deduplication.cluster_verify import ClusterVerifiedFuzzyDupsAttrData

MIN_SHORT_EXACT_TOKENS = 3

DEFAULT_SETTINGS = Path(__file__).resolve().parents[2] / "configs" / "marin-cpu.json"


def load_settings(path: Path = DEFAULT_SETTINGS) -> dict:
    settings = json.loads(path.read_text())
    default = json.loads(DEFAULT_SETTINGS.read_text())
    if set(settings) != set(default) or settings["reference_commit"] != MARIN_COMMIT:
        msg = "Unknown or missing Marin CPU settings, or a different reference commit"
        raise ContractError(msg)
    for key in (
        "max_workers",
        "cc_max_iterations",
        "batch_rows",
        "cluster_text_output_shards",
        "verify_reduce_shards",
    ):
        if type(settings[key]) is not int or settings[key] < 1:
            msg = f"{key} must be a positive integer"
            raise ContractError(msg)
    if type(settings["worker_cpu"]) is not int or settings["worker_cpu"] < 1:
        msg = "worker_cpu must be a positive integer"
        raise ContractError(msg)
    return settings


class _CCObserver(logging.Handler):
    incomplete = False

    def emit(self, record: logging.LogRecord) -> None:
        if record.getMessage().startswith("Connected components did not converge"):
            self.incomplete = True


class MarinPipeline:
    """Fresh native executions; no in-memory reference dedup or GPU fallback."""

    def __init__(self, config: dict, *, marin_root: Path, output: Path, settings: dict, initial_pool: bool = False):
        started = time.perf_counter()
        output = output.expanduser().resolve()
        if output.is_relative_to(REPOSITORY) or output.exists():
            msg = "Use a fresh output directory outside the source repository"
            raise ContractError(msg)
        if output.is_relative_to(Path("/mnt/shared/team/Data").resolve()):
            msg = "Use personal persistent space for baseline outputs"
            raise ContractError(msg)
        if any(s["role"] != "training" for s in config["sources"]):
            msg = "Eval reference sources cannot enter the training source pool"
            raise ContractError(msg)
        extensions = config["extensions"]
        if any(
            extensions.get(key)
            for key in ("modules", "source_prepare", "cleaner", "after_clean", "rules", "dedup", "decontamination")
        ):
            msg = "Marin CPU baseline uses pinned source profiles; arbitrary L0-L2 extension slots are not executed and must be disabled"
            raise ContractError(msg)
        self.config, self.root, self.settings = config, output, settings
        self.initial_pool = initial_pool
        if initial_pool and config["dedup"].get("reference_pool_artifact_id"):
            msg = "--initial-pool and an existing reference Pool describe different input scopes"
            raise ContractError(msg)
        tracking = Path(config["tracking_root"]).expanduser().resolve()
        if tracking.is_relative_to(Path("/mnt/shared/team/Data").resolve()):
            msg = "CPU comparison artifacts must use a personal tracking root"
            raise ContractError(msg)
        self.policy = common_policy(config)
        decon = self.policy["decontamination"]
        if (
            decon["mode"] != "word_ngram"
            or decon["min_short_exact_tokens"] != MIN_SHORT_EXACT_TOKENS
            or decon["feature_hash"] != "blake2b_64_big_endian"
            or decon["common_features"]["sample_order"] != "normalized_shard_then_row"
        ):
            msg = "This baseline uses the pinned upstream feature policy; unsupported overrides must not be silently ignored"
            raise ContractError(msg)
        self.inventory = {s["source_id"]: source_inventory(s) for s in config["sources"]}
        output.mkdir(parents=True)
        runtime = activate(marin_root, output / "scratch")
        from fray.types import ResourceConfig
        from zephyr.context import ZephyrContext

        self.resources = ResourceConfig(
            cpu=settings["worker_cpu"], ram=settings["worker_ram"], disk=settings["worker_disk"]
        )
        self.kwargs = {"worker_resources": self.resources, "max_workers": settings["max_workers"]}
        self.context = ZephyrContext(
            name="marin-baseline", resources=self.resources, max_workers=settings["max_workers"]
        )
        identity = {
            "runtime": runtime,
            "settings": settings,
            "sources": config["sources"],
            "source_policies": {s["source_id"]: source_profile(config, s["source_id"]) for s in config["sources"]},
            "source_files": self.inventory,
            "policy": self.policy,
            "project_code": _code_identity(),
            "eval_manifest_sha256": config.get("eval_manifest_sha256"),
            "initial_pool": initial_pool,
        }
        self.journal = Journal(output, identity, started=started)
        save_json(output / "effective-config.json", config)
        self.normalized, self.source_paths = {}, {}
        self.df_inputs, self.reference_sources = {}, []
        self.native_metadata = {}
        self.reference_input, self.reference_df_inputs = None, ()
        self.source_tags = {}
        from curator_pretrain.marin_baseline.publication import ProjectPublication

        self.publication = ProjectPublication(self)

    def _native(
        self, name: str, fn: Callable[..., Any], *, parents: list[str], role: str = "algorithm_attributes", **kwargs
    ) -> tuple[Any, Path]:
        from marin.execution.artifact import write_artifact

        path = self.root / "native" / name
        self.native_metadata[str(path)] = {
            "parents": parents,
            "role": role,
            "artifact_kind": "attributes",
            "level": None,
            "subject_level": None if role == "evaluation_reference" else "L1",
            "native_function": fn.__module__ + "." + fn.__name__,
            "effective_parameters": _jsonable(kwargs),
        }
        with self.journal.stage(name):
            result = fn(output_path=str(path), **kwargs)
            write_artifact(result, str(path))
        return result, path

    def _raw(self, source: dict) -> Path:
        name = source["source_id"]
        items = self.inventory[name]
        validate_source_scope(source, items)
        with self.journal.stage("L0:" + name, "tracking_io"):
            return self.publication.ingest(source, items)

    def _normalize(self, source: dict) -> None:
        from marin.datakit.normalize import DedupMode, normalize_to_parquet
        from zephyr.dataset import Dataset
        from zephyr.readers import SUPPORTED_EXTENSIONS

        name, slug = source["source_id"], digest(source["source_id"])[:16]
        raw = self._raw(source)
        policy = source_profile(self.config, name)["policy"]["normalize"]
        identity = source["resolved_source_recipe"]["transform"]["parameters"]["method"] == "identity"
        if not all(item["name"].endswith(SUPPORTED_EXTENSIONS) for item in self.inventory[name]):
            msg = "Raw bytes are retained as L0. This format requires an upstream Marin source converter before Normalize; the CPU baseline will not substitute a NeMo reader"
            raise ContractError(msg)
        direct = identity
        prepared = self.root / "prepared" / slug
        tasks = [
            {
                "source": source,
                "file": item,
                "raw": str(raw),
                "output": str(prepared),
                "materialize": not direct,
                "policy": policy,
                "profile": source_profile(self.config, name),
                "provenance": self.publication.provenance(source),
                "batch_rows": self.settings["batch_rows"],
            }
            for item in self.inventory[name]
        ]
        with self.journal.stage("source_prepare:" + name, "source_adapter_and_lineage") as stage:
            outcomes = self.context.execute(Dataset.from_list(tasks).map(prepare_file)).results
            stage["files"] = outcomes
            if not sum(item["prepared"] for item in outcomes):
                msg = f"No prepared documents for {name}; see the complete rejection/lineage tables"
                raise ContractError(msg)
        input_path = raw / "raw" if direct else prepared / "inputs"
        result, native = self._native(
            "normalize-" + slug,
            normalize_to_parquet,
            parents=[str(input_path)],
            input_path=str(input_path),
            text_field=source["text_field"],
            id_field=source.get("id_field"),
            target_partition_bytes=policy["target_partition_bytes"],
            max_whitespace_run_chars=policy["max_whitespace_run_chars"],
            dedup_mode=DedupMode(policy["dedup_mode"]),
            bare=policy["bare"],
            drop_fields=tuple(policy["drop_fields"]),
            **self.kwargs,
        )
        self.normalized[name], self.source_paths[name] = result, native
        self.df_inputs[name] = result.main_output_dir
        with self.journal.stage("publication:L1:" + name, "tracking_io"):
            project_ref = self.publication.normalize(source, prepared, native, input_path)
        with self.journal.stage("labels:L1:" + name, "tracking_io"):
            self.journal.seal(
                prepared,
                {
                    "level": None,
                    "artifact_kind": "attributes",
                    "subject_level": "L0",
                    "source_id": name,
                    "parents": [str(raw)],
                    "role": "source_preparation_evidence",
                    "revision": source["revision"],
                    "data_types": source["data_types"],
                    "language": source["language"],
                },
            )
            self.journal.seal(
                native,
                {
                    "level": None,
                    "subject_level": "L1",
                    "project_artifact": project_ref.to_dict(),
                    "source_id": name,
                    "revision": source["revision"],
                    "data_types": source["data_types"],
                    "language": source["language"],
                    "parents": [str(raw)],
                    "lineage": str(prepared / "lineage"),
                    "source_recipe": source["resolved_source_recipe"],
                    "normalize_policy": policy,
                },
            )

    def _priority_inputs(self) -> None:
        """Align native path priority with Global Exact's logical source order.

        Cluster-text sorts source keys, while Global Exact sorts source names.
        Hash-named paths can otherwise select opposite copies of an identical
        document, so the union of duplicate flags would discard both copies.
        Same-filesystem links preserve native bytes, shards and original DF input.
        """
        sources = {s["source_id"]: s for s in [*self.config["sources"], *self.reference_sources]}
        ordered = sorted(self.normalized)
        self.journal.report["identity"]["source_priority"] = ordered
        with self.journal.stage("native_source_priority_views", "tracking_io"):
            for rank, name in enumerate(ordered):
                normalized = self.normalized[name]
                original = Path(normalized.main_output_dir)
                path = self.root / "dedup-inputs" / f"{rank:012d}-{digest(name)[:16]}"
                main = path / "outputs" / "main"
                main.mkdir(parents=True)
                for shard in sorted(original.glob("*.parquet")):
                    if shard.is_symlink() or not shard.resolve().is_relative_to(self.root):
                        msg = "Priority views must link only this run's own materialized normalized inputs"
                        raise ContractError(msg)
                    os.link(shard, main / shard.name)
                self.journal.seal(
                    path,
                    {
                        "level": None,
                        "subject_level": "L1",
                        **{key: sources[name].get(key) for key in ("source_id", "revision", "data_types", "language")},
                        "parents": [str(self.source_paths[name])],
                        "source_priority": rank,
                        "layout_preserved": True,
                        "storage": "same_filesystem_hardlink_view",
                        "lineage": sources[name].get("lineage")
                        or str(self.root / "prepared" / digest(name)[:16] / "lineage"),
                    },
                )
                self.normalized[name] = normalized.model_copy(update={"main_output_dir": str(main)})
                self.source_paths[name] = path

    def _dedup(self) -> tuple[Any, Any, Any]:
        from experiments.datakit.global_exact_dedup import global_exact_deduplicate
        from marin.datakit.copartitioned import CopartitionedSource
        from marin.datakit.source_key import datakit_source_key
        from marin.processing.classification.deduplication.cluster_dedup import ClusterDedupParams
        from marin.processing.classification.deduplication.cluster_text import ClusterTextParams
        from marin.processing.classification.deduplication.cluster_verify import (
            ClusterVerificationLimits,
            verify_cluster_text,
        )
        from marin.processing.classification.deduplication.fuzzy_dups import compute_fuzzy_dups_attrs
        from marin.processing.classification.deduplication.fuzzy_minhash import compute_minhash_attrs
        from marin.processing.classification.deduplication.large_clusters import (
            LargeClusterParams,
            plan_large_clusters,
        )
        from marin.processing.classification.deduplication.materialize_cluster_text import materialize_cluster_text

        self.source_tags = {datakit_source_key(value.main_output_dir): name for name, value in self.normalized.items()}
        self.journal.report["identity"]["native_source_tags"] = self.source_tags
        exact, _ = self._native(
            "global-exact",
            global_exact_deduplicate,
            parents=[str(p) for p in self.source_paths.values()],
            sources=self.normalized,
            **self.kwargs,
        )
        minhash, minhash_paths = [], []
        for name, normalized in self.normalized.items():
            result, path = self._native(
                "minhash-" + digest(name)[:16],
                compute_minhash_attrs,
                parents=[str(self.source_paths[name])],
                source=normalized,
                **self.policy["dedup"]["minhash"],
                **self.kwargs,
            )
            minhash.append(result)
            minhash_paths.append(str(path))
        observer = _CCObserver()
        logger = logging.getLogger("marin.processing.classification.deduplication.fuzzy_dups")
        logger.addHandler(observer)
        try:
            candidates, candidate_path = self._native(
                "fuzzy-candidates",
                compute_fuzzy_dups_attrs,
                parents=minhash_paths,
                inputs=minhash,
                cc_max_iterations=self.settings["cc_max_iterations"],
                max_parallelism=self.settings["max_workers"],
                worker_resources=self.resources,
            )
        finally:
            logger.removeHandler(observer)
        self.journal.report["cc_status"] = "incomplete" if observer.incomplete else "converged"
        if observer.incomplete:
            msg = "Upstream CC reached its iteration cap; retained candidate evidence, no complete L2 published"
            raise ContractError(msg)
        plan, plan_path = self._native(
            "large-cluster-plan",
            plan_large_clusters,
            parents=[str(candidate_path)],
            prefix=str(self.root),
            candidates=str(candidate_path),
            params=LargeClusterParams(minimum_size=self.policy["dedup"]["limits"]["max_cluster_size"]),
            **self.kwargs,
        )
        text, text_path = self._native(
            "cluster-text",
            materialize_cluster_text,
            parents=[str(plan_path), str(candidate_path), *[str(p) for p in self.source_paths.values()]],
            prefix=str(self.root),
            plan=plan,
            normalized_sources=[
                CopartitionedSource(datakit_source_key(n.main_output_dir), n.main_output_dir)
                for n in self.normalized.values()
            ],
            params=ClusterTextParams(
                output_shards=self.settings["cluster_text_output_shards"],
                max_cluster_size=self.policy["dedup"]["limits"]["max_cluster_size"],
            ),
            **self.kwargs,
        )
        verified, _ = self._native(
            "fuzzy-verified",
            verify_cluster_text,
            parents=[str(text_path)],
            cluster_text=text.path,
            params=ClusterDedupParams(**self.policy["dedup"]["verification"]),
            limits=ClusterVerificationLimits(
                **{key: value for key, value in self.policy["dedup"]["limits"].items() if key != "max_cluster_size"}
            ),
            reduce_shards=self.settings["verify_reduce_shards"],
            **self.kwargs,
        )
        return exact, candidates, verified

    def _decon(self) -> dict:
        from marin.datakit.decon import NGramConfig, build_all_source_drop_sets, build_eval_bloom, decon_to_parquet

        from curator_pretrain.marin_baseline.benchmark import df_source_layouts

        self.journal.report["identity"]["df_source_layouts"] = df_source_layouts(
            self.publication.store,
            (*self.publication.normalized.values(), *self.publication.references.values()),
        )

        evaluation = check_eval_manifest(self.config.get("eval_manifest"), Path(self.config["eval_catalog"]))
        if (
            evaluation["manifest_sha256"] != self.config.get("eval_manifest_sha256")
            or evaluation["catalog_sha256"] != self.config["eval_catalog_sha256"]
        ):
            msg = "Eval scope changed after the benchmark configuration was frozen"
            raise ContractError(msg)
        policy = self.policy["decontamination"]
        ngram = NGramConfig(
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
        with self.journal.stage("eval_reference_parquet", "eval_io"):
            root = self.root / "eval-references"
            for index, entry in enumerate(evaluation["files"]):
                path = Path(evaluation["manifest_directory"]) / entry["path"]
                original = freeze_eval_original(path, entry, root)
                require_match = evaluation["reference_validation_policies"][entry["reference_id"]][
                    "require_self_match"
                ]
                write_rows(
                    root / "data" / f"{index:06d}.parquet",
                    protected_eval_rows(original, entry, require_match, ngram, self.settings["batch_rows"]),
                    EVAL_REFERENCE_SCHEMA,
                )
            save_json(root / "frozen-eval-manifest.json", evaluation)
            self.journal.seal(
                root,
                {"role": "evaluation_reference", "parents": [], "eval_manifest_sha256": evaluation["manifest_sha256"]},
            )
        bloom, bloom_path = self._native(
            "eval-bloom",
            build_eval_bloom,
            parents=[str(root)],
            role="evaluation_reference",
            eval_data_sources=str(root / "data"),
            ngram=ngram,
            estimated_doc_count=policy["estimated_feature_count"],
            false_positive_rate=policy["false_positive_rate"],
            **self.kwargs,
        )
        common = policy["common_features"]
        drops, drop_path = self._native(
            "common-features",
            build_all_source_drop_sets,
            parents=[str(bloom_path), *self.df_inputs.values()],
            sources=[(digest(name)[:16], path) for name, path in sorted(self.df_inputs.items())],
            prebuilt_bloom_dir=bloom.bloom_dir,
            ngram=ngram,
            sample_docs=common["source_sample_docs"],
            common_frac=common["source_common_fraction"],
            common_min_abs=common["source_common_min_abs"],
            global_sample_docs=common["global_sample_docs"],
            global_common_min_abs=common["global_common_min_abs"],
            global_common_min_sources=common["global_common_min_sources"],
            **self.kwargs,
        )
        outputs = {}
        for name, normalized in self.normalized.items():
            result, _ = self._native(
                "decon-" + digest(name)[:16],
                decon_to_parquet,
                parents=[str(self.source_paths[name]), str(bloom_path), str(drop_path)],
                normalized_data=normalized,
                prebuilt_bloom_dir=bloom.bloom_dir,
                ngram=ngram,
                drop_set_dirs=[str(Path(drops.output_dir) / digest(name)[:16]), drops.global_output_dir],
                **self.kwargs,
            )
            outputs[name] = result
        return outputs

    def _fuzzy_selection_inputs(self, verified: ClusterVerifiedFuzzyDupsAttrData) -> dict[str, str]:
        """Bridge native positive-only markers to consolidate's file-pair contract."""
        from marin.datakit.source_key import datakit_source_key
        from marin.processing.classification.deduplication.cluster_verify import (
            CLUSTER_DUPLICATE_SCHEMA,
            COUNTER_PREFIX,
        )

        expected = verified.counters[f"{COUNTER_PREFIX}/markers"]
        actual = sum(
            pq.read_metadata(shard).num_rows
            for source in verified.sources.values()
            for shard in Path(source.attr_dir).glob("*.parquet")
        )
        if actual != expected:
            msg = "Native fuzzy marker files do not match the completed producer's marker count; missing evidence cannot be filled as empty"
            raise ContractError(msg)
        result = {}
        with self.journal.stage("native_sparse_fuzzy_selection_views", "tracking_io"):
            for name, normalized in self.normalized.items():
                producer = Path(verified.sources[datakit_source_key(normalized.main_output_dir)].attr_dir)
                names = {p.name for p in Path(normalized.main_output_dir).glob("*.parquet")}
                if {p.name for p in producer.glob("*.parquet")} - names:
                    msg = "Native fuzzy marker shards differ from the normalized source layout"
                    raise ContractError(msg)
                path = self.root / "fuzzy-selection-inputs" / digest(name)[:16]
                data = path / "data"
                data.mkdir(parents=True)
                empty = []
                for basename in sorted(names):
                    source, destination = producer / basename, data / basename
                    if source.exists():
                        if source.is_symlink() or not source.resolve().is_relative_to(self.root):
                            msg = "Sparse marker views may only link this run's native producer files"
                            raise ContractError(msg)
                        os.link(source, destination)
                    else:
                        write_rows(destination, (), CLUSTER_DUPLICATE_SCHEMA)
                        empty.append(basename)
                self.journal.seal(
                    path,
                    {
                        "level": None,
                        "artifact_kind": "attributes",
                        "subject_level": "L1",
                        "role": "verified_fuzzy_selection_input",
                        "source_id": name,
                        "parents": [str(producer)],
                        "verified_marker_count_total": expected,
                        "materialized_empty_shards": empty,
                    },
                )
                result[name] = str(data)
        return result

    def _select(
        self, exact: GlobalExactDedupData, verified: ClusterVerifiedFuzzyDupsAttrData, decon: dict | None
    ) -> dict:
        from marin.datakit.source_key import datakit_source_key
        from marin.processing.classification.consolidate import FilterConfig, FilterType, consolidate
        from zephyr.dataset import Dataset

        published = {}
        fuzzy_inputs = self._fuzzy_selection_inputs(verified)
        for source in [*self.config["sources"], *self.reference_sources]:
            name, slug = source["source_id"], digest(source["source_id"])[:16]
            normalized = self.normalized[name]
            key = datakit_source_key(normalized.main_output_dir)
            keep_fuzzy = source.get("keep_fuzzy_duplicates")
            if keep_fuzzy is None:
                keep_fuzzy = source_profile(self.config, name)["policy"]["dedup"]["keep_fuzzy_duplicates"]
            filters = [
                {"kind": "exact", "attribute_path": exact.sources[key].attr_dir, "name": "dup_doc", "sparse": True},
                {"kind": "fuzzy", "attribute_path": fuzzy_inputs[name], "name": "dup_doc", "sparse": True},
            ]
            if decon is not None:
                filters.append(
                    {
                        "kind": "decon",
                        "attribute_path": decon[name].main_output_dir,
                        "name": "contaminated",
                        "sparse": False,
                    }
                )
            native_filters = [
                FilterConfig(
                    type=FilterType.REMOVE_DOC,
                    attribute_path=f["attribute_path"],
                    name=f["name"],
                    keep_if_missing=f["sparse"],
                )
                for f in filters
                if not (keep_fuzzy and f["kind"] == "fuzzy")
            ]
            output = self.root / ("L2" if decon is not None else "dedup-only-L1") / slug
            with self.journal.stage("selection:" + name):
                consolidate(
                    input_path=normalized.main_output_dir,
                    output_path=str(output / "data"),
                    filters=native_filters,
                    filetype="parquet",
                    **self.kwargs,
                )
            tasks = [
                {
                    "input": str(p),
                    "filters": filters,
                    "keep_fuzzy": keep_fuzzy,
                    "source_id": name,
                    "output": str(output / "evidence" / p.stem),
                    "batch_rows": self.settings["batch_rows"],
                }
                for p in sorted(Path(normalized.main_output_dir).glob("*.parquet"))
            ]
            with self.journal.stage("selection_evidence:" + name, "tracking_io") as stage:
                evidence = self.context.execute(Dataset.from_list(tasks).map(evidence_for_shard)).results
                actual = sum(pq.ParquetFile(p).metadata.num_rows for p in (output / "data").glob("*.parquet"))
                if actual != sum(item["retained"] for item in evidence):
                    msg = "Native consolidation and complete selection evidence disagree"
                    raise ContractError(msg)
                stage["counts"] = evidence
                index = self.publication.indexes[name]
                index.load_marks(output / "evidence", self.settings["batch_rows"])
                index.verify_selection(
                    sorted((output / "data").glob("*.parquet")),
                    keep_fuzzy=keep_fuzzy,
                    decontam=decon is not None,
                    batch_rows=self.settings["batch_rows"],
                )
                manifest = self.journal.seal(
                    output,
                    {
                        "level": None,
                        "subject_level": "L2" if decon is not None else "L1",
                        "source_id": name,
                        "revision": source["revision"],
                        "data_types": source["data_types"],
                        "language": source["language"],
                        "parents": [str(self.source_paths[name]), *[f["attribute_path"] for f in filters]],
                        "lineage": source.get("lineage") or str(self.root / "prepared" / slug / "lineage"),
                        "keep_fuzzy_duplicates": keep_fuzzy,
                        "eval_manifest_sha256": self.config.get("eval_manifest_sha256") if decon is not None else None,
                        "pool_identity": self._pool_identity(),
                        "admission": "native_result_project_publication_is_recorded_separately",
                    },
                )
                published[name] = {
                    "path": str(output),
                    "manifest_sha256": file_sha256(output / "baseline-manifest.json"),
                    "artifact_id": manifest["artifact_id"],
                }
        return published

    def _pool_identity(self) -> str:
        return digest(
            {
                "sources": self.inventory,
                "reference_pool": self.journal.report["identity"].get("reference_pool"),
            }
        )

    def run(self, until: str = "decontam") -> dict:
        return self.publication.run(until)

    def _require_reference_scope(self, until: str) -> None:
        if until != "normalize" and not (self.config["dedup"].get("reference_pool_artifact_id") or self.initial_pool):
            msg = "Set the actual reference Pool, or explicitly choose --initial-pool for the first source collection"
            raise ContractError(msg)
        if until != "normalize" and self.config["dedup"].get("reference_pool_artifact_id"):
            from curator_pretrain.marin_baseline.reference import prepare_reference

            prepare_reference(self)

    def _run_native(self, until: str = "decontam") -> dict:
        try:
            if until == "decontam":
                check_eval_manifest(self.config.get("eval_manifest"), Path(self.config["eval_catalog"]))
            self._require_reference_scope(until)
            for source in self.config["sources"]:
                self._normalize(source)
            if until == "normalize":
                self.journal.report["status"] = "completed_L1"
                self.journal.report["outputs"] = {
                    name: {"path": value.main_output_dir} for name, value in self.normalized.items()
                }
            else:
                from curator_pretrain.marin_baseline.reference import import_reference

                self.reference_sources = import_reference(self)
                self._priority_inputs()
                exact, _, verified = self._dedup()
                decon = self._decon() if until == "decontam" else None
                self.journal.report["outputs"] = self._select(exact, verified, decon)
                with self.journal.stage("publication:" + until, "tracking_io"):
                    self.publication.publish(decontam=decon is not None)
                self.journal.report["status"] = "completed_L2" if decon is not None else "completed_dedup_only_L1"
            for native in sorted((self.root / "native").iterdir()):
                if not (native / "baseline-manifest.json").exists():
                    with self.journal.stage("labels:" + native.name, "tracking_io"):
                        self.journal.seal(
                            native,
                            {
                                **self.native_metadata[str(native)],
                                "pool_identity": self._pool_identity(),
                            },
                        )
        except BaseException as exc:
            self.journal.report.update(status="failed", error=f"{type(exc).__name__}: {exc}")
            raise
        finally:
            self.journal.report["project_publication"] = {
                "pipeline_run_id": self.publication.run_id,
                "tracking_root": str(self.publication.store.root),
                "artifacts": self.publication.results,
                "eligible_for_training": False,
            }
            self.context.shutdown()
            self.journal.flush()
        return {
            "path": str(self.root),
            "report": str(self.root / "run.json"),
            "status": self.journal.report["status"],
            "project_publication": self.journal.report["project_publication"],
        }


def _code_identity() -> dict:
    import subprocess

    git = shutil.which("git")
    if git is None:
        msg = "Benchmark source provenance requires git"
        raise ContractError(msg)
    head = subprocess.check_output([git, "-C", str(REPOSITORY), "rev-parse", "HEAD"], text=True).strip()  # noqa: S603
    patch = subprocess.check_output([git, "-C", str(REPOSITORY), "diff", "HEAD"], text=True)  # noqa: S603
    return {
        "head": head,
        "working_diff_sha256": digest(patch),
        "baseline_sources_sha256": digest({p.name: file_sha256(p) for p in Path(__file__).parent.glob("*.py")}),
    }


def _jsonable(value: object) -> object:
    from dataclasses import asdict, is_dataclass

    from pydantic import BaseModel

    if isinstance(value, BaseModel):
        return _jsonable(value.model_dump())
    if is_dataclass(value) and not isinstance(value, type):
        return _jsonable(asdict(value))
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(item) for item in value]
    return value
