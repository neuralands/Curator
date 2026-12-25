# SPDX-License-Identifier: Apache-2.0
"""Benchmark the real L2 writer and content audit in a private, unregistered diagnostic directory."""

import os
import time
from pathlib import Path


def install():
    import multiprocessing as mp
    from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
    from functools import partial

    from curator_pretrain.core.artifacts import Application, Snapshot
    from curator_pretrain.core.boundaries import PUBLICATION_SCHEMA_VERSION
    from curator_pretrain.core.contracts import (
        LEVEL_SCHEMA_VERSION,
        ArtifactRef,
        ContractError,
        canonical_json,
        digest,
        level_requirements,
        new_id,
    )
    from curator_pretrain.streaming import publication
    from curator_pretrain.streaming.contract import ZERO

    from .body_audit import audit as parallel_body_audit
    from .body_cache import install as install_cache
    from .file_labels import LabelPipeline
    from .file_labels import audit as parallel_label_audit
    from .inventory import PipelinedCopy
    from .inventory import inventory as parallel_inventory
    from .write import _init
    from .write import write as parallel_write

    install_cache()
    original = publication.publish

    def validate_levels(snapshot, metadata):
        from types import SimpleNamespace

        from curator_pretrain.infra.artifact_io import io_parameters

        settings = io_parameters(snapshot)
        settings["parquet_batch_rows"] = max(256, settings["parquet_batch_rows"])
        proxy = SimpleNamespace(_artifact_io_settings=settings)

        def check(path, level, representation):
            if level != "L2" or representation != "text":
                raise ContractError("Unexpected private corpus level")
            Snapshot._validate_corpus_partition(proxy, path, level, representation)

        # Run the original level routine, including storage and metadata checks.
        # Only its protected-column read batch is larger for this private L2.
        snapshot._validate_corpus_partition = check
        try:
            snapshot._validate_levels(metadata)
        finally:
            del snapshot._validate_corpus_partition

    def rehearse(log, readers, ranges, logical, exact, fuzzy, marks, decisions, frozen, staged):
        # Generate the exact ordinary diagnostic and retain it as the only registered result.
        result = original(log, readers, ranges, logical, exact, fuzzy, marks, decisions, frozen, staged)
        run = log.run
        if (
            run.config["evaluation"]["mode"] != "diagnostic"
            or not result["diagnostic_only"]
            or any(v.get("pending") for v in result["counts"].values())
            or result["physical_l1"] != ZERO
            or staged
        ):
            raise ContractError("Private L2 rehearsal requires complete non-publishable diagnostic decisions")
        clock = time.monotonic()
        timings = {}
        intervals = {}
        work = Path(os.environ["DF_RUN"])
        out = Path(os.environ["CURATOR_F_L2_OUT"])
        local = work / "l2-private-staging"
        local.mkdir(mode=0o700)
        seals = {k: v["manifest_sha256"] for k, v in frozen.items()}
        params = dict(
            contract=log.settings["contract"],
            evidence=decisions.to_dict(),
            eval_seals=seals,
            logical=[ref.to_dict() for ref in logical],
            physical_l1=result["physical_l1"],
        )
        selections = [ArtifactRef(**run.store.verify(ref)["metadata"]["proof"]["selection"]) for ref in logical]
        selection_inputs = [ArtifactRef(**run.store.verify(ref)["inputs"][0]) for ref in selections]
        parents = tuple(
            dict.fromkeys(
                [
                    decisions,
                    *logical,
                    *selections,
                    *ranges,
                    *selection_inputs,
                    exact,
                    *fuzzy,
                    *marks,
                    *(reader.ref for reader in readers.values()),
                ]
            )
        )
        run_id = run.run_id
        app = Application(
            run_id,
            new_id("application"),
            new_id("artifact"),
            "stream:l2_rehearsal",
            params,
            parents,
            digest(params),
            "unregistered-private-rehearsal",
        )
        snapshot = Snapshot(run.store, app, new_id("attempt"), local)
        meta = dict(
            level="L2",
            **level_requirements("L2"),
            representation="text",
            level_schema_version=LEVEL_SCHEMA_VERSION,
            publication_schema_version=PUBLICATION_SCHEMA_VERSION,
            logical_contract=log.settings["contract"],
            df_view=run.config.get("df_view", "D0"),
            execution_mode="nemo_streaming",
            primary_domain_contract="single-v2",
            physical_l1=result["physical_l1"],
            logical_sources=params["logical"],
            eval_seals=seals,
            evaluation_manifest_sha256=digest(seals),
            dedup_comparison_pool_artifact_id=exact.artifact_id,
            dedup_result_artifact_id=decisions.artifact_id,
            dedup_evidence_artifact_id=decisions.artifact_id,
            decontamination_evidence_artifact_id=decisions.artifact_id,
            mark_artifacts=[r.to_dict() for r in marks],
            diagnostic_only=True,
            eligible_for_training=False,
        )

        def timed(name, fn, *args, **kw):
            start = time.monotonic()
            print("L2 REHEARSAL START", name, flush=True)
            value = fn(*args, **kw)
            end = time.monotonic()
            timings[name] = end - start
            intervals[name] = [start - clock, end - clock]
            print("L2 REHEARSAL DONE", name, timings[name], flush=True)
            return value

        workers = min(11, max(1, len(os.sched_getaffinity(0)) - 1))
        with (
            PipelinedCopy(local, out, workers=4) as transfer,
            ProcessPoolExecutor(max_workers=workers, mp_context=mp.get_context("spawn"), initializer=_init) as pool,
        ):
            labels = LabelPipeline(snapshot, meta, pool, transfer, workers)
            timed(
                "write_parquet_lineage_decisions",
                parallel_write,
                log,
                snapshot,
                readers,
                ranges,
                logical,
                decisions,
                staged,
                pool=pool,
                workers=workers,
                adopted=labels.submit,
            )
            timed("validate_levels", validate_levels, snapshot, meta)
            receipts = timed("write_labels_tail", labels.finish)
            inventory = timed("fsync_inventory", parallel_inventory, snapshot, meta, receipts=receipts)
            # Both checks consume completed private files, sharing one bounded process pool.
            # The final copy commit can occur only after both original checks pass.
            with ThreadPoolExecutor(max_workers=2) as audits:
                payload = audits.submit(
                    timed,
                    "payload_audit",
                    publication._validate_payload,
                    snapshot,
                    meta,
                    run.config,
                    expected_mark_status="partial",
                    body_audit=partial(parallel_body_audit, pool=pool),
                )
                independent = audits.submit(
                    timed,
                    "independent_file_and_label_audit",
                    parallel_label_audit,
                    snapshot,
                    meta,
                    inventory,
                    pool=pool,
                )
                payload.result()
                independent.result()
            copy_start = time.monotonic()

            def build_receipt(inventory_sha256):
                end = time.monotonic()
                timings["verified_shared_copy_tail"] = end - copy_start
                intervals["verified_shared_copy_tail"] = [copy_start - clock, end - clock]
                return dict(
                    audits_overlap=True,
                    status="diagnostic_l2_payload_audited",
                    formal_l2_satisfied=False,
                    eligible_for_training=False,
                    evaluation_status="partial",
                    timings=timings,
                    intervals=intervals,
                    copy_wave_service_s=transfer.wall_total,
                    total_s=end - clock,
                    counts=snapshot.counts,
                    bytes=sum(x["bytes"] for x in inventory),
                    files=len(inventory),
                    payload=str(out),
                    input_refs=[p.to_dict() for p in parents],
                    metadata=meta,
                    inventory_sha256=inventory_sha256,
                    compressed_cache={
                        k: v
                        for k, v in log.counters.items()
                        if any(
                            tag in k for tag in ("l2_body_cache", "l2_parallel", "l2_arrow", "l2_json", "l2_replayed")
                        )
                    },
                    clean_cached_frames=len(getattr(log, "l2_clean_pins", {})),
                )

            receipt = transfer.finish(inventory, build_receipt)
        with (work / "l2-rehearsal.json").open("xb") as f:
            f.write(canonical_json(receipt) + b"\n")
            f.flush()
            os.fsync(f.fileno())
        print("L2 REHEARSAL COMPLETED", receipt["total_s"], snapshot.counts, flush=True)
        return result

    publication.publish = rehearse
