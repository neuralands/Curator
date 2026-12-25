# SPDX-License-Identifier: Apache-2.0
"""Run bounded native dedup work on the existing device queue, preserving global membership."""

from __future__ import annotations

import os
import time
import uuid
from copy import copy
from functools import partial
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ContractError, file_sha256


def enabled(log):
    config = log.run.config
    return (
        os.environ.get("CURATOR_P0_RESIDENT_DEDUP") == "1"
        and config.get("pipeline_mode") == "product"
        and config["evaluation"]["mode"] == "diagnostic"
        and config["automation"]["cache_mode"] == "off"
        and not log.run.resuming
        and log.settings["audit_mode"] != "off"
    )


def window(log, tasks, operator, expansion):
    """Conservative per-device working set bound, independent of total corpus size."""
    if not enabled(log):
        return None
    opts = log.settings
    cap = min(4 << 30, opts["ready_bytes"] * 4, opts["host_budget_bytes"] // max(4, 4 * opts["gpu_workers"]))
    files = [str(p) for task in tasks for p in task.data]
    if (
        not files
        or len(files) != len(set(files))
        or len(files) > 4096
        or sum(len(name.encode()) for name in files) > 1 << 20
    ):
        return None
    rows = decoded = 0
    for name in files:
        path = Path(name)
        if path.is_symlink() or not path.resolve().is_relative_to(log.temp.resolve()):
            raise ContractError("Resident dedup input escaped the run scratch")
        with pq.ParquetFile(path) as parquet:
            rows += parquet.metadata.num_rows
            decoded += sum(parquet.metadata.row_group(i).total_byte_size for i in range(parquet.num_row_groups))
        if 8 * (decoded + rows * expansion) > cap:
            log.event(
                "p0_resident_fallback",
                operator=operator,
                reason="working_set",
                rows=rows,
                cap=cap,
                decoded_bytes=decoded,
            )
            return None
    if not rows:
        return None
    return dict(files=files, rows=rows, budget=cap, estimate=8 * (decoded + rows * expansion))


def _admit(o):
    import cupy as cp

    free, _ = cp.cuda.runtime.memGetInfo()
    return o["estimate"] <= o["budget"] and o["estimate"] <= free // 2


def _receipt(path, status, **fields):
    if status == "ok":
        fields.update(rows=pq.read_metadata(path).num_rows, sha256=file_sha256(path))
    else:
        fields.update(rows=0, sha256="")
    return {"receipt": pa.Table.from_pylist([dict(status=status, **fields)])}


def exact_operator(o):
    """The original NeMo precomputed-hash projection and deterministic removal methods."""
    import cudf
    from nemo_curator.stages.deduplication.exact.identification import ExactDuplicateIdentification

    output = Path(o["output"])
    if not _admit(o):
        return _receipt(output, "capacity")
    keys = cudf.read_parquet(o["files"], columns=["numeric_id", "md5"])
    if len(keys) != o["rows"] or keys["numeric_id"].isna().any() or int(keys["numeric_id"].nunique()) != len(keys):
        raise ContractError("Resident Exact input coverage differs")
    stage = ExactDuplicateIdentification(
        text_field="text",
        output_path=str(output.parent / "work"),
        assign_id=False,
        id_field="numeric_id",
        precomputed_hash_field="md5",
        order_fields=["numeric_id"],
    )
    removed = stage._get_removal_ids(stage.hash_frame(keys))
    pq.write_table(removed.to_arrow().replace_schema_metadata(None), output, compression="zstd")
    return _receipt(output, "ok")


def lsh_operator(o):
    """One complete native band window without an all-device shuffle reservation."""
    from types import SimpleNamespace

    import cudf
    from nemo_curator.stages.deduplication.fuzzy.lsh.lsh import LSHActor
    from nemo_curator.stages.deduplication.fuzzy.utils import CURATOR_LSH_BUCKET_FIELD

    path = Path(o["output"])
    if not _admit(o):
        return _receipt(path, "capacity")
    id_field, signature = o["id"], o["minhash"]
    actor = SimpleNamespace(
        num_bands=o["bands"],
        minhashes_per_band=o["width"],
        id_field=id_field,
        minhash_field=signature,
        _generate_band_ranges=LSHActor._generate_band_ranges,
    )
    data = cudf.read_parquet(o["files"], columns=[id_field, signature])
    if len(data) != o["rows"] or data[id_field].isna().any() or int(data[id_field].nunique()) != len(data):
        raise ContractError("Resident LSH signature coverage differs")
    first, stop = o["span"]
    flat = LSHActor.minhash_to_bands(actor, data, (first, stop)).sort_values([CURATOR_LSH_BUCKET_FIELD, id_field])
    if len(flat) != len(data) * (stop - first):
        raise ContractError("Resident LSH bucket coverage differs")
    pq.write_table(flat.to_arrow().select(list(flat.columns)).replace_schema_metadata(None), path, compression="zstd")
    return _receipt(path, "ok")


def cc_operator(o):
    """Use the same cuGraph WCC and original NeMo read/dedup/write on a single device."""
    from nemo_curator.stages.deduplication.fuzzy.connected_components import ConnectedComponentsStage
    from nemo_curator.tasks import FileGroupTask
    from pylibcugraph import GraphProperties, ResourceHandle, SGGraph, weakly_connected_components

    output = Path(o["output"])
    if not _admit(o):
        return _receipt(output, "capacity")

    class ResidentConnectedComponents(ConnectedComponentsStage):
        def weakly_connected_components(self, df, src_col, dst_col):
            handle = ResourceHandle()
            graph = SGGraph(
                resource_handle=handle,
                graph_properties=GraphProperties(is_multigraph=False, is_symmetric=True),
                src_or_offset_array=df[src_col],
                dst_or_index_array=df[dst_col],
                weight_array=None,
                store_transposed=False,
                renumber=True,
                do_expensive_check=False,
                drop_multi_edges=True,
                symmetrize=True,
            )
            return weakly_connected_components(
                resource_handle=handle,
                graph=graph,
                offsets=None,
                indices=None,
                weights=None,
                labels=None,
                do_expensive_check=False,
            )

    stage = ResidentConnectedComponents(output_path=str(output.parent / "work"))
    task = FileGroupTask(dataset_name="resident_cc", data=o["files"])
    task._set_task_id("resident_cc", 0)
    (result,) = stage.process_batch([task])
    (path,) = result.data
    Path(path).rename(output)
    return _receipt(output, "ok")


def execute_operator(operator, options):
    import cupy as cp

    path = Path(options["output"])
    try:
        return {"resident_exact": exact_operator, "resident_lsh": lsh_operator, "resident_cc": cc_operator}[operator](
            options
        )
    except (cp.cuda.memory.OutOfMemoryError, MemoryError):
        # The original distributed stage remains available for a working set
        # larger than the conservative resident estimate. Partial files are not exposed.
        path.unlink(missing_ok=True)
        cp.get_default_memory_pool().free_all_blocks()
        return _receipt(path, "capacity")


def run(log, operator, jobs):
    """Submit independent file windows to the ordinary per-device queue and verify receipts."""
    from curator_pretrain.streaming.candidates import unpack

    started = time.monotonic()
    receipts = {}
    return_bytes = min(1 << 20, log.candidate_devices.result_limit // log.settings["gpu_workers"])
    if return_bytes < 8192:
        log.event("p0_resident_fallback", operator=operator, reason="return_budget")
        return False

    def requests():
        for index, options in enumerate(jobs):
            request = pa.table({"batch": [uuid.uuid4().hex]})
            spec = dict(
                scratch=str(log.temp),
                serial=uuid.uuid4().hex,
                options=options,
                _origin=["global", str(index), operator],
                partition_return_bytes=return_bytes,
            )
            yield request, spec, index

    for request, index, response in log.candidate_devices.map_batches("trial_" + operator, requests()):
        if len(response) != 1 or not response["batch"].equals(request["batch"]):
            raise ContractError("Resident dedup response identity differs")
        table = unpack(response["receipt"][0].as_py())
        if len(table) != 1:
            raise ContractError("Missing resident dedup receipt")
        row = table.to_pylist()[0]
        path = Path(jobs[index]["output"])
        if row["status"] == "ok":
            if (
                path.is_symlink()
                or not path.is_file()
                or pq.read_metadata(path).num_rows != row["rows"]
                or file_sha256(path) != row["sha256"]
            ):
                raise ContractError("Resident dedup output failed receipt verification")
        elif row["status"] != "capacity":
            raise ContractError("Unknown resident dedup status")
        receipts[index] = row
    if len(receipts) != len(jobs):
        raise ContractError("Incomplete resident dedup response coverage")
    if any(row["status"] != "ok" for row in receipts.values()):
        for job in jobs:
            Path(job["output"]).unlink(missing_ok=True)
        log.event("p0_resident_fallback", operator=operator, reason="device_capacity")
        return False
    log.event(
        "p0_resident_dedup",
        operator=operator,
        requests=len(jobs),
        input_rows=jobs[0]["rows"],
        output_rows=sum(r["rows"] for r in receipts.values()),
        estimate=jobs[0]["estimate"],
        elapsed_s=time.monotonic() - started,
    )
    return True


def exact(log, scratch, tasks):
    plan = window(log, tasks, "exact", 48)
    if plan is None:
        return None
    folder = scratch / ("resident-exact-" + uuid.uuid4().hex)
    folder.mkdir()
    output = folder / "removed.parquet"
    return [str(output)] if run(log, "resident_exact", [dict(plan, output=str(output))]) else None


def lsh(log, stage, folder, signatures):
    from nemo_curator.tasks import FileGroupTask

    spans = list(stage.get_band_iterations())
    plan = window(log, signatures, "lsh", 72 * max(b - a for a, b in spans))
    if plan is None:
        return None
    directories = [folder / ("resident-band-" + str(i)) for i in range(len(spans))]
    for directory in directories:
        directory.mkdir()
    outputs = [str(directory / "buckets.parquet") for directory in directories]
    jobs = [
        dict(
            plan,
            output=output,
            span=span,
            id=stage.id_field,
            minhash=stage.minhash_field,
            bands=stage.num_bands,
            width=stage.minhashes_per_band,
        )
        for span, output in zip(spans, outputs, strict=True)
    ]
    if not run(log, "resident_lsh", jobs):
        return None
    stage.output_paths = list(map(str, directories))
    tasks = []
    for i, path in enumerate(outputs):
        _, stop = spans[i]
        if pq.read_metadata(path).num_rows != plan["rows"] * (stop - spans[i][0]):
            raise ContractError("Resident LSH band row count changed")
        task = FileGroupTask(dataset_name="resident_lsh", data=[path], _metadata={"storage_options": None})
        task._set_task_id("resident_lsh", i)
        tasks.append(task)
    return tasks


def components(log, folder, edges):
    from nemo_curator.tasks import FileGroupTask

    plan = window(log, edges, "cc", 80)
    if plan is None:
        return None
    root = folder / ("resident-cc-" + uuid.uuid4().hex)
    root.mkdir()
    output = root / "components.parquet"
    if not run(log, "resident_cc", [dict(plan, output=str(output))]):
        return None
    task = FileGroupTask(
        dataset_name="resident_cc",
        data=[str(output)],
        _metadata={"storage_options": None, "num_vertices": pq.read_metadata(output).num_rows},
    )
    return [task]


def _one_band(span):
    return iter((span,))


def native_lsh(log, stage, signatures, run_stage):
    """Large distributed LSH can yield its group lease between complete band iterations."""
    if not enabled(log) or os.environ.get("CURATOR_P0_LSH_BAND_LEASES") != "1":
        return run_stage("lsh", stage, signatures)
    results = []
    for i, (span, path) in enumerate(zip(stage.get_band_iterations(), stage.output_paths, strict=True)):
        shard = copy(stage)
        shard.actor_kwargs = dict(stage.actor_kwargs)
        shard.output_paths = [path]
        shard.get_band_iterations = partial(_one_band, span)
        results.extend(run_stage("lsh_band_" + str(i), shard, signatures))
    return results
