# SPDX-License-Identifier: Apache-2.0
"""Read frozen comparison members without admitting them as candidates or deriving DF from L2."""
from __future__ import annotations

from itertools import groupby

import pyarrow.compute as pc
import pyarrow.parquet as pq

from curator_pretrain.core.contracts import ArtifactRef, ContractError, canonical_label
from curator_pretrain.registry.l0_annotations import routes
from curator_pretrain.stages.s02_curation.decontamination import normalized_df_inputs
from curator_pretrain.stages.s02_curation.dedup import content_id
from curator_pretrain.streaming.material import directory
from curator_pretrain.streaming.source import Source, encode


class History(Source):
    def __init__(self, log, sid, parent, baseline, cache):
        self.sid, self.ref, self.log, self.cache = sid, parent, log, cache
        self.base = baseline
        self.source = {"source_id": sid}
        self.frames = {}
        self.range_blocks, self.range_domains = {}, {}
        self.routes = set()
        self.spans = []
        meta = log.run.store.verify(baseline)["metadata"]
        self.logical_replay = None
        if meta.get("material") == "baseline_source":
            proof = meta["proof"]
            raw = ArtifactRef(**proof["raw"])
            cfg = log.run.store.run_info(log.run.store.verify(parent)["pipeline_run_id"])["config"]
            candidate = next((s for s in cfg["sources"] if s["source_id"] == sid), None)
            if not candidate or proof["source"] != sid or proof["view"] != "baseline":
                raise ContractError(f"Missing frozen raw source for {sid}")
            # Re-key only the in-memory lookup. Keep the original recipe hashes and frozen config.
            recipes = candidate["record_recipes"]
            lookup = {canonical_label(name): binding for name, binding in recipes.items()}
            if len(lookup) != len(recipes):
                raise ContractError(f"Ambiguous historical domain recipes for {sid}")
            replay = Source(log, {**candidate, "record_recipes": lookup}, raw, cache, frozen=cfg)
            if replay.layout != proof["layout"]:
                raise ContractError(f"Historical DF layout changed for {sid}")
            owner, = log.run.store.verify(baseline)["inputs"]
            block_ref = ArtifactRef(**owner)
            inventory = log.run.store.verify(block_ref)
            if (inventory["metadata"].get("material") not in {"ranges", "baseline_ranges"} or inventory["inputs"] != [raw.to_dict()]
                    or inventory["metadata"]["proof"]["source"] != sid):
                raise ContractError(f"Invalid input ranges for {sid}")
            with pq.ParquetFile(directory(log.run, block_ref) / "intervals.parquet") as ranges:
                for batch in ranges.iter_batches(columns=["task", "start", "records", "content_block"]):
                    for row in batch.to_pylist():
                        replay.frames[row["content_block"]] = (row["task"], row["start"], row["records"])
            self.logical_replay = replay
            meta = {"layout": replay.layout, "source_snapshot_id": replay.raw["source_snapshot_id"]}
        self.layout = dict(meta.get("normalization_layout") or meta.get("layout") or {})
        if not self.layout.get("partitions"):
            raise ContractError(f"Missing frozen logical partition count for {sid}")
        # Both inputs are historical survivors. Do not run source deletion a second time.
        self.layout["dedup_mode"] = "none"
        self.raw = {"source_snapshot_id": meta["source_snapshot_id"]}
        priority = log.run.config["dedup"].get("source_priority", [])
        self.priority = priority.index(sid) if sid in priority else len(priority)

    def record(self, row, md5, key, pos):
        value = super().record(row, md5, key, pos)
        value["role"] = "reference"
        return value

    def transform(self, span, original):
        if span[0] == "baseline":
            return [], original, []
        return original, [], []

    def _batches(self, spans):
        # Spans are collected in file/group/offset order by bind_history. Decode prior
        # offsets only once per group, even if the source is interleaved with others.
        for (kind, file, group), entries in groupby(spans, key=lambda span: span[:3]):
            with pq.ParquetFile(file) as parquet:
                batches = enumerate(parquet.iter_batches(batch_size=self.log.settings["max_rows"],
                                    row_groups=[group], use_threads=False))
                previous = -1
                for span in entries:
                    offset, count = span[3:]
                    if offset <= previous:
                        raise ContractError(f"Repeated or unordered historical span: {self.sid}/{span}")
                    with self.log.access("history_decode"):
                        batch = next((b for i, b in batches if i == offset), None)
                    if batch is None:
                        raise ContractError(f"Historical data ended before {self.sid}/{span}")
                    selected = batch.filter(pc.equal(batch.column(batch.schema.get_field_index("trace_source_id")), self.sid))
                    if len(selected) != count:
                        raise ContractError(f"Historical span changed population: {self.sid}/{span}")
                    rows = selected.to_pylist()
                    if kind == "clean":
                        for row in rows:
                            # Match bind_history's route on the comparison view, never rewrite the snapshot.
                            domain = canonical_label(row["processing_domain"])
                            if routes(row["primary_domain"]) != [domain]:
                                raise ContractError(f"Historical primary route mismatch for {self.sid}")
                            row["processing_domain"] = domain
                            row["primary_domain"] = [domain]
                    previous = offset
                    del selected, batch
                    yield span, rows

    def recover(self, key):
        if self.logical_replay is not None and key in self.logical_replay.frames:
            return self.logical_replay.recover(key)

        def replay():
            span, rows = next(self._batches([self.frames[key]]))
            return encode([rows, []] if span[0] == "clean" else [[], rows])
        return self.cache.get(key, replay)

    def fragments(self, devices, policies):
        if not self.spans:
            yield self.stage(("clean", "", 0, 0, 0), [], devices, policies)
            return
        for span, rows in self._batches(self.spans):
            for row in rows:
                if row["trace_source_snapshot_id"] != self.raw["source_snapshot_id"] or content_id(row["text"]) != row["id"]:
                    raise ContractError(f"Historical provenance conflict for {self.sid}")
            yield self.stage(span, rows, devices, policies)


def bind_history(log, refs, cache):
    readers, store = {}, log.run.store
    for ref in refs:
        # Require a pre-existing independently sealed baseline. No compatibility builder is passed.
        meta = store.verify(ref)["metadata"]
        view=log.run.config.get("df_view","D0")
        if meta.get("df_view","D0")!=view:
            raise ContractError("Frozen DF view differs. Rebuild contributions under one approved policy.")
        if meta.get("logical_contract"):
            allowed = {}
            for item in meta["mark_artifacts"]:
                mark = store.verify(ArtifactRef(**item))
                for sid, receipt in mark["metadata"]["proof"]["source_df"].items():
                    source_df = store.verify(ArtifactRef(**receipt))
                    if receipt not in mark["inputs"] or source_df["metadata"]["material"] != "source_df":
                        raise ContractError("Detached historical DF contribution")
                    _, baseline = source_df["inputs"]
                    frozen = ArtifactRef(**baseline)
                    if allowed.setdefault(sid, frozen) != frozen:
                        raise ContractError(f"Contradictory DF sources for {sid}")
            physical_baselines = []
        else:
            physical_baselines = normalized_df_inputs(store, ref)
            allowed = {store.verify(b)["metadata"]["source_id"]: b for b in physical_baselines}
        # An all-excluded source still participates in DF. Only candidates originating in this snapshot
        # are bound here, never transitively promote the entire older comparison pool.
        if meta.get("logical_contract"):
            direct = set()
            for item in meta["logical_sources"]:
                source_info = store.verify(ArtifactRef(**item))["metadata"]["proof"]
                if store.verify(ArtifactRef(**source_info["raw"]))["metadata"]["level"] == "L0":
                    direct.add(source_info["source"])
        else:
            direct = set(allowed)
        if not direct or direct - allowed.keys():
            raise ContractError("Comparison member has no identifiable DF origin")
        for sid in sorted(direct):
            if sid in readers:
                raise ContractError("Multiple reference snapshots for one source")
            readers[sid] = History(log, sid, ref, allowed[sid], cache)
        for kind, members in (("clean", [ref]), ("baseline", physical_baselines)):
            for parent in members:
                for path in sorted((store.root / parent.relative_path / "data").glob("*.parquet")):
                    with pq.ParquetFile(path) as parquet:
                        for group in range(parquet.num_row_groups):
                            columns = ["trace_source_id", "primary_domain"] if kind == "clean" else ["trace_source_id"]
                            for offset, batch in enumerate(parquet.iter_batches(
                                batch_size=log.settings["max_rows"], row_groups=[group], columns=columns, use_threads=False
                            )):
                                counts = {}
                                for row in batch.to_pylist():
                                    sid = row["trace_source_id"]
                                    if kind == "clean":
                                        if sid not in direct:
                                            raise ContractError(f"Missing sealed comparison baseline for {sid}")
                                        if readers[sid].ref != ref:
                                            raise ContractError("Multiple reference snapshots for one source")
                                        readers[sid].routes.update(routes(row["primary_domain"]))
                                    counts[sid] = counts.get(sid, 0) + 1
                                for sid, count in counts.items():
                                    if sid in readers and readers[sid].ref == ref:
                                        readers[sid].spans.append((kind, str(path), group, offset, count))
    return readers
