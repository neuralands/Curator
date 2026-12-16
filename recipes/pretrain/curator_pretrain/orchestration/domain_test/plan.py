# SPDX-License-Identifier: Apache-2.0
"""A single-domain, two-branch diagnostic. No Pool, Index, Bloom, DF, Mark or publication."""

import asyncio
from curator_pretrain.streaming.graph import execute as launch
from curator_pretrain.streaming.forks import Prefix
from curator_pretrain.streaming.occurrences import OccurrenceEngine
from .acceptance import report


class DomainTest(OccurrenceEngine):
    async def run(self):
        self.until = "dedup"
        domain = self.pipeline.config["test_domain"]
        sources, fixed, size = await self.call("admission", self._candidates)
        self.log.count(candidate_input_bytes=size, candidate_sources=len(sources))
        self.routes = {s["source_id"]: [domain] for s in sources}
        self.openings = {}
        self.checkpoints = []
        self.ranges, self.projections, self.logical = {}, {}, {}
        seals = []
        for src in sources:
            sid = src["source_id"]
            self.openings[sid] = self.schedule(self.open_source(src, fixed.get(sid)))
            self.assigned[sid, "clean"] = {}
            self.assigned[sid, "baseline"] = {}
            self.cursors[sid, "clean"] = Prefix(self.log, sid, "clean")
            self.signatures[sid, domain] = []
            self.feed[sid, domain] = asyncio.Queue()
            task = self.schedule(self.prepare(sid))
            self.ranges[sid] = self.schedule(self.inventory(sid, task, "clean"))
            self.projections[sid] = self.schedule(self.inventory(sid, task, "probe"))
            self.logical[sid] = self.schedule(self.logical_input(sid))
            seals.append(self.schedule(self.seal(self.logical[sid])))
        await self.call("history", self.dependencies.compile, self.routes, [domain], {})
        exact, fuzzy = await asyncio.gather(
            self.schedule(self.exact()), self.schedule(self.candidates([domain], domain))
        )
        parents = await asyncio.gather(*seals)
        await asyncio.gather(*self.checkpoints)
        await self.call("writer", self.log.flush_audit)
        await self.call("commit", self.log.registrations.barrier)
        return await self.call(
            "writer",
            report,
            self.log,
            self.readers,
            [t.result() for t in self.ranges.values()],
            [t.result() for t in self.logical.values()],
            parents,
            exact,
            fuzzy,
        )


def execute(pipeline):
    return launch(pipeline, DomainTest)
