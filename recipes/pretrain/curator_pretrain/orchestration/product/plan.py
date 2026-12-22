# SPDX-License-Identifier: Apache-2.0
"""The entire protected population has a single comparison space."""

from __future__ import annotations

from typing import TYPE_CHECKING

from curator_pretrain.infra.product_feed import open_feed
from curator_pretrain.infra.product_projection import configure as configure_projections
from curator_pretrain.streaming.graph import execute as launch
from curator_pretrain.streaming.occurrences import OccurrenceEngine
from .acceptance import require_release


if TYPE_CHECKING:
    from pathlib import Path

    from curator_pretrain.streaming.source import Source


class Product(OccurrenceEngine):
    def branches(self, domains):
        exact = self.schedule(self.exact())
        fuzzy = self.schedule(self.candidates(domains, "global"))
        return exact, dict.fromkeys(domains, fuzzy)

    async def read(self, reader: Source) -> list[Path]:
        if self.direct_feed is not None and self.direct_feed.accepts(reader):
            return await self.direct_feed.read(self, reader)
        return await super().read(reader)

    async def prepare(self, sid: str) -> list[Path]:
        try:
            return await super().prepare(sid)
        finally:
            if self.direct_feed is not None:
                self.direct_feed.finished(sid, self.openings)

    async def run(self):
        require_release(self.pipeline.config)
        configure_projections(self.cache)
        self.direct_feed = open_feed(self)
        return await self.run_protected(self.branches)


def execute(pipeline):
    return launch(pipeline, Product)
