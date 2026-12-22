# SPDX-License-Identifier: Apache-2.0
"""The entire protected population has a single comparison space."""

from curator_pretrain.infra.product_projection import configure as configure_projections
from curator_pretrain.streaming.graph import execute as launch
from curator_pretrain.streaming.occurrences import OccurrenceEngine
from .acceptance import require_release


class Product(OccurrenceEngine):
    def branches(self, domains):
        exact = self.schedule(self.exact())
        fuzzy = self.schedule(self.candidates(domains, "global"))
        return exact, dict.fromkeys(domains, fuzzy)

    async def run(self):
        require_release(self.pipeline.config)
        configure_projections(self.cache)
        return await self.run_protected(self.branches)


def execute(pipeline):
    return launch(pipeline, Product)
