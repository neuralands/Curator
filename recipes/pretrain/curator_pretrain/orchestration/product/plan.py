# SPDX-License-Identifier: Apache-2.0
"""The entire protected population has a single comparison space."""

from __future__ import annotations

from typing import TYPE_CHECKING, TypeVar

from curator_pretrain.streaming.graph import execute as launch
from curator_pretrain.streaming.occurrences import OccurrenceEngine

from .acceptance import require_release

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable, Coroutine
    from contextlib import ExitStack
    from pathlib import Path

    from curator_pretrain.core.contracts import ArtifactRef
    from curator_pretrain.orchestration.pipeline import MainPipeline
    from curator_pretrain.streaming.source import Source

T = TypeVar("T")


class Product(OccurrenceEngine):
    def __init__(self, pipeline: MainPipeline, stack: ExitStack) -> None:
        self.private = private = getattr(pipeline, "private_export", None)
        if private is not None:
            from curator_pretrain.core.contracts import ContractError
            from curator_pretrain.infra.product_diagnostic.fragment_cache import PrivateLedger

            config = pipeline.config
            if (
                pipeline.resuming
                or config["evaluation"]["mode"] != "diagnostic"
                or config["automation"]["cache_mode"] != "off"
                or config.get("release_approval")
                or config["streaming"]["gpu_workers"] != 1
            ):
                msg = "Private exporter requires a fresh single-GPU diagnostic"
                raise ContractError(msg)
            self.ledger_type = PrivateLedger
        super().__init__(pipeline, stack)
        plan = self.log.schedule_plan
        if private is not None:
            from curator_pretrain.infra.product_diagnostic.late_cpu import install
            from curator_pretrain.infra.product_diagnostic.material_labels import MaterialPool
            from curator_pretrain.infra.product_diagnostic.rehearsal import rehearse

            self.private_publisher = rehearse
            install(self.log)
            if (late := getattr(self.log, "private_late_cpu", None)) is not None:
                pipeline.private_parent_checks = late.parent_checks
                stack.callback(delattr, pipeline, "private_parent_checks")
            if plan.check_workers > 1:
                pipeline.private_material_pool = MaterialPool(plan.check_workers)
                stack.callback(delattr, pipeline, "private_material_pool")
                stack.callback(pipeline.private_material_pool.close)
        if plan.feed_workers:
            from curator_pretrain.infra.product_diagnostic.feed import FeedSession

            self.feed_session = FeedSession(self)

    async def read(self, reader: Source) -> list[Path]:
        if self.feed_session is None:
            return await super().read(reader)
        return await self.feed_session.read(reader, super().read)

    async def prepare(self, sid: str) -> list[Path]:
        if self.feed_session is None or sid not in self.feed_session.remaining:
            return await super().prepare(sid)
        try:
            return await super().prepare(sid)
        except BaseException as error:
            self.feed_session.abort(error)
            raise
        finally:
            self.feed_session.done(sid)

    def _observe(self, branch: str, operation: Coroutine[object, object, T]) -> Coroutine[object, object, T]:
        return self.private.timed(branch, operation) if self.private is not None else operation

    async def mark(self, scope: tuple[str, ...], handoff: Callable, exact: ArtifactRef | None = None) -> ArtifactRef:
        return await self._observe("D", super().mark(scope, handoff, exact))

    def branches(self, domains: list[str]) -> tuple[asyncio.Task, dict[str, asyncio.Task]]:
        exact = self.schedule(self._observe("E", self.exact()))
        fuzzy = self.schedule(self._observe("F", self.candidates(domains, "global")))
        return exact, dict.fromkeys(domains, fuzzy)

    async def run(self) -> dict:
        require_release(self.pipeline.config)
        return await self._observe("graph", self.run_protected(self.branches))


def execute(pipeline: MainPipeline) -> dict:
    return launch(pipeline, Product)
