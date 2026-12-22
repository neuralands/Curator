# SPDX-License-Identifier: Apache-2.0
"""Task factories for the cleaned occurrence contract."""

from curator_pretrain.infra.product_projection import verification_readers
from .graph import Engine
from .rank import membership
from .fuzzy import domain_fuzzy, sign_source
from curator_pretrain.core.contracts import ContractError


class OccurrenceEngine(Engine):
    async def logical_input(self, sid):
        (projection,) = await self.dependency("membership:" + sid, self.projections[sid])
        return await self.call("reduce", membership, self.log, self.readers[sid], projection)

    async def candidates(self, domains, scope):
        async def collect(sid, domain):
            (parent,) = await self.dependency(f"input:{sid}:{domain}", self.logical[sid])
            fragments = await self.dependency(f"signatures:{sid}:{domain}", *self.signatures[sid, domain])
            ready = await self.call(
                "sign", sign_source, self.log, self.readers[sid], self.scoped[domain], domain, parent, fragments
            )
            return parent, ready

        if not domains:
            raise ContractError("Missing comparison domains")
        tasks = [self.schedule(collect(sid, d)) for sid in self.logical for d in sorted(self.routes[sid])]
        pairs = await self.dependency("candidate_space:" + scope, *tasks)
        await self.pause("fuzzy")
        readers = self.readers
        # Substring stages consume full records after directional verification.
        if scope == "global" and self.cache.verification_fields is not None and not any(
            plan.components.get("substring") for plan in self.scoped.values()
        ):
            readers = verification_readers(readers)
        return await self.call(
            "reduce",
            domain_fuzzy,
            self.log,
            self.devices,
            readers,
            self.scoped[domains[0]],
            scope,
            [p for p, _ in pairs],
            [s for _, s in pairs],
            scopes=self.scoped,
        )
