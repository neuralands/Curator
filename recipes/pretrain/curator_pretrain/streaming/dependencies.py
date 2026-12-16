# SPDX-License-Identifier: Apache-2.0
"""Dependency proofs and live ownership of the resources managed by the streaming engine."""
from __future__ import annotations

import asyncio
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager, contextmanager
import threading
from statistics import quantiles

from curator_pretrain.core.contracts import ContractError


class Dependencies:
    def __init__(self, log):
        self.log = log
        self.parents = defaultdict(set)
        self.owners = defaultdict(set)
        self.blocked = {}
        self.samples = defaultdict(lambda: deque(maxlen=2048))
        self.logical = []
        self.monitor = threading.RLock()
        self.sync_holders = defaultdict(set)
        self.sync_wait = {}

    @contextmanager
    def blocking(self, resource, operation, *, gate=None, producers=()):
        """Track blocking waits on the driver, including future owners and synchronous credits."""
        thread = threading.current_thread().name
        start = time.monotonic()
        with self.monitor:
            owners = set(producers or self.sync_holders.get(resource, ()))
            self.sync_wait[thread] = (resource, start, operation, owners)
            def path(node, chain):
                if node in chain:
                    return chain + (node,)
                item = self.sync_wait.get(node)
                if not item:
                    return None
                children = item[3]
                branches = [path(child, chain+(node,)) for child in children]
                return branches[0] if branches and all(branches) else None
            cycle = path(thread, ())
            if cycle:
                self.sync_wait.pop(thread, None)
                self.log.event("deadlock", resource=resource, chain=cycle)
                raise ContractError(f"Thread dependency cycle {cycle}")
        self.log.event("wait_start", waiter=thread, resource=resource, holders=sorted(owners),
                       operation=operation, started_at=start, cancellable=False)
        acquired = False
        try:
            if gate is not None:
                gate.acquire()
                acquired = True
                with self.monitor:
                    self.sync_wait.pop(thread, None)
                    self.sync_holders[resource].add(thread)
                self.log.event("wait_end", waiter=thread, resource=resource, operation=operation,
                               reason="admitted", wait_s=time.monotonic()-start)
            yield
        finally:
            with self.monitor:
                self.sync_wait.pop(thread, None)
                if acquired:
                    self.sync_holders[resource].discard(thread)
                    gate.release()
            self.log.event("slot_returned" if acquired else "wait_end", waiter=thread, resource=resource,
                           operation=operation, reason="released", elapsed_s=time.monotonic()-start)

    def edge(self, node, parent, kind="input"):
        self.log.event("dependency_edge", consumer=node, parent=parent, edge=kind)
        if kind in {"input", "optional", "publication", "if_source_exact"}:
            self.logical.append({"node": node, "parent": parent, "type": kind})
        if kind == "input":
            self.parents[node].add(parent)

    def compile(self, routes, domains, readers):
        plan=self.log.run.config.get("pipeline_mode")
        if plan:
            exact="domain_exact" if plan=="test" else "global_exact"
            for sid in routes:
                for child,parent in (("prepare","l0"),("md5","prepare"),("signature","prepare"),("local","prepare"),("seal","local")):
                    self.edge(f"{child}:{sid}", f"{parent}:{sid}")
                self.edge(exact,"md5:"+sid)
                self.edge("fuzzy","signature:"+sid)
                self.edge("fuzzy","local:"+sid)
                if plan=="product":
                    self.edge("baseline:"+sid,"md5:"+sid,"optional")
                    self.edge("c1:"+sid,"prepare:"+sid)
                    self.edge("baseline:"+sid,"prepare:"+sid)
                    self.edge("publish","seal:"+sid,"publication")
            if plan=="product":
                for domain in domains:
                    self._protection_scope(routes,(domain,))
            else:
                self.edge("domain_report",exact)
                self.edge("domain_report","fuzzy")
                for sid in routes:
                    self.edge("domain_report","seal:"+sid,"publication")
            self._export()
            return
        for source in routes:
            for child, parent in (("prepare", "l0"), ("md5", "prepare"), ("c1", "prepare"),
                                  ("baseline", "prepare"), ("signature", "prepare"), ("local", "md5"), ("seal", "local")):
                if child == "local":
                    if source not in readers:
                        self.edge(f"local:{source}", f"md5:{source}", "if_source_exact")
                        parent = "prepare"
                    elif readers[source].layout["dedup_mode"] == "none":
                        parent = "prepare"
                self.edge(f"{child}:{source}", f"{parent}:{source}")
            self.edge(f"baseline:{source}", f"md5:{source}", "optional")
            self.edge("global_exact", f"md5:{source}")
            self.edge("publish", f"seal:{source}", "publication")
        for domain in domains:
            self._protection_scope(routes, (domain,))
        self._export()

    def extend_protection(self, routes, scopes):
        # A late union must not add an Exact dependency to any ordinary Mark.
        for scope in scopes:
            if len(scope) < 2 or tuple(sorted(set(scope))) != scope:
                raise ContractError(f"Invalid joint protection: {scope}")
            self._protection_scope(routes, scope)
        self._export()

    def _protection_scope(self, routes, scope):
        name = "+".join(scope)
        joint = len(scope) > 1
        aggregate = ("joint_mark:" if joint else "mark:") + name
        self.edge(f"bloom:{name}", f"index:{name}")
        self.edge("publish", aggregate, "publication")
        for source, targets in routes.items():
            leaf = f"source_df:{name}:{source}"
            self.edge(leaf, f"bloom:{name}")
            self.edge(leaf, f"baseline:{source}")
            self.edge(f"global_df:{name}", leaf)
            covered = sorted(set(scope).intersection(targets))
            if not covered:
                continue
            partition = aggregate + ":" + source
            self.edge(partition, f"global_df:{name}")
            self.edge(partition, f"c1:{source}")
            if joint:
                self.edge(partition, "global_exact")
            self.edge(aggregate, partition)
            for domain in covered:
                if not joint:
                    if self.log.run.config.get("pipeline_mode"):
                        self.edge(f"fuzzy:{domain}", "fuzzy")
                    else:
                        self.edge(f"fuzzy:{domain}", f"local:{source}")
                    self.edge(f"fuzzy:{domain}", f"signature:{source}")
                vote = f"join:{source}:{domain}:{name}"
                for parent in ("global_exact", partition, f"local:{source}", f"fuzzy:{domain}"):
                    self.edge(vote, parent)
                self.edge("publish", vote, "publication")

    def _export(self):
        # Validate a shared ancestor once per policy. A separate walk per vote would
        # repeatedly traverse the same global DF and Exact inputs for every source.
        policies = {
            "mark": {"global_exact", "fuzzy", "seal", "md5", "local", "registration", "merge"},
            "baseline": {"md5", "local", "seal"},
            "fuzzy": {"seal", "global_exact", "mark", "joint_mark"},
            "global_exact": {"seal", "local", "fuzzy", "mark", "joint_mark"},
        }
        verified = defaultdict(set)

        def visit(key, policy, path):
            if key in verified[policy]:
                return
            chain = path + (key,)
            if key in path or key.partition(":")[0] in policies.get(policy, ()):
                self.log.event("illegal_dependency", path=chain)
                raise ContractError(f"Forbidden dependency chain {chain}")
            for parent in self.parents.get(key, ()):
                visit(parent, policy, chain)
            verified[policy].add(key)

        for root in self.parents:
            stage = root.partition(":")[0]
            visit(root, stage if stage in policies else None, ())

        import json

        destination = self.log.trace.path / "logical-dag.json"
        draft = destination.with_suffix(".pending")
        draft.write_text(json.dumps({"attempt": self.log.temp.name, "edges": self.logical},
                                    ensure_ascii=False, sort_keys=True), encoding="utf-8")
        draft.replace(destination)

    def material(self, name, identity, key, parents):
        """Check actual consumption, including cache hits, in addition to the declared graph."""
        allowed = {
            "index": set(), "bloom": {"index"}, "probes": {"probe_ranges"},
            "global_exact": {"ranges"}, "domain_fuzzy": {"source_selection"},
            "baseline_source": {"baseline_ranges"}, "source_selection": {"ranges", "probe_ranges"},
            "logical_source": {"source_selection"}, "source_df": {"bloom", "baseline_source"},
            "global_df": {"bloom", "source_df"},
            "mark_partition": {"index", "bloom", "source_df", "global_df", "probe_ranges", "probes"},
            "mark": {"index", "bloom", "source_df", "global_df", "mark_partition"},
            "decisions": {"ranges", "source_selection", "global_exact", "domain_fuzzy", "mark"},
        }
        if self.log.run.config.get("pipeline_mode"):
            kind="global_fuzzy" if self.log.run.config["pipeline_mode"]=="product" else "domain_fuzzy"
            allowed.update({"domain_exact":{"ranges"},"fuzzy_candidates":{"source_selection"},
                            kind:{"fuzzy_candidates"},"decisions":{"ranges","source_selection","global_exact",kind,"mark"},
                            "domain_report":{"logical_source","ranges","source_selection","domain_exact",kind}})
        joint = name == "mark_partition" and "+" in key[0]
        required = allowed.get(name)
        observed = set()
        for parent in parents:
            doc = self.log.run.store.verify(parent)
            metadata = doc["metadata"]
            kind = metadata.get("material")
            if name == "source_df" and metadata.get("level") == "L1" and doc["pipeline_run_id"] != self.log.run.run_id:
                kind = "baseline_source"
            self.edge(f"{name}/{identity}", f"{kind or metadata.get('level')}/{parent.manifest_sha256}",
                      "artifact")
            if required is not None and kind not in required and not (joint and kind == "global_exact"):
                raise ContractError(f"Illegal parent {kind} for {name}")
            observed.add(kind)
        if required is not None and (
                (name == "source_selection" and len(parents) != 1)
                or (name != "source_selection" and not required <= observed)
                or (joint and "global_exact" not in observed)):
            raise ContractError(f"Incomplete {name} receipt graph")

    @asynccontextmanager
    async def prerequisites(self, name, tasks):
        waiter = asyncio.current_task().get_name()
        token = "future:" + waiter
        started = time.monotonic()
        parents = {task.get_name() for task in tasks if not task.done()}
        for task in tasks:
            self.edge(name, task.get_name(), "runtime")
        self.blocked[waiter] = token, started, name
        self.owners[token] = parents
        self.log.event("wait_start", resource=token, waiter=waiter, holders=sorted(parents),
                       operation=name, cancellable=True, started_at=started)
        status = "failed"
        try:
            if chain := self.cycle(waiter):
                self.log.event("deadlock", chain=chain)
                raise ContractError(f"Closed future cycle {chain}")
            yield
            status = "ready"
        finally:
            self.blocked.pop(waiter, None)
            self.owners.pop(token, None)
            elapsed = time.monotonic() - started
            self.samples["future"].append(elapsed)
            self.log.event("wait_end", operation=name, resource=token, waiter=waiter,
                           reason=status, wait_s=elapsed)

    def cycle(self, task, path=()):
        if task in path:
            return path + (task,)
        if task not in self.blocked:
            return None
        resource = self.blocked[task][0]
        holders = self.owners.get(resource, ())
        if not holders:
            return None
        chains = [self.cycle(owner, path+(task,)) for owner in holders]
        if resource.startswith("future:"):
            return next((c for c in chains if c), None)
        return chains[0] if all(chains) else None

    @asynccontextmanager
    async def slot(self, lane, gate, operation):
        task = asyncio.current_task().get_name()
        started = time.monotonic()
        self.blocked[task] = lane, started, operation
        self.edge(task, lane, "resource")
        self.log.event("wait_start", waiter=task, resource=lane, holders=sorted(self.owners[lane]),
                       operation=operation, cancellable=True, started_at=started)
        try:
            if chain := self.cycle(task):
                self.log.event("deadlock", chain=chain)
                raise ContractError(f"Closed ownership cycle {chain}")
            await gate.acquire()
        finally:
            self.blocked.pop(task, None)
        self.owners[lane].add(task)
        acquired = time.monotonic()
        try:
            self.samples[lane].append(acquired-started)
            self.log.event("wait_end", waiter=task, resource=lane, operation=operation,
                           wait_s=acquired-started, reason="admitted")
            yield
        finally:
            self.owners[lane].remove(task)
            gate.release()
            self.log.event("slot_returned", resource=lane, holder=task, operation=operation,
                           active_s=time.monotonic()-acquired)

    async def watch(self):
        while True:
            await asyncio.sleep(1)
            now = time.monotonic()
            self.log.event("resource_sample", **self.log.trace.process_resources(), io_active=self.log.io_active,
                           io_waiters=self.log.io_waiters, pending_futures=len(self.blocked),
                           active={lane: len(owners) for lane, owners in self.owners.items()
                                   if not lane.startswith("future:")})
            with self.monitor:
                sync = tuple(self.sync_wait.items())
            for worker, (resource, start, operation, holders) in sync:
                if now-start > self.log.settings["stall_timeout_s"]:
                    self.log.event("starvation", waiter=worker, resource=resource, operation=operation,
                                   holders=sorted(holders), waited_s=now-start)
            for task, (lane, start, operation) in tuple(self.blocked.items()):
                samples = self.samples["future" if lane.startswith("future:") else lane]
                threshold = (max(1, quantiles(samples, n=100, method="inclusive")[-1])
                             if len(samples) >= 20 else self.log.settings["stall_timeout_s"])
                if now - start > threshold:
                    self.log.event("starvation", waiter=task, operation=operation, resource=lane,
                                   holders=sorted(self.owners[lane]), threshold_s=threshold,
                                   waited_s=now-start, observations=len(samples))
