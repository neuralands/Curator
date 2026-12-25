# SPDX-License-Identifier: Apache-2.0
"""Fair leases for disjoint stream and native GPU groups on a multi-GPU Ray cluster."""

import time
from collections import deque
from contextlib import contextmanager
from threading import Condition


class DeviceLeases:
    def __init__(self):
        self.condition = Condition()
        self.pending = deque()
        self.active = set()

    def _ready(self, ticket, lane):
        if lane == "exclusive":
            return not self.active and self.pending[0][0] is ticket
        if "exclusive" in self.active or lane in self.active:
            return False
        for other, kind in self.pending:
            if other is ticket:
                return True
            if kind in (lane, "exclusive"):
                return False
        return False

    @contextmanager
    def lease(self, lane):
        if lane not in ("stream", "native", "exclusive"):
            raise ValueError("Unknown GPU lease lane")
        ticket = object()
        entry = (ticket, lane)
        requested = time.perf_counter()
        with self.condition:
            self.pending.append(entry)
            depth = len(self.pending)
            try:
                self.condition.wait_for(lambda: self._ready(ticket, lane))
            except BaseException:
                self.pending.remove(entry)
                self.condition.notify_all()
                raise
            self.pending.remove(entry)
            self.active.add(lane)
            started = time.perf_counter()
            self.condition.notify_all()
        try:
            yield depth, started - requested
        finally:
            with self.condition:
                self.active.remove(lane)
                self.condition.notify_all()

    def exclusive_pending(self):
        with self.condition:
            return any(lane == "exclusive" for _, lane in self.pending)
