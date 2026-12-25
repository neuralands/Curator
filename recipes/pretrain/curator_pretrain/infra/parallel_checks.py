# SPDX-License-Identifier: Apache-2.0
"""Bounded, ordered dispatch of existing independent verification calls."""

from collections import deque


def checked_map(executor, fn, values, *, width=4):
    """Drain admitted checks on failure before leaving the operation."""
    pending = deque()
    inputs = iter(values)

    def submit():
        try:
            value = next(inputs)
        except StopIteration:
            return False
        pending.append(executor.submit(fn, value))
        return True

    try:
        for _ in range(width):
            if not submit():
                break
        while pending:
            result = pending.popleft().result()
            submit()
            yield result
    finally:
        for future in pending:
            future.cancel()
        for future in pending:
            if not future.cancelled():
                future.exception()
