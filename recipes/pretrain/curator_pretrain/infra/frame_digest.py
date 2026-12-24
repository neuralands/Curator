"""Digest exactly the original logical two-view JSON body, optionally stream just clean rows."""

import hashlib
import os

from curator_pretrain.infra.fast_json import json_bytes


def encode(value):
    return json_bytes(value, sort_keys=True, compact=True)


def measure_body(clean, baseline, sink=None, clean_sink=None):
    hasher = hashlib.sha256()
    size = 0
    capture = False

    def write(data):
        nonlocal size
        hasher.update(data)
        size += len(data)
        if sink is not None:
            sink(data)
        if capture and clean_sink is not None:
            clean_sink(data)

    memo = {}
    held = 0
    enabled = os.environ.get("CURATOR_P0_FEED_DIGEST_REUSE") == "1" and len(clean) == len(baseline)

    def write_row(row, literals):
        # Coalesce the small fields while sending an existing long literal directly.
        pending = [b"{"]
        for i, key in enumerate(sorted(row)):
            if i:
                pending.append(b",")
            pending.extend((encode(key), b":"))
            val = literals[key] if key in literals else encode(row[key])
            if len(val) >= 1 << 20:
                write(b"".join(pending))
                pending.clear()
                write(val)
            else:
                pending.append(val)
        pending.append(b"}")
        write(b"".join(pending))

    write(b"[")
    for side, rows in enumerate((clean, baseline)):
        if side:
            write(b",")
        capture = side == 0
        write(b"[")
        for i, row in enumerate(rows):
            if i:
                write(b",")
            literals = {}
            if (
                enabled
                and side == 0
                and all(isinstance(k, str) for k in row)
                and all(isinstance(k, str) for k in baseline[i])
            ):
                other = baseline[i]
                for key, value in row.items():
                    if (
                        isinstance(value, str)
                        and len(value) >= 32768
                        and value == other.get(key)
                        and len(value) * 12 + 2 <= (192 << 20) - held
                    ):
                        literal = encode(value)
                        held += len(literal)
                        literals[key] = literal
                if literals:
                    memo[i] = literals
            elif side == 1:
                literals = memo.pop(i, {})
            if literals:
                write_row(row, literals)
            else:
                write(encode(row))
        write(b"]")
        capture = False
    write(b"]")
    return size, hasher.hexdigest()
