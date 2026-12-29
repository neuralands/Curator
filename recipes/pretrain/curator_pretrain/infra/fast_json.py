"""Exact stdlib JSON bytes, accelerated for ordinary ASCII strings and containers."""

import json

import msgspec


def literal(value):
    if type(value) is str and value.isascii() and "\x7f" not in value:
        return msgspec.json.encode(value)
    return json.dumps(value, ensure_ascii=True, default=str, separators=(",", ":"), sort_keys=True).encode()


def json_bytes(value, *, sort_keys=False, compact=False):
    comma = b"," if compact else b", "
    colon = b":" if compact else b": "

    def dump(v):
        if type(v) is str:
            return literal(v)
        if v is None:
            return b"null"
        if type(v) is bool:
            return b"true" if v else b"false"
        if type(v) is int:
            return str(v).encode("ascii")
        if type(v) is dict and all(type(k) is str for k in v):
            items = sorted(v.items()) if sort_keys else v.items()
            return b"{" + comma.join(literal(k) + colon + dump(x) for k, x in items) + b"}"
        if type(v) in (tuple, list):
            return b"[" + comma.join(dump(x) for x in v) + b"]"
        return json.dumps(
            v, ensure_ascii=True, default=str, sort_keys=sort_keys, separators=(",", ":") if compact else None
        ).encode("ascii")

    return dump(value)
