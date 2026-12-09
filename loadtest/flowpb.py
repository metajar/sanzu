"""Minimal stdlib protobuf encoder for flowpb.FlowMessage (connect/proto/flow.proto).

encode(flow, first=()) takes a proto-JSON style dict (proto field names; 64-bit ints
as int or string, bytes as base64 text or bytes, enums by name or number) and
returns the FlowMessage bytes. Zero values are omitted (proto3). Fields named in
`first` are written first, the rest in field-number order; protobuf parsers accept
any order. record() adds the goflow2 `-format bin` varint length prefix.
Field numbers and enums are read from flow.proto, so the encoder follows the
vendored proto. Used by gen_data.py (loader pool) and check_record.sh.
"""
import base64
import os
import re

PROTO = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                     "connect", "proto", "flow.proto")


def _load():
    text = re.sub(r"//[^\n]*", "", open(PROTO).read())
    enums = {}
    for name, body in re.findall(r"enum\s+(\w+)\s*{([^}]*)}", text):
        enums[name] = {k: int(v) for k, v in re.findall(r"(\w+)\s*=\s*(\d+)\s*;", body)}
    msg = re.sub(r"enum\s+\w+\s*{[^}]*}", "", text)
    fields = {}
    for rep, typ, name, num in re.findall(r"(repeated\s+)?(\w+)\s+(\w+)\s*=\s*(\d+)\s*;", msg):
        fields[name] = (int(num), typ, bool(rep))
    return fields, enums


FIELDS, ENUMS = _load()


def varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def pvarint(n, width):
    """Non-minimal (padded) varint of exactly `width` bytes; protobuf parsers
    accept it, and the fixed width keeps a precomputed length prefix valid
    (used by gen_data.py's zipf mode for the appended port/AS fields)."""
    out = bytearray()
    for i in range(width):
        b = (n >> (7 * i)) & 0x7F
        out.append(b | (0x80 if i < width - 1 else 0))
    return bytes(out)


def _scalar(typ, v):
    if typ in ENUMS:
        return ENUMS[typ][v] if isinstance(v, str) else int(v)
    return int(v)


def _bytes(v):
    return v if isinstance(v, (bytes, bytearray)) else base64.b64decode(v)


def _field(name, v):
    num, typ, rep = FIELDS[name]
    if typ == "bytes":
        vals = v if rep else [v]
        return b"".join(varint(num << 3 | 2) + varint(len(_bytes(x))) + _bytes(x)
                        for x in vals if rep or _bytes(x))
    if rep:
        body = b"".join(varint(_scalar(typ, x)) for x in v)
        return varint(num << 3 | 2) + varint(len(body)) + body if body else b""
    n = _scalar(typ, v)
    return varint(num << 3) + varint(n) if n else b""


def encode(flow, first=()):
    order = list(first) + sorted((k for k in flow if k not in first), key=lambda k: FIELDS[k][0])
    return b"".join(_field(k, flow[k]) for k in order if k in flow)


def record(msg, extra=0):
    """goflow2 `-format bin` record: <varint length><msg>. `extra` pads the
    length prefix for fields appended later at a fixed width (zipf mode)."""
    return varint(len(msg) + extra) + msg
