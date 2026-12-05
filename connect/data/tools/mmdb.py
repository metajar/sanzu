#!/usr/bin/env python3
"""MaxMind DB (.mmdb) writer and reference reader, Python 3 stdlib only (>= 3.10).

Written from the public format spec: https://maxmind.github.io/MaxMind-DB/

Writer
    w = Writer("GeoLite2-Country", "test data", build_epoch=1700000000)
    w.insert("198.51.100.0/24", {"country": {"iso_code": "US"}})
    w.insert("2001:db8::/32", {"country": {"iso_code": "DE"}})
    w.write("out.mmdb")

    * The database is always an IPv6 tree (ip_version 6). IPv4 networks live at
      ::/96 (::a.b.c.d) and ::ffff:0:0/96 is aliased to that subtree, so both
      "a.b.c.d" and "::ffff:a.b.c.d" resolve to the same record. Inserting an
      IPv6 network inside ::ffff:0:0/96 is treated as the equivalent IPv4 network.
    * Later inserts override overlapping space: inserting N replaces whatever
      earlier inserts put anywhere inside N, and an earlier, larger network keeps
      the parts of its space that N does not cover. To get "more specific wins"
      (longest-prefix match), insert networks in ascending prefix-length order
      (e.g. sort by (version, prefixlen)); a /16 inserted after a /24 inside it
      overwrites the /24.
    * Record values: dict -> map (keys sorted), str -> utf8_string,
      bool -> boolean, int >= 0 -> smallest of uint16 / uint32 / uint64 /
      uint128 that holds it, float -> double, list/tuple -> array,
      bytes -> bytes. Negative ints are rejected.
    * Records with identical content are stored once in the data section.
    * write() is byte-deterministic: identical inserts + build_epoch give
      identical files.

Reader (reference, for tests and tooling; also reads third-party DBs)
    lookup(path, ip) -> dict | None
    metadata(path)   -> dict
    Reader(path)     tree walker: children(node), record(value), ipv4_start, lookup(ip)

Low-level writer for large trees built elsewhere (e.g. geoip_compile.py)
    assemble(left, right, data, database_type, description, build_epoch)

CLI
    python3 mmdb.py meta FILE        prints metadata as JSON (incl. build_epoch)
    python3 mmdb.py lookup FILE IP   prints the record as JSON, or null on a miss
"""

from __future__ import annotations

import ipaddress
import json
import struct
import sys

METADATA_MARKER = b"\xab\xcd\xefMaxMind.com"
DATA_SEPARATOR = b"\x00" * 16

# data type numbers from the spec
T_POINTER, T_UTF8, T_DOUBLE, T_BYTES, T_UINT16, T_UINT32, T_MAP = 1, 2, 3, 4, 5, 6, 7
T_INT32, T_UINT64, T_UINT128, T_ARRAY, T_CONTAINER, T_END, T_BOOL, T_FLOAT = (
    8, 9, 10, 11, 12, 13, 14, 15)

_IPV4_IN_V6 = ipaddress.IPv6Network("::/96")
_IPV4_MAPPED = ipaddress.IPv6Network("::ffff:0:0/96")


# ---------------------------------------------------------------- encoding

def _ctrl(type_num: int, size: int) -> bytes:
    """Control byte(s) for a field of the given type and size/length."""
    if size < 29:
        sbits, ext = size, b""
    elif size < 29 + 256:
        sbits, ext = 29, bytes([size - 29])
    elif size < 285 + 65536:
        sbits, ext = 30, (size - 285).to_bytes(2, "big")
    elif size < 65821 + (1 << 24):
        sbits, ext = 31, (size - 65821).to_bytes(3, "big")
    else:
        raise ValueError(f"mmdb: field too large ({size})")
    if type_num <= 7:
        return bytes([(type_num << 5) | sbits]) + ext
    return bytes([sbits, type_num - 7]) + ext


def _uint(type_num: int, v: int) -> bytes:
    raw = v.to_bytes((v.bit_length() + 7) // 8, "big") if v else b""
    return _ctrl(type_num, len(raw)) + raw


def encode(value) -> bytes:
    """Encode one Python value as an mmdb data field (no pointers)."""
    if isinstance(value, bool):
        return _ctrl(T_BOOL, 1 if value else 0)
    if isinstance(value, int):
        if value < 0:
            raise ValueError(f"mmdb: negative integer {value} not supported")
        if value < 1 << 16:
            return _uint(T_UINT16, value)
        if value < 1 << 32:
            return _uint(T_UINT32, value)
        if value < 1 << 64:
            return _uint(T_UINT64, value)
        if value < 1 << 128:
            return _uint(T_UINT128, value)
        raise ValueError(f"mmdb: integer {value} too large")
    if isinstance(value, str):
        raw = value.encode("utf-8")
        return _ctrl(T_UTF8, len(raw)) + raw
    if isinstance(value, float):
        return _ctrl(T_DOUBLE, 8) + struct.pack(">d", value)
    if isinstance(value, (bytes, bytearray)):
        return _ctrl(T_BYTES, len(value)) + bytes(value)
    if isinstance(value, dict):
        out = [_ctrl(T_MAP, len(value))]
        for k in sorted(value):
            if not isinstance(k, str):
                raise ValueError(f"mmdb: map key {k!r} is not a string")
            out.append(encode(k))
            out.append(encode(value[k]))
        return b"".join(out)
    if isinstance(value, (list, tuple)):
        return _ctrl(T_ARRAY, len(value)) + b"".join(encode(v) for v in value)
    raise ValueError(f"mmdb: unsupported value type {type(value).__name__}")


# ---------------------------------------------------------------- writer

def _bits(addr_int: int, start: int, end: int):
    """Bits start..end-1 (MSB first) of a 128-bit address."""
    for i in range(start, end):
        yield (addr_int >> (127 - i)) & 1


def _to_v6_network(network: str) -> ipaddress.IPv6Network:
    net = ipaddress.ip_network(network, strict=True)
    if net.version == 4:
        return ipaddress.IPv6Network(
            (int(net.network_address), 96 + net.prefixlen))
    if net.subnet_of(_IPV4_MAPPED):
        return ipaddress.IPv6Network(
            (int(net.network_address) - int(_IPV4_MAPPED.network_address),
             net.prefixlen))
    return net


class _Leaf:
    __slots__ = ("idx",)

    def __init__(self, idx: int):
        self.idx = idx


class Writer:
    def __init__(self, database_type: str, description: str, build_epoch: int,
                 record_size: int = 28, languages=("en",)):
        if record_size not in (24, 28, 32):
            raise ValueError("mmdb: record_size must be 24, 28 or 32")
        self.database_type = database_type
        self.description = description
        self.build_epoch = int(build_epoch)
        self.record_size = record_size
        self.languages = list(languages)
        # tree: a node is a 2-item list [left, right]; a child is a node,
        # a _Leaf (index into self._records) or None (empty).
        self._root: list = [None, None]
        self._records: list[bytes] = []
        self._record_idx: dict[bytes, int] = {}

    def insert(self, network: str, record: dict) -> None:
        """Map every address in `network` to `record`, overriding earlier
        inserts in that space (see module docstring)."""
        net = _to_v6_network(network)
        data = encode(record)
        idx = self._record_idx.get(data)
        if idx is None:
            idx = self._record_idx[data] = len(self._records)
            self._records.append(data)
        leaf = _Leaf(idx)
        plen = net.prefixlen
        addr = int(net.network_address)
        if plen == 0:
            self._root = [leaf, leaf]
            return
        node = self._root
        for bit in _bits(addr, 0, plen - 1):
            child = node[bit]
            if not isinstance(child, list):  # empty or leaf: split it
                child = node[bit] = [child, child]
            node = child
        node[(addr >> (128 - plen)) & 1] = leaf

    def _aliased_root(self) -> list:
        """Copy of the tree with ::ffff:0:0/96 pointing at the ::/96 subtree
        (path-copied, so the writer's own tree is not modified)."""
        v4 = self._root
        for _ in range(96):
            if not isinstance(v4, list):
                break
            v4 = v4[0]
        mapped = int(_IPV4_MAPPED.network_address)
        root = list(self._root)
        node = root
        for bit in _bits(mapped, 0, 95):
            child = node[bit]
            child = list(child) if isinstance(child, list) else [child, child]
            node[bit] = child
            node = child
        node[(mapped >> 32) & 1] = v4
        return root

    def write(self, path: str) -> None:
        with open(path, "wb") as f:
            f.write(self.to_bytes())

    def to_bytes(self) -> bytes:
        root = self._aliased_root()
        # number nodes breadth-first (deterministic; shared alias subtree once)
        ids: dict[int, int] = {id(root): 0}
        order = [root]
        i = 0
        while i < len(order):
            for child in order[i]:
                if isinstance(child, list) and id(child) not in ids:
                    ids[id(child)] = len(order)
                    order.append(child)
            i += 1
        node_count = len(order)

        # data section: records in first-use order, deduplicated by content
        offsets: dict[int, int] = {}
        data = bytearray()

        def rec_value(child) -> int:
            if child is None:
                return node_count
            if isinstance(child, list):
                return ids[id(child)]
            off = offsets.get(child.idx)
            if off is None:
                off = offsets[child.idx] = len(data)
                data.extend(self._records[child.idx])
            return node_count + 16 + off

        rs = self.record_size
        limit = 1 << rs
        tree = bytearray()
        for node in order:
            left, right = rec_value(node[0]), rec_value(node[1])
            if left >= limit or right >= limit:
                raise ValueError(
                    f"mmdb: record value too large for record_size {rs}")
            if rs == 24:
                tree += left.to_bytes(3, "big") + right.to_bytes(3, "big")
            elif rs == 28:
                tree += ((left & 0xFFFFFF).to_bytes(3, "big")
                         + bytes([((left >> 24) << 4) | (right >> 24)])
                         + (right & 0xFFFFFF).to_bytes(3, "big"))
            else:
                tree += left.to_bytes(4, "big") + right.to_bytes(4, "big")

        meta_bytes = _metadata_bytes(self.database_type, self.description,
                                     self.build_epoch, self.languages,
                                     node_count, rs)
        return bytes(tree) + DATA_SEPARATOR + bytes(data) + METADATA_MARKER + bytes(meta_bytes)


def _metadata_bytes(database_type: str, description: str, build_epoch: int,
                    languages, node_count: int, record_size: int) -> bytes:
    languages = list(languages)
    meta = {
        "binary_format_major_version": 2,
        "binary_format_minor_version": 0,
        "build_epoch": int(build_epoch),
        "database_type": database_type,
        "description": {lang: description for lang in languages}
        if languages else {"en": description},
        "ip_version": 6,
        "languages": languages,
        "node_count": node_count,
        "record_size": record_size,
    }
    meta_bytes = bytearray(_ctrl(T_MAP, len(meta)))
    for k in sorted(meta):
        v = meta[k]
        meta_bytes += encode(k)
        if k in ("node_count",):
            meta_bytes += _uint(T_UINT32, v)
        elif k in ("record_size", "ip_version", "binary_format_major_version",
                   "binary_format_minor_version"):
            meta_bytes += _uint(T_UINT16, v)
        elif k == "build_epoch":
            meta_bytes += _uint(T_UINT64, v)
        else:
            meta_bytes += encode(v)
    return bytes(meta_bytes)


# ------------------------------------------------- low-level assembly

EMPTY = -1  # assemble(): record value meaning "no data"


def data_ref(offset: int) -> int:
    """assemble(): record value pointing at `offset` in the data section."""
    return -2 - offset


def assemble(left, right, data: bytes, database_type: str, description: str,
             build_epoch: int, languages=("en",), record_size=None) -> bytes:
    """Serialize a prebuilt search tree (for large DBs built without Writer).

    left[i] / right[i] are the records of node i (node 0 is the root, IPv6
    tree): a node index >= 0, EMPTY, or data_ref(offset) into `data` (the
    concatenated encode()d records). record_size defaults to the smallest of
    24/28/32 that fits."""
    n = len(left)
    if len(right) != n or n == 0:
        raise ValueError("mmdb: assemble needs equal, non-empty left/right")
    top = n + 16 + len(data)
    if record_size is None:
        record_size = next((rs for rs in (24, 28, 32) if top < 1 << rs), None)
        if record_size is None:
            raise ValueError("mmdb: database too large")
    elif top >= 1 << record_size:
        raise ValueError(f"mmdb: record value too large for record_size {record_size}")
    base = n + 16

    def val(v):
        if v >= 0:
            if v >= n:
                raise ValueError(f"mmdb: node index {v} out of range")
            return v
        return n if v == EMPTY else base + (-2 - v)

    tree = bytearray()
    for i in range(n):
        lv, rv = val(left[i]), val(right[i])
        if record_size == 24:
            tree += lv.to_bytes(3, "big") + rv.to_bytes(3, "big")
        elif record_size == 28:
            tree += ((lv & 0xFFFFFF).to_bytes(3, "big")
                     + bytes([((lv >> 24) << 4) | (rv >> 24)])
                     + (rv & 0xFFFFFF).to_bytes(3, "big"))
        else:
            tree += lv.to_bytes(4, "big") + rv.to_bytes(4, "big")
    return (bytes(tree) + DATA_SEPARATOR + bytes(data) + METADATA_MARKER
            + _metadata_bytes(database_type, description, build_epoch,
                              languages, n, record_size))


# ---------------------------------------------------------------- reader

class _Decoder:
    def __init__(self, buf: bytes, base: int):
        self.buf = buf
        self.base = base  # pointers are relative to this offset

    def decode(self, off: int):
        """Decode the field at absolute offset `off`; returns (value, next_off)."""
        buf = self.buf
        ctrl = buf[off]
        off += 1
        t = ctrl >> 5
        if t == T_POINTER:
            ss = (ctrl >> 3) & 3
            vvv = ctrl & 7
            if ss == 0:
                p = (vvv << 8) | buf[off]
            elif ss == 1:
                p = ((vvv << 16) | int.from_bytes(buf[off:off + 2], "big")) + 2048
            elif ss == 2:
                p = ((vvv << 24) | int.from_bytes(buf[off:off + 3], "big")) + 526336
            else:
                p = int.from_bytes(buf[off:off + 4], "big")
            value, _ = self.decode(self.base + p)
            return value, off + ss + 1
        if t == 0:
            t = buf[off] + 7
            off += 1
        size = ctrl & 0x1F
        if size >= 29 and t != T_POINTER:
            n = size - 28
            ext = int.from_bytes(buf[off:off + n], "big")
            off += n
            size = (29, 285, 65821)[n - 1] + ext
        if t == T_UTF8:
            return buf[off:off + size].decode("utf-8"), off + size
        if t == T_BYTES:
            return bytes(buf[off:off + size]), off + size
        if t in (T_UINT16, T_UINT32, T_UINT64, T_UINT128):
            return int.from_bytes(buf[off:off + size], "big"), off + size
        if t == T_INT32:
            return int.from_bytes(buf[off:off + size], "big", signed=size == 4) \
                if size else 0, off + size
        if t == T_DOUBLE:
            return struct.unpack(">d", buf[off:off + 8])[0], off + 8
        if t == T_FLOAT:
            return struct.unpack(">f", buf[off:off + 4])[0], off + 4
        if t == T_BOOL:
            return bool(size), off
        if t == T_MAP:
            out = {}
            for _ in range(size):
                k, off = self.decode(off)
                v, off = self.decode(off)
                out[k] = v
            return out, off
        if t == T_ARRAY:
            out = []
            for _ in range(size):
                v, off = self.decode(off)
                out.append(v)
            return out, off
        raise ValueError(f"mmdb: unsupported data type {t} at offset {off - 1}")


def _read(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def _metadata(buf: bytes) -> dict:
    pos = buf.rfind(METADATA_MARKER, max(0, len(buf) - 128 * 1024))
    if pos < 0:
        raise ValueError("mmdb: metadata marker not found")
    start = pos + len(METADATA_MARKER)
    meta, _ = _Decoder(buf, start).decode(start)
    return meta


def metadata(path: str) -> dict:
    return _metadata(_read(path))


def _read_node(buf: bytes, node: int, bit: int, rs: int) -> int:
    if rs == 24:
        off = node * 6 + bit * 3
        return int.from_bytes(buf[off:off + 3], "big")
    if rs == 28:
        base = node * 7
        if bit == 0:
            return ((buf[base + 3] >> 4) << 24) | int.from_bytes(buf[base:base + 3], "big")
        return ((buf[base + 3] & 0x0F) << 24) | int.from_bytes(buf[base + 4:base + 7], "big")
    off = node * 8 + bit * 4
    return int.from_bytes(buf[off:off + 4], "big")


def lookup(path: str, ip: str) -> dict | None:
    """Record for `ip` ("a.b.c.d", "::ffff:a.b.c.d" or IPv6), or None on a miss."""
    buf = _read(path)
    meta = _metadata(buf)
    node_count, rs = meta["node_count"], meta["record_size"]
    addr = ipaddress.ip_address(ip)
    if meta["ip_version"] == 6:
        bits = list(_bits(int(addr), 0, 128)) if addr.version == 6 else \
            [0] * 96 + list(_bits(int(addr) << 96, 0, 32))
    else:
        if addr.version == 6:
            raise ValueError("mmdb: IPv6 lookup in an IPv4-only database")
        bits = list(_bits(int(addr) << 96, 0, 32))
    node = 0
    for bit in bits:
        if node >= node_count:
            break
        node = _read_node(buf, node, bit, rs)
    if node == node_count or node < node_count:
        return None
    data_start = node_count * rs * 2 // 8 + 16
    value, _ = _Decoder(buf, data_start).decode(data_start + node - node_count - 16)
    return value


class Reader:
    """Random access to one DB's search tree (for tools that walk trees).

    r = Reader(path) or Reader(buf=bytes)
    r.node_count, r.record_size, r.metadata
    r.children(node) -> (left, right) record values; a value < node_count is a
        node, == node_count is empty, > node_count points at data
    r.record(value) -> decoded record for a data value (cached)
    r.ipv4_start -> record value reached after 96 zero bits (IPv6 DBs), i.e.
        the IPv4 subtree; other paths reaching this node are aliases
    r.lookup(ip) -> same as lookup()
    """

    def __init__(self, path: str | None = None, buf: bytes | None = None):
        self.buf = buf if buf is not None else _read(path)
        self.metadata = _metadata(self.buf)
        self.node_count = self.metadata["node_count"]
        self.record_size = self.metadata["record_size"]
        if self.record_size not in (24, 28, 32):
            raise ValueError(f"mmdb: unsupported record_size {self.record_size}")
        self.data_start = self.node_count * self.record_size * 2 // 8 + 16
        self._dec = _Decoder(self.buf, self.data_start)
        self._cache: dict = {}
        v = 0
        if self.metadata["ip_version"] == 6:
            for _ in range(96):
                if v >= self.node_count:
                    break
                v = self.children(v)[0]
        self.ipv4_start = v

    def children(self, node: int) -> tuple[int, int]:
        buf, rs = self.buf, self.record_size
        if rs == 24:
            o = node * 6
            return (int.from_bytes(buf[o:o + 3], "big"),
                    int.from_bytes(buf[o + 3:o + 6], "big"))
        if rs == 28:
            o = node * 7
            m = buf[o + 3]
            return (((m >> 4) << 24) | int.from_bytes(buf[o:o + 3], "big"),
                    ((m & 0x0F) << 24) | int.from_bytes(buf[o + 4:o + 7], "big"))
        o = node * 8
        return (int.from_bytes(buf[o:o + 4], "big"),
                int.from_bytes(buf[o + 4:o + 8], "big"))

    def record(self, value: int):
        rec = self._cache.get(value)
        if rec is None:
            rec, _ = self._dec.decode(self.data_start + value - self.node_count - 16)
            self._cache[value] = rec
        return rec

    def lookup(self, ip: str):
        addr = ipaddress.ip_address(ip)
        if self.metadata["ip_version"] == 6:
            bits = _bits(int(addr), 0, 128) if addr.version == 6 else \
                _bits(int(addr) << 96, 0, 32)
            node = 0 if addr.version == 6 else self.ipv4_start
        else:
            if addr.version == 6:
                raise ValueError("mmdb: IPv6 lookup in an IPv4-only database")
            bits, node = _bits(int(addr) << 96, 0, 32), 0
        for bit in bits:
            if node >= self.node_count:
                break
            node = self.children(node)[bit]
        if node <= self.node_count:
            return None
        return self.record(node)


def _main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] == "meta":
        print(json.dumps(metadata(argv[1]), sort_keys=True, default=lambda b: b.hex()))
        return 0
    if len(argv) == 3 and argv[0] == "lookup":
        print(json.dumps(lookup(argv[1], argv[2]), sort_keys=True,
                         default=lambda b: b.hex()))
        return 0
    print("usage: mmdb.py meta FILE | mmdb.py lookup FILE IP", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
