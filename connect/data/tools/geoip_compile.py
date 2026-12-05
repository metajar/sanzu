#!/usr/bin/env python3
"""Merge a country DB and an ASN DB into the one combined DB enrich_geoip reads.

Usage: python3 connect/data/tools/geoip_compile.py COUNTRY.mmdb ASN.mmdb OUT.mmdb
           [--epoch N] [--description TEXT]

Inputs: any MaxMind DB country DB (GeoLite2-Country, GeoIP2-Country,
GeoLite2-City, GeoIP2-Enterprise, DBIP-Country-Lite, DBIP-City-Lite: the
`country.iso_code` field) and ASN DB (GeoLite2-ASN, GeoIP2-ISP,
DBIP-ASN-Lite: `autonomous_system_number`).

Output: database_type "GeoLite2-ASN", so Connect/Bento `geoip_asn` reads it in
one call per address:
    autonomous_system_number       AS number (0 = unknown)
    autonomous_system_organization ISO 3166 alpha-2 country ("" = unknown)
Space where both are unknown has no record (a clean miss).

How: both search trees are walked in parallel from the root (the union of the
two binary tries); a network is emitted wherever either side's record
changes, and sibling networks with the same (asn, country) are merged. Alias
subtrees (paths other than ::/96 that lead to the IPv4 subtree, e.g.
::ffff:0:0/96, 2001::/32, 2002::/16) are not walked again: they point at the
output's own IPv4 subtree. Byte-deterministic for fixed inputs and epoch.

The build epoch defaults to max(build_epoch of the inputs) and is printed on
stdout.
"""

from __future__ import annotations

import argparse
import os
import sys
from array import array

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mmdb  # noqa: E402

COUNTRY_TYPES = {"GeoLite2-Country", "GeoIP2-Country", "GeoLite2-City",
                 "GeoIP2-Enterprise", "DBIP-Country-Lite", "DBIP-City-Lite"}
ASN_TYPES = {"GeoLite2-ASN", "GeoIP2-ISP", "DBIP-ASN-Lite (compat=GeoLite2-ASN)"}
OUT_TYPE = "GeoLite2-ASN"
_ALIAS = -(1 << 62)


def _country_of(rec) -> str:
    c = rec.get("country") if isinstance(rec, dict) else None
    cc = c.get("iso_code", "") if isinstance(c, dict) else ""
    return cc if isinstance(cc, str) else ""


def _asn_of(rec) -> int:
    n = rec.get("autonomous_system_number", 0) if isinstance(rec, dict) else 0
    return n if isinstance(n, int) and 0 <= n <= 0xFFFFFFFF else 0


def merge(country: mmdb.Reader, asn: mmdb.Reader):
    """Return (left, right, data, entries) for mmdb.assemble()."""
    for r in (country, asn):
        if r.metadata.get("ip_version") != 6:
            raise ValueError("geoip_compile: input DBs must be IPv6 trees (ip_version 6)")
    na, nb = country.node_count, asn.node_count
    v4a, v4b = country.ipv4_start, asn.ipv4_start
    cha, chb = country.children, asn.children
    cc_cache: dict[int, str] = {}
    as_cache: dict[int, int] = {}
    offsets: dict[tuple[int, str], int] = {}
    data = bytearray()
    left, right = array("q"), array("q")
    v4 = [None]

    def leaf(a: int, b: int) -> int:
        if a > na:
            cc = cc_cache.get(a)
            if cc is None:
                cc = cc_cache[a] = _country_of(country.record(a))
        else:
            cc = ""
        if b > nb:
            n = as_cache.get(b)
            if n is None:
                n = as_cache[b] = _asn_of(asn.record(b))
        else:
            n = 0
        if not cc and not n:
            return mmdb.EMPTY
        key = (n, cc)
        off = offsets.get(key)
        if off is None:
            off = offsets[key] = len(data)
            data.extend(mmdb.encode({"autonomous_system_number": n,
                                     "autonomous_system_organization": cc}))
        return mmdb.data_ref(off)

    def walk(a: int, b: int, depth: int, zero: bool) -> int:
        an, bn = a < na, b < nb
        if not an and not bn:
            return leaf(a, b)
        if not (zero and depth == 96) and ((an and a == v4a) or (bn and b == v4b)):
            return _ALIAS
        la, ra = cha(a) if an else (a, a)
        lb, rb = chb(b) if bn else (b, b)
        lo = walk(la, lb, depth + 1, zero)
        if zero and depth == 95:
            v4[0] = lo
        hi = walk(ra, rb, depth + 1, False)
        if lo == hi and lo < 0:
            return lo
        left.append(lo)
        right.append(hi)
        return len(left) - 1

    old = sys.getrecursionlimit()
    sys.setrecursionlimit(max(old, 1000))
    root = walk(0, 0, 0, True)
    sys.setrecursionlimit(old)
    if root < 0:  # whole space is one record (or empty): still need a root node
        left.append(root)
        right.append(root)
    # post-order ids -> reversed so the root (allocated last) is node 0
    n = len(left)
    alias = v4[0] if v4[0] is not None else mmdb.EMPTY

    def fix(v: int) -> int:
        if v == _ALIAS:
            v = alias
        return n - 1 - v if v >= 0 else v

    out_l, out_r = array("q", bytes(8 * n)), array("q", bytes(8 * n))
    entries = 0
    for i in range(n):
        lo, hi = fix(left[i]), fix(right[i])
        out_l[n - 1 - i], out_r[n - 1 - i] = lo, hi
        entries += (lo <= -2 and left[i] != _ALIAS) + (hi <= -2 and right[i] != _ALIAS)
    return out_l, out_r, bytes(data), entries


def compile_dbs(country: mmdb.Reader, asn: mmdb.Reader, epoch: int,
                description: str) -> tuple[bytes, int]:
    for r, ok, what in ((country, COUNTRY_TYPES, "country"), (asn, ASN_TYPES, "ASN")):
        t = r.metadata.get("database_type")
        if t not in ok:
            raise ValueError(f"geoip_compile: {what} DB has database_type {t!r}, "
                             f"want one of {sorted(ok)}")
    left, right, data, entries = merge(country, asn)
    return mmdb.assemble(left, right, data, OUT_TYPE, description, epoch), entries


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("country")
    p.add_argument("asn")
    p.add_argument("out")
    p.add_argument("--epoch", type=int, help="default: max(build_epoch of inputs)")
    p.add_argument("--description", help="default: names the input DB types")
    a = p.parse_args(argv)
    try:
        c, n = mmdb.Reader(a.country), mmdb.Reader(a.asn)
        epoch = a.epoch if a.epoch is not None else max(
            int(c.metadata.get("build_epoch", 0)), int(n.metadata.get("build_epoch", 0)))
        desc = a.description or ("sanzu combined GeoIP: country from %s, ASN from %s"
                                 % (c.metadata.get("database_type"),
                                    n.metadata.get("database_type")))
        out, entries = compile_dbs(c, n, epoch, desc)
        tmp = a.out + ".tmp"
        with open(tmp, "wb") as f:
            f.write(out)
        os.replace(tmp, a.out)
    except (ValueError, OSError, KeyError) as e:
        print(f"geoip_compile: {e}", file=sys.stderr)
        return 1
    print(f"geoip_compile: wrote {a.out} ({entries} networks, epoch {epoch})", file=sys.stderr)
    print(epoch)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
