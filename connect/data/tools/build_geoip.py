#!/usr/bin/env python3
"""Compile connect/data/geoip/test-networks.csv into the synthetic test GeoIP DB.

Writes (all byte-deterministic for a fixed --epoch):
  <out>/geoip.mmdb   combined DB in GeoLite2-ASN layout (see geoip_compile.py):
                       autonomous_system_number = AS number (0 = unknown)
                       autonomous_system_organization = ISO country ("" = unknown)
  <out>/geoip.blobl  map geoip_meta -> {"epoch": N, "entries": M}
                     map geoip_class: address -> "g" (global: look it up), "s"
                       (special-purpose: skip) or null (decide with the full
                       rule in processors/geoip.yaml). A literal keyed by a cheap
                       bucket of the address text; independent of the DB.
  <out>/geoip.epoch  N (decimal unix seconds)

The CSV is first compiled into a GeoLite2-Country and a GeoLite2-ASN DB in
memory, which geoip_compile.py then merges exactly as it merges real DBs.
M is the number of CSV networks after the coverage rule is expanded.
as_org is kept in the intermediate ASN DB only (documentation).
CSV format and the coverage rule are documented in the CSV header.

Usage: python3 connect/data/tools/build_geoip.py [--out DIR] [--epoch N] [--src CSV]
"""

from __future__ import annotations

import argparse
import csv
import ipaddress
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import geoip_compile  # noqa: E402
import mmdb  # noqa: E402

SRC = "connect/data/geoip/test-networks.csv"
HEADER = ["network", "country", "asn", "as_org"]
DESCRIPTION = ("sanzu SYNTHETIC TEST DATA, not real GeoIP data "
               "(connect/data/geoip/test-networks.csv)")
COVERAGE = "public-v4/8"
COVERAGE_SKIP = {0, 10, 127}  # plus 224-255
CC_RE = re.compile(r"^[A-Z]{2}$")


class InputError(Exception):
    pass


def _country(cc: str, where: str) -> str:
    if cc and not CC_RE.match(cc):
        raise InputError(f"{where}: country {cc!r} is not an upper-case ISO 3166 alpha-2 code")
    return cc


def _asn(s: str, where: str) -> int | None:
    if s == "":
        return None
    if not s.isdigit() or not 1 <= int(s) <= 0xFFFFFFFF:
        raise InputError(f"{where}: asn {s!r} is not a number in 1..4294967295")
    return int(s)


def parse(path: str) -> list[tuple[ipaddress._BaseNetwork, str, int | None, str]]:
    """Return [(network, country, asn, org)] with the coverage rule expanded."""
    rows: dict = {}
    coverage = None
    header_seen = False
    with open(path, newline="", encoding="utf-8") as f:
        lines = [(n, l) for n, l in enumerate(f, 1)
                 if l.strip() and not l.lstrip().startswith("#")]
    for n, fields in zip((n for n, _ in lines), csv.reader(l for _, l in lines)):
        where = f"{path}:{n}"
        fields = [x.strip() for x in fields]
        if not header_seen:
            if fields != HEADER:
                raise InputError(f"{where}: header must be {','.join(HEADER)}")
            header_seen = True
            continue
        if len(fields) != 4:
            raise InputError(f"{where}: want 4 fields, got {len(fields)}")
        net_s, cc, asn_s, org = fields
        for x in fields:
            if "|" in x:
                raise InputError(f"{where}: field {x!r} contains '|'")
        if net_s == COVERAGE:
            if coverage is not None:
                raise InputError(f"{where}: {COVERAGE} given twice")
            codes = cc.split()
            if not codes:
                raise InputError(f"{where}: {COVERAGE} needs at least one country code")
            for c in codes:
                _country(c, where)
            base = _asn(asn_s, where)
            if base is None or base + 223 > 0xFFFFFFFF:
                raise InputError(f"{where}: {COVERAGE} needs a base asn")
            coverage = (codes, base, org, where)
            continue
        try:
            net = ipaddress.ip_network(net_s, strict=True)
        except ValueError as e:
            raise InputError(f"{where}: bad network {net_s!r}: {e}") from None
        cc = _country(cc, where)
        asn = _asn(asn_s, where)
        if not cc and asn is None:
            raise InputError(f"{where}: {net_s}: needs a country, an asn or both")
        if org and asn is None:
            raise InputError(f"{where}: {net_s}: as_org without asn")
        if net in rows:
            raise InputError(f"{where}: duplicate network {net}")
        rows[net] = (cc, asn, org)
    if not header_seen:
        raise InputError(f"{path}: no header row")
    if coverage is not None:
        codes, base, tmpl, where = coverage
        for o in range(1, 224):
            if o in COVERAGE_SKIP:
                continue
            net = ipaddress.ip_network(f"{o}.0.0.0/8")
            if net in rows:
                continue
            cc = codes[o % len(codes)]
            asn = base + o
            try:
                org = tmpl.format(asn=asn, cc=cc)
            except (KeyError, IndexError, ValueError) as e:
                raise InputError(f"{where}: bad as_org template: {e}") from None
            rows[net] = (cc, asn, org)

    def key(net):  # ascending prefix length in the writer's IPv6 tree, then address
        plen = net.prefixlen + (96 if net.version == 4 else 0)
        return (plen, net.version, int(net.network_address))
    return [(net, *rows[net]) for net in sorted(rows, key=key)]


# Special-purpose ranges (plan: geoip miss semantics), by first IPv4 octet and
# by the first two hex digits of an expanded IPv6 address. "p" = partly special.
V4_SPECIAL = {0, 10, 127, *range(224, 256)}
V4_PARTIAL = {100, 169, 172, 192, 198}
V6_SPECIAL = {"fc", "fd", "ff"}
V6_PARTIAL = {"00", "fe"}


def v4_buckets(octet: int) -> list[str]:
    """Keys a normalized "::ffff:a.b.c.d" yields for first octet a: text[6:10]."""
    if octet < 10:
        return [f":{octet}.{d}" for d in range(10)]
    if octet < 100:
        return [f":{octet}."]
    return [f":{octet}"]


def class_map() -> str:
    """Bloblang map geoip_class (see module doc). Keys are get() paths: "." is
    written unescaped here and escaped as "~1" by the caller."""
    keys = []
    for o in range(256):
        if o in V4_PARTIAL:
            continue
        c = "s" if o in V4_SPECIAL else "g"
        keys += [(k, c) for k in v4_buckets(o)]
    for h in range(256):
        k = f"{h:02x}"
        if k not in V6_PARTIAL:
            keys.append((k, "s" if k in V6_SPECIAL else "g"))
    lines = [", ".join(f'"{k}": "{c}"' for k, c in keys[i:i + 12]) for i in range(0, len(keys), 12)]
    return ("# address -> \"g\" global, \"s\" special-purpose, null = apply the full rule.\n"
            "# Bucket: \"::ffff:a.b.c.d\" -> text[6:10] (\".\" escaped as \"~1\"), else text[0:2].\n"
            "map geoip_class {\n  root = {\n    " + ",\n    ".join(lines) + "\n  }.get(if this.has_prefix(\"::ffff:\") "
            "{ this.slice(6, 10).replace_all(\".\", \"~1\") } else { this.slice(0, 2) })\n}\n")


def build(src: str, out: str, epoch: int) -> None:
    rows = parse(src)
    country = mmdb.Writer("GeoLite2-Country", DESCRIPTION, epoch)
    asn = mmdb.Writer("GeoLite2-ASN", DESCRIPTION, epoch)
    for net, cc, num, org in rows:
        if cc:
            country.insert(str(net), {"country": {"iso_code": cc}})
        if num is not None:
            asn.insert(str(net), {"autonomous_system_number": num,
                                  "autonomous_system_organization": org})
    combined, _ = geoip_compile.compile_dbs(
        mmdb.Reader(buf=country.to_bytes()), mmdb.Reader(buf=asn.to_bytes()),
        epoch, DESCRIPTION)
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "geoip.mmdb"), "wb") as f:
        f.write(combined)
    with open(os.path.join(out, "geoip.blobl"), "w", encoding="utf-8") as f:
        f.write("# Generated by connect/data/tools/build_geoip.py from "
                f"{SRC}. Do not edit.\n"
                "# SYNTHETIC TEST DATA: geoip.mmdb next to this file is not real GeoIP data.\n"
                "map geoip_meta {\n"
                f'  root = {{"epoch": {epoch}, "entries": {len(rows)}}}\n'
                "}\n\n" + class_map())
    with open(os.path.join(out, "geoip.epoch"), "w", encoding="utf-8") as f:
        f.write(f"{epoch}\n")


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", default="connect/data/gen")
    p.add_argument("--epoch", type=int,
                   default=int(os.environ.get("SOURCE_DATE_EPOCH") or time.time()))
    p.add_argument("--src", default=SRC)
    a = p.parse_args(argv)
    try:
        build(a.src, a.out, a.epoch)
    except (InputError, OSError, ValueError) as e:
        print(f"build_geoip: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
