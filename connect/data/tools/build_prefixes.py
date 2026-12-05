#!/usr/bin/env python3
"""Compile connect/data/prefixes.csv into connect/data/gen/prefixes.* (stdlib only).

Usage: python3 connect/data/tools/build_prefixes.py [--out DIR] [--epoch N] [--src CSV]

Outputs (byte-deterministic for a fixed epoch):
  prefixes.mmdb   GeoLite2-ASN layout, read by geoip_asn() in connect/processors/prefix.yaml:
                    own prefix                     -> {autonomous_system_number: 1,
                                                       autonomous_system_organization: "name|site|role|tenant"}
                    private range, no own prefix   -> {autonomous_system_number: 2,
                                                       autonomous_system_organization: ""}
                    anything else                  -> not found (reader returns number 0)
  prefixes.blobl  `map prefixes_meta` -> {"epoch": N, "entries": M}
  prefixes.epoch  N (decimal unix seconds)

Longest-prefix match: the writer lets later inserts override overlapping space, so the
private markers go in first and own prefixes follow in ascending prefix length.
Exits 1 with a message on invalid input: bad header, bad prefix, host bits set,
duplicate prefix, empty name, '|' in a field, wrong column count.
"""

from __future__ import annotations

import argparse
import csv
import ipaddress
import os
import sys
import time

sys.dont_write_bytecode = True  # no __pycache__ next to the sources
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import mmdb  # noqa: E402

HEADER = ["prefix", "name", "site", "role", "tenant"]
# Private ranges (plan, miss semantics): an address here that matches no own prefix is a miss.
PRIVATE = ["10.0.0.0/8", "100.64.0.0/10", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"]
OWN, PRIVATE_NO_OWN = 1, 2
DEFAULT_SRC = "connect/data/prefixes.csv"


class InputError(Exception):
    pass


def read_prefixes(path: str) -> list[tuple[ipaddress.IPv6Network, str, list[str]]]:
    """Return [(normalized v6 network, original text, [name, site, role, tenant])]."""
    rows = []
    seen: dict[ipaddress.IPv6Network, int] = {}
    header_seen = False
    with open(path, newline="", encoding="utf-8") as f:
        for lineno, row in enumerate(csv.reader(f), 1):
            if not row or (len(row) == 1 and not row[0].strip()):
                continue
            if row[0].lstrip().startswith("#"):
                continue
            where = f"{path}:{lineno}"
            row = [c.strip() for c in row]
            if not header_seen:
                if row != HEADER:
                    raise InputError(f"{where}: header must be {','.join(HEADER)}, got {','.join(row)}")
                header_seen = True
                continue
            if len(row) != len(HEADER):
                raise InputError(f"{where}: want {len(HEADER)} columns, got {len(row)}")
            text, fields = row[0], row[1:]
            try:
                ipaddress.ip_network(text, strict=False)
            except ValueError:
                raise InputError(f"{where}: bad prefix {text!r}") from None
            try:
                net = mmdb._to_v6_network(text)
            except ValueError:
                raise InputError(f"{where}: prefix {text!r} has host bits set") from None
            if net in seen:
                raise InputError(f"{where}: duplicate prefix {text!r} (first on line {seen[net]})")
            seen[net] = lineno
            if not fields[0]:
                raise InputError(f"{where}: name is empty")
            for col, v in zip(HEADER[1:], fields):
                if "|" in v:
                    raise InputError(f"{where}: {col} {v!r} contains '|'")
            rows.append((net, text, fields))
    if not header_seen:
        raise InputError(f"{path}: no header line ({','.join(HEADER)})")
    return rows


def build(rows, epoch: int) -> mmdb.Writer:
    w = mmdb.Writer("GeoLite2-ASN", "sanzu own prefixes (connect/data/prefixes.csv)", epoch)
    for p in PRIVATE:
        w.insert(p, {"autonomous_system_number": PRIVATE_NO_OWN, "autonomous_system_organization": ""})
    # ascending prefix length in the shared v6 tree (IPv4 /n == /96+n), then address
    for net, _, fields in sorted(rows, key=lambda r: (r[0].prefixlen, int(r[0].network_address))):
        w.insert(str(net), {"autonomous_system_number": OWN,
                            "autonomous_system_organization": "|".join(fields)})
    return w


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="connect/data/gen")
    ap.add_argument("--epoch", type=int,
                    default=int(os.environ.get("SOURCE_DATE_EPOCH") or time.time()))
    ap.add_argument("--src", default=DEFAULT_SRC)
    a = ap.parse_args(argv)
    try:
        rows = read_prefixes(a.src)
    except (InputError, OSError) as e:
        print(f"build_prefixes: {e}", file=sys.stderr)
        return 1
    os.makedirs(a.out, exist_ok=True)
    build(rows, a.epoch).write(os.path.join(a.out, "prefixes.mmdb"))
    with open(os.path.join(a.out, "prefixes.blobl"), "w", encoding="utf-8", newline="\n") as f:
        f.write("# Generated by connect/data/tools/build_prefixes.py from connect/data/prefixes.csv.\n"
                "# Do not edit; run connect/data/build. Lookup data is in prefixes.mmdb.\n"
                "map prefixes_meta {\n"
                f'  root = {{"epoch": {a.epoch}, "entries": {len(rows)}}}\n'
                "}\n")
    with open(os.path.join(a.out, "prefixes.epoch"), "w", encoding="utf-8", newline="\n") as f:
        f.write(f"{a.epoch}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
