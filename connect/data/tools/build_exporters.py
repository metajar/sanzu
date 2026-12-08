#!/usr/bin/env python3
"""Compile connect/data/exporters.csv into connect/data/gen/exporters.{blobl,epoch}.

Source: CSV with header `address,name,site,role,sampling_rate` (the older
`address,name,site,role` header is still accepted and means no rates); `#`
comment lines and blank lines are ignored. One row per exporter (the flow's
sampler/agent address). sampling_rate is empty (not set) or an integer
1..4294967295: the rate enrich_exporter applies when a flow reports 0.

Output (byte-deterministic for a fixed --epoch):
  gen/exporters.blobl  `map exporters_lookup` -> literal object
                         {"<address as normalize emits it>": "name|site|role|rate", ...}
                         (rate '' when not set)
  gen/exporters_meta.blobl `map exporters_meta` -> {"epoch": N, "entries": M}
  gen/exporters.epoch  N (decimal unix seconds) + newline

Address keys match connect/pipeline.yaml normalize: IPv4 as ::ffff:a.b.c.d,
IPv6 fully expanded lowercase. An IPv4 exporter also gets the expanded
::ffff:xxxx:xxxx key, which is what normalize emits when an exporter reports
its IPv4 address as a 16-byte IPv4-mapped IPv6 address.

Exits non-zero with a message on invalid input (bad address, duplicate
address, '|' or control characters in a field, missing name, bad sampling_rate).
"""
import argparse
import csv
import io
import ipaddress
import json
import os
import sys
import time

NAME = "exporters"
SOURCE = "connect/data/exporters.csv"
HEADER = ["address", "name", "site", "role", "sampling_rate"]
OPTIONAL = 1  # trailing columns an older header may omit (sampling_rate)
MAX_RATE = 2**32 - 1  # NetFlow/IPFIX/sFlow sampling intervals are 32-bit


def fail(msg):
    # prefixed with the running builder's name (build_interfaces imports these helpers)
    sys.exit(f"{os.path.basename(sys.argv[0])}: {msg}")


def address_keys(text, where):
    """Normalize an address to the keys normalize can emit for it."""
    try:
        ip = ipaddress.ip_address(text.strip())
    except ValueError:
        fail(f"{where}: invalid IP address {text!r}")
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip.version == 4:
        mapped = ipaddress.IPv6Address("::ffff:" + str(ip))
        return [f"::ffff:{ip}", hex_groups(mapped)]
    return [hex_groups(ip)]


def hex_groups(ip):
    """Eight lowercase 4-digit hex groups, as normalize renders 16-byte addresses."""
    h = ip.packed.hex()
    return ":".join(h[i:i + 4] for i in range(0, 32, 4))


def check_field(value, column, where):
    if "|" in value:
        fail(f"{where}: {column} contains '|' (reserved as value separator)")
    if any(ord(c) < 0x20 or ord(c) == 0x7F for c in value):
        fail(f"{where}: {column} contains a control character")
    return value


def read_rows(path, header=HEADER, optional=0):
    """Yield (where, fields) per data row. The header may omit the last
    `optional` columns; rows then have that many fewer fields and are padded
    with '' so callers always get len(header) fields."""
    try:
        with open(path, encoding="utf-8", newline="") as f:
            lines = f.read().splitlines()
    except OSError as e:
        fail(f"cannot read {path}: {e}")
    data = [(n, l) for n, l in enumerate(lines, 1) if l.strip() and not l.lstrip().startswith("#")]
    if not data:
        fail(f"{path}: missing header {','.join(header)}")
    rows = list(csv.reader(io.StringIO("\n".join(l for _, l in data))))
    got = [h.strip() for h in rows[0]]
    if not any(got == header[:len(header) - k] for k in range(optional + 1)):
        fail(f"{path}:{data[0][0]}: header must be {','.join(header)}, got {','.join(rows[0])}")
    width = len(got)
    for (lineno, _), row in zip(data[1:], rows[1:]):
        where = f"{path}:{lineno}"
        if len(row) != width:
            fail(f"{where}: want {width} fields, got {len(row)}")
        yield where, [c.strip() for c in row] + [""] * (len(header) - width)


def check_rate(value, where):
    """'' (not set) or a decimal integer 1..MAX_RATE; returned as its canonical string."""
    if value == "":
        return ""
    if not value.isascii() or not value.isdigit() or not 1 <= int(value) <= MAX_RATE:
        fail(f"{where}: sampling_rate must be empty or an integer 1..{MAX_RATE}, got {value!r}")
    return str(int(value))


def build(src):
    table = {}
    rows = 0
    for where, (address, name, site, role, rate) in read_rows(src, optional=OPTIONAL):
        if not name:
            fail(f"{where}: name is empty")
        value = "|".join(check_field(v, c, where) for v, c in zip((name, site, role), HEADER[1:]))
        value += "|" + check_rate(rate, where)
        for key in address_keys(address, where):
            if key in table:
                fail(f"{where}: duplicate exporter address {address}")
            table[key] = value
        rows += 1
    return table, rows


def render(table, rows, epoch):
    q = lambda s: json.dumps(s, ensure_ascii=False)
    entries = ",\n".join(f"    {q(k)}: {q(v)}" for k, v in sorted(table.items()))
    return (
        f"# GENERATED by connect/data/tools/build_{NAME}.py from {SOURCE}. Do not edit;\n"
        "# edit the source and run connect/data/build.\n"
        f"# Values: \"name|site|role|rate\" (rate '' when not set). Input: the get() path of the key, with \"~\" -> \"~0\" and \".\" -> \"~1\" escaped; returns the value or null.\n"
        "# Keys: exporter_address as normalize emits it.\n"
        f"map {NAME}_lookup {{\n"
        "  root = {\n"
        f"{entries}\n"
        "  }.get(this)\n"
        "}\n"
    )


def render_meta(rows, epoch):
    # Kept in its own file so a mapping that only needs the epoch (the catch
    # fallback) does not parse the whole lookup literal a second time.
    return (
        f"# GENERATED by connect/data/tools/build_{NAME}.py from {SOURCE}. Do not edit.\n"
        f"map {NAME}_meta {{\n"
        f'  root = {{"epoch": {epoch}, "entries": {rows}}}\n'
        "}\n"
    )


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--out", default="connect/data/gen")
    p.add_argument("--epoch", type=int, default=None)
    p.add_argument("--src", default=SOURCE, help=argparse.SUPPRESS)
    a = p.parse_args()
    epoch = a.epoch if a.epoch is not None else int(os.environ.get("SOURCE_DATE_EPOCH") or time.time())
    if epoch < 0:
        fail("--epoch must be >= 0")
    table, rows = build(a.src)
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, f"{NAME}.blobl"), "w", encoding="utf-8", newline="\n") as f:
        f.write(render(table, rows, epoch))
    with open(os.path.join(a.out, f"{NAME}_meta.blobl"), "w", encoding="utf-8", newline="\n") as f:
        f.write(render_meta(rows, epoch))
    with open(os.path.join(a.out, f"{NAME}.epoch"), "w", encoding="utf-8", newline="\n") as f:
        f.write(f"{epoch}\n")


if __name__ == "__main__":
    main()
