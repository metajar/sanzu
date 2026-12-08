"""Unit tests for geoip_compile.py (stdlib unittest).

Run from the repo root: python3 -m unittest connect/data/tools/test_geoip_compile.py
"""

import ipaddress
import os
import random
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import geoip_compile  # noqa: E402
import mmdb  # noqa: E402


def cc(code):
    return {"country": {"iso_code": code, "names": {"en": code}}}


def asn(n, org="org"):
    return {"autonomous_system_number": n, "autonomous_system_organization": org}


COUNTRY = [("0.0.0.0/1", cc("US")), ("198.51.0.0/16", cc("GB")),
           ("198.51.100.0/24", cc("FR")), ("2001:db8::/32", cc("DE")),
           ("3fff::/20", cc("SE"))]
ASN = [("198.0.0.0/8", asn(64500)), ("198.51.100.128/25", asn(64501)),
       ("2001:db8:1::/48", asn(64502)), ("2400::/12", asn(64503))]


def build(kind, nets, epoch):
    w = mmdb.Writer(kind, "t", epoch)
    for n, r in nets:
        w.insert(n, r)
    return mmdb.Reader(buf=w.to_bytes())


class CompileTest(unittest.TestCase):
    def setUp(self):
        self.c = build("GeoLite2-Country", COUNTRY, 100)
        self.a = build("GeoLite2-ASN", ASN, 200)
        buf, self.entries = geoip_compile.compile_dbs(self.c, self.a, 300, "t")
        self.o = mmdb.Reader(buf=buf)

    def want(self, ip):
        c, a = self.c.lookup(ip), self.a.lookup(ip)
        w = ((c or {}).get("country", {}).get("iso_code", ""),
             (a or {}).get("autonomous_system_number", 0))
        return None if w == ("", 0) else w

    def got(self, ip):
        r = self.o.lookup(ip)
        return None if r is None else (r["autonomous_system_organization"],
                                       r["autonomous_system_number"])

    def test_layout_and_meta(self):
        m = self.o.metadata
        self.assertEqual(m["database_type"], "GeoLite2-ASN")
        self.assertEqual(m["build_epoch"], 300)
        self.assertEqual(self.o.lookup("198.51.100.200"),
                         {"autonomous_system_number": 64501,
                          "autonomous_system_organization": "FR"})

    def test_cases(self):
        self.assertEqual(self.got("198.51.100.7"), ("FR", 64500))
        self.assertEqual(self.got("198.51.100.200"), ("FR", 64501))
        self.assertEqual(self.got("::ffff:198.51.100.200"), ("FR", 64501))
        self.assertEqual(self.got("198.52.0.1"), ("", 64500))      # ASN only
        self.assertEqual(self.got("1.2.3.4"), ("US", 0))            # country only
        self.assertEqual(self.got("2001:db8:1::1"), ("DE", 64502))
        self.assertEqual(self.got("2400::1"), ("", 64503))
        self.assertIsNone(self.got("200.1.1.1"))
        self.assertIsNone(self.got("2600::1"))

    def test_random_addresses_match_sources(self):
        rnd = random.Random(1)
        ips = [str(ipaddress.IPv4Address(rnd.getrandbits(32))) for _ in range(500)]
        ips += [str(ipaddress.IPv4Address(0xC6336400 | rnd.getrandbits(8))) for _ in range(100)]
        ips += [str(ipaddress.IPv6Address((0x20010db8 << 96) | rnd.getrandbits(96 - 16 * rnd.randint(0, 1))))
                for _ in range(100)]
        for ip in ips:
            self.assertEqual(self.got(ip), self.want(ip), ip)

    def test_deterministic_and_rejects_wrong_types(self):
        b1, _ = geoip_compile.compile_dbs(self.c, self.a, 300, "t")
        b2, _ = geoip_compile.compile_dbs(build("GeoLite2-Country", COUNTRY, 100),
                                          build("GeoLite2-ASN", ASN, 200), 300, "t")
        self.assertEqual(b1, b2)
        self.assertRaises(ValueError, geoip_compile.compile_dbs, self.a, self.a, 1, "t")
        self.assertRaises(ValueError, geoip_compile.compile_dbs, self.c, self.c, 1, "t")

    def test_cli_default_epoch_is_max(self):
        with tempfile.TemporaryDirectory() as d:
            cp, ap, op = (os.path.join(d, n) for n in ("c.mmdb", "a.mmdb", "o.mmdb"))
            with open(cp, "wb") as f:
                f.write(self.c.buf)
            with open(ap, "wb") as f:
                f.write(self.a.buf)
            out = subprocess.run([sys.executable, os.path.join(HERE, "geoip_compile.py"),
                                  cp, ap, op], check=True, capture_output=True, text=True)
            self.assertEqual(out.stdout.strip(), "200")
            self.assertEqual(mmdb.metadata(op)["build_epoch"], 200)
            r = subprocess.run([sys.executable, os.path.join(HERE, "geoip_compile.py"),
                                ap, cp, op], capture_output=True, text=True)
            self.assertNotEqual(r.returncode, 0)


if __name__ == "__main__":
    unittest.main()
