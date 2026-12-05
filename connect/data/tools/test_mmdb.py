"""Unit tests for mmdb.py (stdlib unittest).

Run from the repo root: python3 -m unittest connect/data/tools/test_mmdb.py
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import mmdb  # noqa: E402

US = {"country": {"iso_code": "US", "names": {"en": "United States"}}}
GB = {"country": {"iso_code": "GB"}}
DE = {"country": {"iso_code": "DE"}}


class MmdbTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def build(self, inserts, name="t.mmdb", **kw):
        args = dict(database_type="GeoLite2-Country", description="test data",
                    build_epoch=1700000000)
        args.update(kw)
        w = mmdb.Writer(**args)
        for net, rec in inserts:
            w.insert(net, rec)
        path = os.path.join(self.tmp.name, name)
        w.write(path)
        return path

    def test_ipv4_dotted_and_mapped(self):
        p = self.build([("198.51.100.0/24", US)])
        self.assertEqual(mmdb.lookup(p, "198.51.100.7"), US)
        self.assertEqual(mmdb.lookup(p, "::ffff:198.51.100.7"), US)
        self.assertEqual(mmdb.lookup(p, "::ffff:c633:6407"), US)
        self.assertIsNone(mmdb.lookup(p, "198.51.101.7"))

    def test_ipv6(self):
        p = self.build([("2001:db8::/32", DE), ("198.51.100.0/24", US)])
        self.assertEqual(mmdb.lookup(p, "2001:db8::1"), DE)
        self.assertEqual(mmdb.lookup(p, "2001:db8:ffff::1"), DE)
        self.assertIsNone(mmdb.lookup(p, "2001:db9::1"))

    def test_mapped_v6_insert_is_ipv4(self):
        p = self.build([("::ffff:203.0.113.0/120", GB)])
        self.assertEqual(mmdb.lookup(p, "203.0.113.1"), GB)
        self.assertEqual(mmdb.lookup(p, "::ffff:203.0.113.1"), GB)

    def test_more_specific_inserted_later_wins(self):
        # documented contract: later inserts override overlapping space, so
        # longest-prefix match = insert in ascending prefix-length order
        p = self.build([("198.51.0.0/16", US), ("198.51.100.0/24", GB),
                        ("2001:db8::/32", US), ("2001:db8:1::/48", DE)])
        self.assertEqual(mmdb.lookup(p, "198.51.100.1"), GB)
        self.assertEqual(mmdb.lookup(p, "198.51.99.1"), US)
        self.assertEqual(mmdb.lookup(p, "198.51.101.1"), US)
        self.assertEqual(mmdb.lookup(p, "::ffff:198.51.100.1"), GB)
        self.assertEqual(mmdb.lookup(p, "2001:db8:1::5"), DE)
        self.assertEqual(mmdb.lookup(p, "2001:db8:2::5"), US)

    def test_later_larger_network_overrides(self):
        p = self.build([("198.51.100.0/24", GB), ("198.51.0.0/16", US)])
        self.assertEqual(mmdb.lookup(p, "198.51.100.1"), US)

    def test_later_smaller_network_carves_hole(self):
        p = self.build([("10.0.0.0/8", US), ("10.1.2.0/24", GB), ("10.1.0.0/16", DE)])
        self.assertEqual(mmdb.lookup(p, "10.1.2.3"), DE)
        self.assertEqual(mmdb.lookup(p, "10.2.0.1"), US)

    def test_default_routes(self):
        p = self.build([("0.0.0.0/0", US), ("::/0", DE)])
        # ::/0 inserted later covers IPv4 space too (::/96 and the alias)
        self.assertEqual(mmdb.lookup(p, "1.2.3.4"), DE)
        p = self.build([("::/0", DE), ("0.0.0.0/0", US)])
        self.assertEqual(mmdb.lookup(p, "1.2.3.4"), US)
        self.assertEqual(mmdb.lookup(p, "::ffff:1.2.3.4"), US)
        self.assertEqual(mmdb.lookup(p, "2001:db8::1"), DE)

    def test_empty_db_misses(self):
        p = self.build([])
        self.assertIsNone(mmdb.lookup(p, "1.2.3.4"))
        self.assertIsNone(mmdb.lookup(p, "2001:db8::1"))

    def test_types_round_trip(self):
        rec = {"s": "héllo", "u16": 65535, "u32": 65536, "u64": 1 << 40,
               "zero": 0, "t": True, "f": False, "arr": [1, "a", {"k": "v"}],
               "nested": {"a": {"b": ["x"]}}, "long": "x" * 70000}
        p = self.build([("192.0.2.0/24", rec)])
        self.assertEqual(mmdb.lookup(p, "192.0.2.1"), rec)

    def test_uint_widths(self):
        self.assertEqual(mmdb.encode(65535)[0] >> 5, mmdb.T_UINT16)
        self.assertEqual(mmdb.encode(65536)[0] >> 5, mmdb.T_UINT32)
        self.assertEqual(mmdb.encode(1 << 32)[1] + 7, mmdb.T_UINT64)
        self.assertRaises(ValueError, mmdb.encode, -1)

    def test_record_sizes(self):
        for rs in (24, 28, 32):
            p = self.build([("198.51.100.0/24", US), ("2001:db8::/32", DE)],
                           name=f"rs{rs}.mmdb", record_size=rs)
            self.assertEqual(mmdb.metadata(p)["record_size"], rs)
            self.assertEqual(mmdb.lookup(p, "198.51.100.1"), US)
            self.assertEqual(mmdb.lookup(p, "2001:db8::1"), DE)
            self.assertIsNone(mmdb.lookup(p, "8.8.8.8"))

    def test_dedup(self):
        nets = [f"10.{i}.0.0/16" for i in range(200)]
        p1 = self.build([(n, US) for n in nets[:1]], name="one.mmdb")
        p2 = self.build([(n, US) for n in nets], name="many.mmdb")
        enc = len(mmdb.encode(US))

        def data_len(p):
            m = mmdb.metadata(p)
            size = os.path.getsize(p)
            tree = m["node_count"] * m["record_size"] // 4
            with open(p, "rb") as f:
                meta_at = f.read().rfind(mmdb.METADATA_MARKER)
            self.assertLess(tree, size)
            return meta_at - tree - 16

        self.assertEqual(data_len(p1), enc)
        self.assertEqual(data_len(p2), enc)
        self.assertEqual(mmdb.lookup(p2, "10.199.1.1"), US)
        # key order does not defeat dedup
        p3 = self.build([("10.0.0.0/16", {"a": 1, "b": 2}),
                         ("10.1.0.0/16", {"b": 2, "a": 1})], name="ord.mmdb")
        self.assertEqual(data_len(p3), len(mmdb.encode({"a": 1, "b": 2})))

    def test_deterministic(self):
        ins = [("198.51.0.0/16", US), ("198.51.100.0/24", GB), ("2001:db8::/32", DE)]
        a = self.build(ins, name="a.mmdb")
        b = self.build(ins, name="b.mmdb")
        c = self.build(ins, name="c.mmdb", build_epoch=1700000001)
        with open(a, "rb") as fa, open(b, "rb") as fb, open(c, "rb") as fc:
            ba, bb, bc = fa.read(), fb.read(), fc.read()
        self.assertEqual(ba, bb)
        self.assertNotEqual(ba, bc)
        # write() twice from the same writer is stable (alias is not applied in place)
        w = mmdb.Writer("GeoLite2-Country", "test data", 1700000000)
        for n, r in ins:
            w.insert(n, r)
        self.assertEqual(w.to_bytes(), w.to_bytes())
        self.assertEqual(w.to_bytes(), ba)

    def test_metadata(self):
        p = self.build([("198.51.100.0/24", US)], database_type="GeoLite2-ASN",
                       languages=("en", "de"))
        m = mmdb.metadata(p)
        self.assertEqual(m["database_type"], "GeoLite2-ASN")
        self.assertEqual(m["build_epoch"], 1700000000)
        self.assertEqual(m["ip_version"], 6)
        self.assertEqual(m["binary_format_major_version"], 2)
        self.assertEqual(m["binary_format_minor_version"], 0)
        self.assertEqual(m["languages"], ["en", "de"])
        self.assertEqual(m["description"], {"en": "test data", "de": "test data"})

    def test_rejects_bad_input(self):
        w = mmdb.Writer("GeoLite2-ASN", "t", 1)
        self.assertRaises(ValueError, w.insert, "198.51.100.1/24", US)  # host bits
        self.assertRaises(ValueError, w.insert, "nope/8", US)
        self.assertRaises(ValueError, w.insert, "10.0.0.0/8", {"x": -5})
        self.assertRaises(ValueError, mmdb.Writer, "GeoLite2-ASN", "t", 1, record_size=20)

    def test_reader_matches_lookup(self):
        p = self.build([("198.51.0.0/16", US), ("198.51.100.0/24", GB),
                        ("2001:db8::/32", DE)], record_size=24)
        r = mmdb.Reader(p)
        self.assertEqual(r.metadata, mmdb.metadata(p))
        for ip in ("198.51.100.7", "::ffff:198.51.100.7", "198.51.7.1",
                   "2001:db8::1", "8.8.8.8", "2001:db9::1"):
            self.assertEqual(r.lookup(ip), mmdb.lookup(p, ip), ip)
        # ipv4_start is the ::/96 node; the ::ffff:0:0/96 alias reaches it too
        node = 0
        for bit in [0] * 80 + [1] * 16:
            node = r.children(node)[bit]
        self.assertEqual(node, r.ipv4_start)
        with open(p, "rb") as f:
            self.assertEqual(mmdb.Reader(buf=f.read()).lookup("198.51.100.7"), GB)

    def test_assemble(self):
        data = mmdb.encode(US)
        off2 = len(data)
        data += mmdb.encode(GB)
        # root: left (::/1) -> node 1, right (8000::/1) -> GB; node 1: ::/2 -> US, 4000::/2 empty
        for rs in (None, 24, 28, 32):
            buf = mmdb.assemble([1, mmdb.data_ref(0)], [mmdb.data_ref(off2), mmdb.EMPTY],
                                bytes(data), "GeoLite2-Country", "t", 7, record_size=rs)
            r = mmdb.Reader(buf=buf)
            self.assertEqual(r.record_size, rs or 24)
            self.assertEqual(r.metadata["build_epoch"], 7)
            self.assertEqual(r.lookup("8000::1"), GB)
            self.assertEqual(r.lookup("::1"), US)
            self.assertIsNone(r.lookup("4000::1"))
        self.assertRaises(ValueError, mmdb.assemble, [5], [0], b"", "x", "t", 1)

    def test_cli(self):
        p = self.build([("198.51.100.0/24", US)])
        tool = os.path.join(HERE, "mmdb.py")
        out = subprocess.run([sys.executable, tool, "meta", p], check=True,
                             capture_output=True, text=True).stdout
        self.assertEqual(json.loads(out)["build_epoch"], 1700000000)
        out = subprocess.run([sys.executable, tool, "lookup", p, "198.51.100.9"],
                             check=True, capture_output=True, text=True).stdout
        self.assertEqual(json.loads(out), US)
        out = subprocess.run([sys.executable, tool, "lookup", p, "8.8.8.8"],
                             check=True, capture_output=True, text=True).stdout
        self.assertIsNone(json.loads(out))
        r = subprocess.run([sys.executable, tool], capture_output=True)
        self.assertNotEqual(r.returncode, 0)


if __name__ == "__main__":
    unittest.main()
