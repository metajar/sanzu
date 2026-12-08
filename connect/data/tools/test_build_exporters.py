"""Unit tests for build_exporters.py (stdlib unittest).

Run from the repo root: python3 -m unittest connect/data/tools/test_build_exporters.py
"""

import contextlib
import io
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import build_exporters  # noqa: E402


class BuildExportersTest(unittest.TestCase):
    def build(self, text):
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as f:
            f.write(text)
        self.addCleanup(os.unlink, f.name)
        return build_exporters.build(f.name)

    def fails(self, text, needle):
        err = io.StringIO()
        with self.assertRaises(SystemExit) as cm, contextlib.redirect_stderr(err):
            self.build(text)
        self.assertIn(needle, str(cm.exception))

    def test_rate_and_empty_rate(self):
        table, rows = self.build(
            "address,name,site,role,sampling_rate\n"
            "192.0.2.1,a,s,r,1000\n"
            "2001:db8::1,b,s,r,\n"
        )
        self.assertEqual(rows, 2)
        self.assertEqual(table["::ffff:192.0.2.1"], "a|s|r|1000")
        self.assertEqual(table["0000:0000:0000:0000:0000:ffff:c000:0201"], "a|s|r|1000")
        self.assertEqual(table["2001:0db8:0000:0000:0000:0000:0000:0001"], "b|s|r|")

    def test_rate_is_canonicalised(self):
        table, _ = self.build("address,name,site,role,sampling_rate\n192.0.2.1,a,s,r, 0100 \n")
        self.assertEqual(table["::ffff:192.0.2.1"], "a|s|r|100")

    def test_old_four_column_header_means_no_rates(self):
        table, rows = self.build("address,name,site,role\n192.0.2.1,a,s,r\n")
        self.assertEqual(rows, 1)
        self.assertEqual(table["::ffff:192.0.2.1"], "a|s|r|")

    def test_old_header_rejects_five_fields(self):
        self.fails("address,name,site,role\n192.0.2.1,a,s,r,10\n", "want 4 fields, got 5")

    def test_new_header_rejects_four_fields(self):
        self.fails("address,name,site,role,sampling_rate\n192.0.2.1,a,s,r\n", "want 5 fields, got 4")

    def test_bad_rates_rejected(self):
        for bad in ("0", "-1", "1.5", "abc", "1e3", "4294967296", "１０"):
            with self.subTest(rate=bad):
                self.fails(
                    f"address,name,site,role,sampling_rate\n192.0.2.1,a,s,r,{bad}\n",
                    "sampling_rate must be empty or an integer 1..4294967295",
                )

    def test_max_rate_accepted(self):
        table, _ = self.build("address,name,site,role,sampling_rate\n192.0.2.1,a,s,r,4294967295\n")
        self.assertEqual(table["::ffff:192.0.2.1"], "a|s|r|4294967295")

    def test_bad_header_rejected(self):
        self.fails("address,name,site\n192.0.2.1,a,s\n", "header must be address,name,site,role,sampling_rate")


if __name__ == "__main__":
    unittest.main()
