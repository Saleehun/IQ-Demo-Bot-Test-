"""Offline tests for the read-only feed diagnostic. No broker connection or orders."""
import importlib.util
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("iq_feed_diagnostic_v2.py")
spec = importlib.util.spec_from_file_location("iq_feed_diag_v2", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

class DiagnosticTests(unittest.TestCase):
    def test_exact_turbo_otc_only(self):
        cats = {"turbo": [("front.eurusd-op", 1861), ("front.eurusd-otc", 76),
                          ("front.usdjpy-op", 1865)],
                "binary": [("front.usdjpy-otc", 85)]}
        # Avoid writing test rows to the normal log by redirecting path to temp dir.
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            mod.LOG_PATH = Path(td) / "test.csv"
            result = mod.resolve_turbo_otc(cats)
        self.assertEqual(result, {"EURUSD": 76})
        self.assertNotIn("USDJPY", result)

    def test_exact_symbol_format(self):
        self.assertEqual(mod.exact_otc_name("USDJPY"), "front.usdjpy-otc")

    def test_parse_candle_fields(self):
        c = mod.parse_candle({"from_time": 1_800_000_000, "open": 1.1,
                              "max": 1.1002, "min": 1.0998, "close": 1.1001})
        self.assertEqual(c["T"], 1_800_000_000)
        self.assertAlmostEqual(c["High"], 1.1002)

    def test_millisecond_timestamp(self):
        c = mod.parse_candle({"timestamp": 1_800_000_000_000, "open": 1.1,
                              "high": 1.1002, "low": 1.0998, "close": 1.1001})
        self.assertEqual(c["T"], 1_800_000_000)

    def test_bad_ohlc_rejected(self):
        with self.assertRaises(mod.DiagnosticError):
            mod.parse_candle({"time": 1_800_000_000, "open": 1.1,
                              "high": 1.0, "low": 1.09, "close": 1.1})

    def test_tuple_catalog_format(self):
        self.assertEqual(mod.catalog_entries([(76, {"name": "front.eurusd-otc"})]),
                         [("front.eurusd-otc", 76)])

    def test_diagnostic_contains_no_order_submission_method(self):
        source = SCRIPT.read_text(encoding="utf-8")
        self.assertNotIn("buy_blitz", source)
        self.assertNotIn("buy_digital", source)

    def test_binary_only_otc_does_not_become_blitz_selection(self):
        cats = {"turbo": [("front.usdjpy-op", 1865)],
                "binary": [("front.usdjpy-otc", 85)]}
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            mod.LOG_PATH = Path(td) / "test.csv"
            result = mod.resolve_turbo_otc(cats)
        self.assertNotIn("USDJPY", result)

if __name__ == "__main__":
    unittest.main(verbosity=2)
