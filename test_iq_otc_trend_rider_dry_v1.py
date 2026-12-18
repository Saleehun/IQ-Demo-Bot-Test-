import unittest
import pandas as pd

from iq_otc_trend_rider_dry_v1 import (
    normalize_candles, rejection_candle, settle_proxy, Signal, run_backtest
)


class TrendRiderDryV1Tests(unittest.TestCase):
    def make_candles(self, n=100):
        rows = []
        price = 1.1000
        for i in range(n):
            o = price
            c = price + (0.0001 if i % 3 else -0.00004)
            rows.append({
                "from": 1_800_000_000 + i * 60,
                "open": o, "high": max(o, c) + 0.00008,
                "low": min(o, c) - 0.00008, "close": c
            })
            price = c
        return rows

    def test_normalize_sorts_and_deduplicates(self):
        rows = self.make_candles(65)
        rows = [rows[2], rows[0], rows[1], rows[1]] + rows[3:]
        d = normalize_candles(rows)
        self.assertEqual(len(d), 65)
        self.assertTrue(d["timestamp"].is_monotonic_increasing)

    def test_millisecond_timestamp_normalized(self):
        rows = self.make_candles(60)
        rows = [{**r, "from": r["from"] * 1000} for r in rows]
        d = normalize_candles(rows)
        self.assertLess(d.iloc[0]["timestamp"], 2_000_000_000)

    def test_rejection_call(self):
        row = pd.Series({"open": 10.0, "close": 10.2, "high": 10.23, "low": 9.5})
        self.assertTrue(rejection_candle(row, "CALL"))

    def test_rejection_put(self):
        row = pd.Series({"open": 10.2, "close": 10.0, "high": 10.7, "low": 9.97})
        self.assertTrue(rejection_candle(row, "PUT"))

    def test_tie_proxy_refunds_stake(self):
        s = Signal("2026-01-01T00:00:00+00:00", "CALL", 1.0, 1, 1, 55, 25, 30, 10, "test")
        future = pd.DataFrame([{"open": 1.0, "close": 1.0}, {"open": 1.0, "close": 1.0}])
        result = settle_proxy(s, future)
        self.assertEqual(result["outcome_proxy"], "TIE")
        self.assertEqual(result["net_pnl_proxy_usd"], 0.0)
        self.assertIn("NOT_BROKER", result["settlement_type"])

    def test_backtest_returns_list(self):
        d = normalize_candles(self.make_candles(100))
        self.assertIsInstance(run_backtest(d), list)

    def test_insufficient_candles_rejected(self):
        with self.assertRaises(ValueError):
            normalize_candles(self.make_candles(20))


if __name__ == "__main__":
    unittest.main(verbosity=2)
