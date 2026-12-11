"""Offline unit tests. These tests never connect to IQ Option or submit orders."""
import importlib.util
import unittest
from pathlib import Path
import numpy as np
import pandas as pd

SCRIPT = Path(__file__).with_name("iq_demo_trader_v2.1.py")
spec = importlib.util.spec_from_file_location("iq_demo_trader_v21", SCRIPT)
bot = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bot)


def candles(last_open, last_close, last_high, last_low):
    start = (1_750_000_000 // 60) * 60
    times = np.arange(start, start + 61 * 60, 60)
    rows, price = [], 1.1
    for i, ts in enumerate(times):
        if i < 60:
            op = price
            close = price + 0.000005
            high, low = op + 0.00002, op - 0.00002
            price = close
        else:
            op, close, high, low = last_open, last_close, last_high, last_low
        rows.append((ts, op, high, low, close))
    return pd.DataFrame(rows, columns=["T", "Open", "High", "Low", "Close"])


class SafetyTests(unittest.TestCase):
    def test_red_spike_is_call(self):
        self.assertEqual(bot.spike_signal(candles(1.1, 1.09990, 1.10002, 1.09990))[0], "call")

    def test_green_spike_is_put(self):
        self.assertEqual(bot.spike_signal(candles(1.1, 1.10010, 1.10010, 1.09998))[0], "put")

    def test_doji_is_no_signal(self):
        result = bot.spike_signal(candles(1.1, 1.1, 1.10010, 1.09990))
        self.assertIsNone(result[0])
        self.assertEqual(result[1], "doji")

    def test_non_finite_pnl_rejected(self):
        self.assertFalse(bot.finite_number(float("nan")))
        self.assertFalse(bot.finite_number(float("inf")))
        self.assertTrue(bot.finite_number(0.84))

    def test_conflicting_duplicate_candle_rejected(self):
        frame = candles(1.1, 1.09990, 1.10002, 1.09990)
        duplicate = pd.concat([frame, frame.iloc[[-1]].assign(Close=9.0)], ignore_index=True)
        with self.assertRaises(bot.DataError):
            bot.candles_to_df(duplicate.to_dict("records"))

    def test_impossible_ohlc_rejected(self):
        frame = candles(1.1, 1.09990, 1.10002, 1.09990)
        frame.loc[0, "High"] = 0.1
        with self.assertRaises(bot.DataError):
            bot.candles_to_df(frame.to_dict("records"))

    def test_unresolved_order_blocks_entries(self):
        store = bot.GitHubStateStore()
        store.data["unresolved"] = [{"signal_id": "unit-test"}]
        state = bot.State(store)
        reasons = bot.current_risk_blocks(state, "EURUSD", "run", 84, 1_800_000_000)
        self.assertIn("unresolved broker order(s) exist", reasons)

    def test_daily_trade_cap_blocks_entries(self):
        store = bot.GitHubStateStore()
        store.data["day_trades"] = bot.MAX_TRADES_PER_DAY
        state = bot.State(store)
        reasons = bot.current_risk_blocks(state, "EURUSD", "run", 84, 1_800_000_000)
        self.assertIn("daily trade cap", reasons)


if __name__ == "__main__":
    unittest.main(verbosity=2)
