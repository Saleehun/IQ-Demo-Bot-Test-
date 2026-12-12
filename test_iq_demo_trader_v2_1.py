"""Offline unit tests. These tests never connect to IQ Option or submit orders."""
import importlib.util
import unittest
import asyncio
from unittest.mock import patch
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


    def test_resolves_only_exact_live_blitz_otc_names(self):
        items = [(1000 + i, {"name": f"front.{pair.lower()}-op"})
                 for i, pair in enumerate(bot.TARGET_ASSETS)]
        resolved = bot.resolve_ids(items)
        self.assertEqual(set(resolved), set(bot.TARGET_ASSETS))
        self.assertEqual(resolved["USDZAR"], 1000)

    def test_does_not_accept_regular_otc_or_forex_aliases(self):
        items = [(76, {"name": "front.eurusd-otc"}),
                 (1, {"name": "front.eurusd"})]
        self.assertEqual(bot.resolve_ids(items), {})

    def test_epoch_seconds_accepts_seconds_and_milliseconds(self):
        self.assertEqual(bot.epoch_seconds(1_800_000_000), 1_800_000_000)
        self.assertEqual(bot.epoch_seconds(1_800_000_000_000), 1_800_000_000)

    def test_stale_asset_is_reported_not_global_fatal(self):
        class FakeIQ:
            def get_server_timestamp(self):
                return 1_800_000_000
            async def get_candles(self, aid, interval, count):
                ts = (1_800_000_000 // 60) * 60 - 2400
                return [{"from_time": ts + i * 60, "open": 1.1, "max": 1.1001,
                         "min": 1.0999, "close": 1.1} for i in range(10)]
        with patch.object(bot.time, "time", return_value=1_800_000_000):
            fresh = asyncio.run(bot.check_candle_clock(FakeIQ(), {"ids": {"EURUSD": 123}}))
        self.assertEqual(fresh, 0)

    def test_broker_runner_clock_mismatch_is_rejected(self):
        class FakeIQ:
            def get_server_timestamp(self):
                return 1_800_000_000
        with patch.object(bot.time, "time", return_value=1_800_002_397):
            with self.assertRaises(bot.DataError):
                asyncio.run(bot.check_candle_clock(FakeIQ(), {"ids": {"EURUSD": 123}}))

    def test_non_dry_mode_is_disabled_in_feed_validation_build(self):
        with self.assertRaises(bot.SafetyStop):
            asyncio.run(bot.run("", "", "run", 120, 10, None))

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
