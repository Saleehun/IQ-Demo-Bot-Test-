import unittest
from pathlib import Path
from iq_realtime_path_v7 import (
    ACTIVE_ID, DURATION, EVENT, LiveCandleGate, ObservedAsyncIterable, _candle_payload,
    _safe_meta, candle_trace_fingerprint, validate_candle,
)


class SafeMetadataTests(unittest.TestCase):
    def test_schema_only_redaction(self):
        payload = {"name": "candles", "request_id": "secret-id", "msg": {
            "active_id": 76, "size": 60, "open": 1.2345, "token": "private",
            "candles": [{"close": 1.2}]}}
        meta = _safe_meta(payload)
        rendered = repr(meta)
        self.assertNotIn("1.2345", rendered)
        self.assertNotIn("private", rendered)
        self.assertNotIn("secret-id", rendered)
        self.assertEqual(meta["active_id"], "76")
        self.assertEqual(meta["duration"], "60")
        self.assertEqual(meta["item_count"], 1)

    def test_nested_send_message_event_is_detectable(self):
        message = {"name": "sendMessage", "msg": {"name": EVENT, "msg": {
            "active_id": 76, "size": 60}}}
        self.assertEqual(_candle_payload(message)["active_id"], 76)

    def test_same_candle_fingerprint_matches_direct_and_callback_payloads(self):
        candle = {"active_id": 76, "size": 60, "from": 1_800_000_000,
                  "to": 1_800_000_060, "open": 1.1, "close": 1.2, "min": 1.0, "max": 1.3}
        event = {"name": EVENT, "msg": candle}
        self.assertEqual(candle_trace_fingerprint(event), candle_trace_fingerprint(candle))


class CandleValidationTests(unittest.TestCase):
    def setUp(self):
        self.now = 1_800_000_030.0
        self.start = 1_800_000_000
        self.candle = {"active_id": ACTIVE_ID, "size": DURATION,
                       "from": self.start, "to": self.start + 60,
                       "open": 1.1, "close": 1.2, "min": 1.0, "max": 1.3}

    def validate(self, data=None):
        return validate_candle(data or self.candle, now=self.now,
                               subscription_started=self.now - 10)

    def test_valid_live_candle(self):
        ok, reason, meta = self.validate()
        self.assertTrue(ok)
        self.assertEqual(reason, "live_candidate")
        self.assertEqual(meta["timestamp"], self.start)

    def test_wrong_instrument(self):
        data = dict(self.candle, active_id=999)
        self.assertEqual(self.validate(data)[1], "wrong_instrument")

    def test_wrong_duration(self):
        data = dict(self.candle, size=300)
        self.assertEqual(self.validate(data)[1], "wrong_duration")

    def test_invalid_interval(self):
        data = dict(self.candle, to=self.start + 120)
        self.assertEqual(self.validate(data)[1], "invalid_timestamp_or_interval")

    def test_invalid_ohlc(self):
        data = dict(self.candle, min=1.25)
        self.assertEqual(self.validate(data)[1], "invalid_ohlc_relationship")

    def test_nan_rejected(self):
        data = dict(self.candle, close=float("nan"))
        self.assertEqual(self.validate(data)[1], "non_finite_or_nonpositive_ohlc")

    def test_stale_historical_candle_rejected(self):
        data = dict(self.candle, **{"from": self.start - 600, "to": self.start - 540})
        self.assertEqual(self.validate(data)[1], "historical_or_stale_candle")

    def test_fractional_timestamp_rejected(self):
        data = dict(self.candle, **{"from": self.start + 0.5})
        self.assertEqual(self.validate(data)[1], "required_field_missing_or_invalid")

    def test_missing_fields_rejected(self):
        data = dict(self.candle)
        del data["to"]
        self.assertEqual(self.validate(data)[1], "required_field_missing_or_invalid")

    def test_exact_duplicate_rejected_but_changed_same_candle_update_allowed(self):
        gate = LiveCandleGate(self.now - 10)
        self.assertTrue(gate.accept(self.candle, now=self.now)[0])
        self.assertEqual(gate.accept(self.candle, now=self.now)[1], "exact_duplicate")
        updated = dict(self.candle, close=1.21, max=1.31)
        self.assertEqual(gate.accept(updated, now=self.now)[1], "live_candle_accepted")

    def test_out_of_order_candle_rejected(self):
        gate = LiveCandleGate(self.now - 10)
        newer = dict(self.candle, **{"from": self.start + 60, "to": self.start + 120})
        older = dict(self.candle)
        self.assertTrue(gate.accept(newer, now=self.now)[0])
        self.assertEqual(gate.accept(older, now=self.now)[1], "out_of_order")


class ReadOnlySafetyTests(unittest.TestCase):
    def test_no_order_or_balance_mutation_calls(self):
        source = Path(__file__).with_name("iq_realtime_path_v7.py").read_text(encoding="utf-8")
        for forbidden in ("buy_blitz(", "change_balance(", "place_order(", "sell_option("):
            self.assertNotIn(forbidden, source)


class AsyncIteratorProxyTests(unittest.IsolatedAsyncioTestCase):
    async def test_observes_frames_and_preserves_iteration(self):
        class FakeSocket:
            def __init__(self):
                self.frames = iter(["one", "two"])
            def __aiter__(self):
                async def gen():
                    for item in self.frames:
                        yield item
                return gen()
            async def close(self):
                return "closed"
        seen = []
        proxy = ObservedAsyncIterable(FakeSocket(), seen.append)
        got = [item async for item in proxy]
        self.assertEqual(got, ["one", "two"])
        self.assertEqual(seen, got)
        self.assertEqual(await proxy.close(), "closed")


if __name__ == "__main__":
    unittest.main(verbosity=2)
