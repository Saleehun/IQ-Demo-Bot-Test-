import unittest
from iq_realtime_path_v6 import candle_like, summarize

class FeedMetadataTests(unittest.TestCase):
    def test_candle_schema_aliases(self):
        self.assertTrue(candle_like({"T": 1, "open": 1, "high": 2, "low": .5, "close": 1.5}))
        self.assertTrue(candle_like({"msg": {"from": 1, "open": 1, "max": 2, "min": .5, "close": 1.5}}))
        self.assertFalse(candle_like({"name": "timeSync", "msg": {}}))

    def test_json_encoded_message(self):
        meta = summarize('{"name":"candles","msg":{"active_id":76,"size":60,"candles":[{},{}]}}')
        self.assertEqual(meta["name"], "candles")
        self.assertEqual(meta["active_id"], "76")
        self.assertEqual(meta["duration"], "60")
        self.assertEqual(meta["item_count"], 2)

    def test_only_schema_metadata_is_returned(self):
        meta = summarize({"name":"candles", "msg":{"active_id":76, "size":60,
                         "open":1.2345, "secret":"private-token", "candles":[{"close":1.2}]},
                         "request_id":"request-123"})
        rendered = repr(meta)
        self.assertNotIn("1.2345", rendered)
        self.assertNotIn("private-token", rendered)
        self.assertNotIn("request-123", rendered)
        self.assertIn("secret", rendered)  # field name only; never its value
        self.assertTrue(meta["request_id_present"])

    def test_subscription_routing_filters_are_summarized(self):
        meta = summarize({"name":"subscribeMessage", "msg":{"name":"candle-generated",
                       "params":{"routingFilters":{"active_id":76,"size":60}}}})
        self.assertEqual(meta["nested_name"], "candle-generated")
        self.assertEqual(meta["filter_active_id"], "76")
        self.assertEqual(meta["filter_size"], "60")

    def test_unparseable_string_is_not_persisted(self):
        meta = summarize("private-token")
        self.assertEqual(meta["type"], "str")
        self.assertNotIn("private-token", repr(meta))

    def test_candle_array_count_without_values(self):
        meta = summarize({"name":"candles", "msg":{"candles":[{"open":10},{"open":11}]}})
        self.assertEqual(meta["item_count"], 2)
        self.assertNotIn("10", repr(meta))
        self.assertNotIn("11", repr(meta))

if __name__ == "__main__":
    unittest.main(verbosity=2)
