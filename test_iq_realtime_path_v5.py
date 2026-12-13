import unittest
from iq_realtime_path_v5 import safe_payload, candle_like

class ProbeTests(unittest.TestCase):
    def test_safe_payload_keeps_only_metadata(self):
        x = safe_payload({"name":"candles","msg":{"active_id":76,"size":60,"secret":"never-log"},"request_id":"x"})
        self.assertEqual(x["name"], "candles")
        self.assertEqual(x["active_id"], "76")
        self.assertNotIn("secret", str(x))
        self.assertNotIn("never-log", str(x))
    def test_json_string_metadata(self):
        x = safe_payload('{"name":"timeSync","msg":{}}')
        self.assertEqual(x["name"], "timeSync")
    def test_candle_like_detection(self):
        self.assertTrue(candle_like({"T":1,"open":1,"high":2,"low":.5,"close":1.5}))
        self.assertFalse(candle_like({"name":"timeSync","msg":{}}))
    def test_no_raw_string_persistence(self):
        self.assertEqual(safe_payload("private-token"), {"type":"string","length":13})

if __name__ == "__main__": unittest.main(verbosity=2)
