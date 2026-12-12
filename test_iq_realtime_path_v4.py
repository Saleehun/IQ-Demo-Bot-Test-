import unittest
from iq_realtime_path_v4 import candle
class Tests(unittest.TestCase):
    def test_valid(self):
        x=candle({"T":1800000000,"Open":1.1,"High":1.2,"Low":1.0,"Close":1.15})
        self.assertEqual(x["timestamp"],1800000000)
    def test_milliseconds(self):
        self.assertEqual(candle({"T":1800000000000,"open":1,"high":2,"low":.5,"close":1.5})["timestamp"],1800000000)
    def test_bad_ohlc(self):
        self.assertIsNone(candle({"T":1800000000,"open":1,"high":.9,"low":.5,"close":.8}))
    def test_incomplete(self):
        self.assertIsNone(candle({"T":1800000000,"open":1,"close":1.1}))
if __name__=="__main__": unittest.main()
