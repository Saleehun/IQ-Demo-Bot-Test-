import unittest
from collections import namedtuple
from dataclasses import dataclass
from iq_otc_targeted_v7_2 import normalize_candles, inspect_payload

TS = 1790000000
SAMPLE = {"from": TS, "open": 1.1, "max": 1.102, "min": 1.099, "close": 1.101}

class TestV72Payload(unittest.TestCase):
    def test_mapping(self):
        self.assertEqual(normalize_candles([SAMPLE])[0]["timestamp"], TS)

    def test_namedtuple(self):
        Candle = namedtuple("Candle", ["from_", "open", "max", "min", "close"])
        item = Candle(TS, 1.1, 1.102, 1.099, 1.101)
        self.assertEqual(normalize_candles([item])[0]["close"], 1.101)

    def test_dataclass(self):
        @dataclass
        class Candle:
            from_: int
            open: float
            max: float
            min: float
            close: float
        self.assertEqual(normalize_candles([Candle(TS, 1.1, 1.102, 1.099, 1.101)])[0]["low"], 1.099)

    def test_public_attributes(self):
        class Candle:
            def __init__(self):
                self.from_, self.open, self.max, self.min, self.close = TS, 1.1, 1.102, 1.099, 1.101
        self.assertEqual(normalize_candles([Candle()])[0]["high"], 1.102)

    def test_unknown_positional_tuple_rejected(self):
        with self.assertRaises(TypeError):
            normalize_candles([(TS, 1.1, 1.102, 1.099, 1.101)])

    def test_bad_ohlc_rejected(self):
        bad = dict(SAMPLE); bad["min"] = 1.105
        with self.assertRaises(ValueError): normalize_candles([bad])

    def test_duplicate_timestamps_rejected(self):
        with self.assertRaises(ValueError): normalize_candles([SAMPLE, dict(SAMPLE)])

    def test_empty(self):
        self.assertEqual(normalize_candles([]), [])

    def test_bad_outer_container(self):
        with self.assertRaises(TypeError): normalize_candles({"candle": SAMPLE})

    def test_bounded_inspection(self):
        result = inspect_payload([SAMPLE], "EURUSD_OTC")
        self.assertEqual(result["outer_length"], 1)
        self.assertLessEqual(len(result["records"][0]["repr"]), 600)

if __name__ == "__main__":
    unittest.main(verbosity=2)
