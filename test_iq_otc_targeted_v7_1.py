
import unittest

from iq_otc_targeted_v7_1 import (
    normalize_name,
    epoch_seconds,
    resolve_targets,
    normalize_candles,
    candle_signature,
    is_fresh,
)


class TestNameNormalization(unittest.TestCase):

    def test_otc_name_normalization(self):
        self.assertEqual(
            normalize_name("EUR/USD-OTC"),
            "eurusdotc",
        )

    def test_non_otc_name_is_different(self):
        self.assertNotEqual(
            normalize_name("EUR/USD"),
            "eurusdotc",
        )


class TestTimestampHandling(unittest.TestCase):

    def test_seconds_timestamp(self):
        self.assertEqual(
            epoch_seconds(1790000000),
            1790000000,
        )

    def test_milliseconds_timestamp(self):
        self.assertEqual(
            epoch_seconds(1790000000000),
            1790000000,
        )

    def test_fractional_timestamp_rejected(self):
        with self.assertRaises(ValueError):
            epoch_seconds(1790000000.5)

    def test_boolean_timestamp_rejected(self):
        with self.assertRaises(ValueError):
            epoch_seconds(True)


class TestCatalogueResolution(unittest.TestCase):

    def test_dynamic_active_id_resolution(self):
        catalogue = {
            "EUR/USD-OTC": 1861,
            "GBP/USD-OTC": 1867,
            "USD/JPY-OTC": 1865,
            "AUD/USD-OTC": 1870,
            "EUR/JPY-OTC": 1864,
        }

        result = resolve_targets(catalogue)

        self.assertEqual(result["EURUSD_OTC"], 1861)
        self.assertEqual(result["GBPUSD_OTC"], 1867)
        self.assertEqual(result["USDJPY_OTC"], 1865)
        self.assertEqual(result["AUDUSD_OTC"], 1870)
        self.assertEqual(result["EURJPY_OTC"], 1864)

    def test_regular_pair_not_accepted_as_otc(self):
        catalogue = {
            "EUR/USD": 1234,
        }

        result = resolve_targets(catalogue)

        self.assertNotIn("EURUSD_OTC", result)

    def test_ambiguous_match_rejected(self):
        catalogue = {
            "EUR/USD-OTC": 1861,
            "EURUSDOTC": 9999,
        }

        with self.assertRaises(ValueError):
            resolve_targets(catalogue)


class TestCandleNormalization(unittest.TestCase):

    def valid_candle(self):
        return {
            "from": 1790000000,
            "open": 1.1000,
            "max": 1.1020,
            "min": 1.0990,
            "close": 1.1010,
        }

    def test_valid_candle(self):
        result = normalize_candles([self.valid_candle()])

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["timestamp"], 1790000000)

    def test_invalid_ohlc_rejected(self):
        candle = self.valid_candle()
        candle["min"] = 1.1050

        with self.assertRaises(ValueError):
            normalize_candles([candle])

    def test_duplicate_timestamps_rejected(self):
        candle = self.valid_candle()

        with self.assertRaises(ValueError):
            normalize_candles([candle, candle.copy()])

    def test_empty_candles(self):
        self.assertEqual(normalize_candles([]), [])

    def test_sorted_by_timestamp(self):
        first = self.valid_candle()
        second = self.valid_candle()

        first["from"] = 1790000060
        second["from"] = 1790000000

        result = normalize_candles([first, second])

        self.assertLess(
            result[0]["timestamp"],
            result[1]["timestamp"],
        )

    def test_signature_changes_with_ohlc(self):
        first = self.valid_candle()
        second = self.valid_candle()
        second["close"] = 1.1015

        normalized_first = normalize_candles([first])[0]
        normalized_second = normalize_candles([second])[0]

        self.assertNotEqual(
            candle_signature(normalized_first),
            candle_signature(normalized_second),
        )


class TestFreshness(unittest.TestCase):

    def test_recent_candle_is_fresh(self):
        self.assertTrue(
            is_fresh(1790000000, now=1790000060)
        )

    def test_old_candle_is_stale(self):
        self.assertFalse(
            is_fresh(1790000000, now=1790000300)
        )

    def test_small_future_timestamp_allowed(self):
        self.assertTrue(
            is_fresh(1790000010, now=1790000000)
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
