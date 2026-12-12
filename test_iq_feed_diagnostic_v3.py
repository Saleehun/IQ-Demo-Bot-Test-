import ast
import unittest
from pathlib import Path

SOURCE = Path(__file__).with_name("iq_feed_diagnostic_v3.py").read_text(encoding="utf-8")
TREE = ast.parse(SOURCE)

class FeedDiagnosticV3Tests(unittest.TestCase):
    def test_only_dry_mode_accepted(self):
        self.assertIn('!= "dry"', SOURCE)

    def test_single_exact_otc_probe(self):
        self.assertIn('PAIR = "EURUSD"', SOURCE)
        self.assertIn('ASSET_ID = 76', SOURCE)
        self.assertIn('front.eurusd-otc', SOURCE)

    def test_sync_and_async_callback_contracts_supported(self):
        self.assertIn('def on_candle_sync(payload: Any)', SOURCE)
        self.assertIn('async def on_candle_async(payload: Any)', SOURCE)
        self.assertIn('CALLBACK_CONTRACT_SELECTION', SOURCE)

    def test_dispatcher_listener_observed(self):
        self.assertIn('add_listener("candle-generated"', SOURCE)

    def test_raw_websocket_hook_observed(self):
        self.assertIn('on_message_hook', SOURCE)

    def test_runtime_source_inspection_included(self):
        self.assertIn('inspect.getsource', SOURCE)
        self.assertIn('start_candles_stream', SOURCE)

    def test_no_order_submission_symbols(self):
        forbidden = {"buy", "buy_blitz", "sell", "sell_blitz", "place_order"}
        names = {n.id for n in ast.walk(TREE) if isinstance(n, ast.Name)}
        attrs = {n.attr for n in ast.walk(TREE) if isinstance(n, ast.Attribute)}
        self.assertFalse(forbidden & (names | attrs))

    def test_raw_messages_are_redacted(self):
        self.assertIn('payload redacted', SOURCE)
        self.assertNotIn('print(msg)', SOURCE)

if __name__ == "__main__":
    unittest.main(verbosity=2)
