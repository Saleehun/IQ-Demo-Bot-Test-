IQ OTC Feed Diagnostic v3 — SOURCE AND STREAM PROBE — READ ONLY

Purpose
- Inspect the exact installed myiq==0.1.3 runtime source for start_candles_stream,
  get_candles/fetch_candles, dispatcher.add_listener, and relevant WebSocket hooks.
- Test one controlled instrument: EUR/USD OTC, exact catalogue symbol
  front.eurusd-otc, asset ID 76.
- Observe three independent delivery paths: async candle callback,
  dispatcher event candle-generated, and raw WebSocket on_message_hook.
- Record only event names, message keys, and candle-like fields. Arbitrary raw
  broker payloads are redacted; credentials/account data are not written.
- Keep a historical candle request as a control.

Files to add to the repository root:
1. iq_feed_diagnostic_v3.py
2. test_iq_feed_diagnostic_v3.py
3. .github/workflows/iq-feed-diagnostic-v3.yml

Run
GitHub repository -> Actions -> IQ OTC Feed Diagnostic v3 - Source and Stream Probe
-> Run workflow -> choose 5 minutes.

The workflow is separate from the trader and v2 diagnostic. It does not modify
any strategy, does not switch balances, and has no order-submission code. It
accepts only TR_MODE=dry. It probes EUR/USD OTC only to avoid broad subscriptions
while identifying the stream-delivery failure.

Artifacts
- iq_feed_diagnostic_v3_<run_id>.csv: callback/dispatcher/raw message events.
- myiq_runtime_source_v3_<run_id>.txt: runtime method signatures and source,
  when inspect.getsource is available.

Interpretation
- CALLBACK_RECEIVED: the documented callback path delivered data.
- DISPATCHER_EVENT: the dispatcher emitted candle-generated.
- RAW_WS_MESSAGE: a WebSocket message reached the documented raw hook.
- STREAM_SUBSCRIBE_RETURNED alone is not evidence of stream delivery.
- If raw messages arrive but neither callback nor dispatcher does, inspect the
  captured source and event names to locate the parsing/routing failure.
- If no raw messages arrive after hook attachment, investigate subscription
  protocol/connection handling before changing callback logic.

Do not run the old trader workflow as part of this test. Do not alter the v2
files or the existing trading strategy.
