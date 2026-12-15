# IQ Option realtime feed path diagnostic v6

## Scope and safety boundary

- This is a read-only feed diagnostic. It authenticates and observes one exact OTC instrument (`front.eurusd-otc`) on the 60-second candle channel.
- It does not contain order-placement, order-modification, order-cancellation, or balance-switching calls.
- `TR_MODE` must be `dry`; every other value is rejected.
- The V2.1 trader and all V5 files are preserved and are not imported or modified by this diagnostic.
- Logs contain event/schema metadata only. Raw broker payloads, candle prices, credentials, cookies, and tokens are not written.

## Why V6 exists

The V5 run completed its workflow and offline tests. It observed the initial `candles` response to the historical request and regular `timeSync` messages, but observed zero calls to the candle event dispatcher and zero candle callbacks. V5 therefore established WebSocket activity, not a working live candle feed.

## V6 investigation changes

1. Wrap the library dispatch method to count and identify every event name reaching the dispatcher.
2. Instrument the existing WebSocket message hook while preserving its previous callback.
3. Inspect the WebSocket/transport object chain and record receive/dispatch method signatures and relevant source.
4. Instrument common receive methods (`recv`, `receive`, `recv_str`, etc.) without changing returned payloads.
5. Record outbound subscription metadata, including the nested event name and routing filter active ID/size.
6. Keep a historical-candle request as a control so historical API success can be distinguished from live subscription success.
7. Keep logs schema-only; no raw message content or price values are persisted.

## Files

- `iq_realtime_path_v6.py` — read-only diagnostic.
- `test_iq_realtime_path_v6.py` — offline metadata and redaction tests.
- `.github/workflows/iq-realtime-feed-path-v6.yml` — manual/push workflow, dry-only.

## Validation performed before upload

- Python bytecode compilation: passed for both Python files.
- Offline unit tests: 6 passed.
- YAML parse: passed.

These checks validate the local source package only. A successful GitHub Actions run and a successful live candle callback have not yet been demonstrated.
