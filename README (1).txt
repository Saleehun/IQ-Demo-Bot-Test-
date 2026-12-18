IQ OTC TREND RIDER — DRY V1
===========================

PURPOSE
-------
A read-only OTC candle polling and simulated-research implementation.
This is NOT a live trader. It does not place binary orders.

SAFETY INVARIANTS
-----------------
1. No buy(), sell(), place_order(), buy_digital_spot(), or equivalent call exists.
2. No account switching is performed.
3. Polling mode only calls get_candles(active_id, 60, limit).
4. No qualifying signal means no action.
5. The strategy never uses Martingale. Stake assumption is fixed at $1.
6. Poll-mode signals are logged as DRY SIGNAL ONLY and are not settled.
7. Offline outcomes are explicitly labelled simulated candle proxies, not
   broker execution, actual option fills, or broker settlement.
8. Keep existing spikefade_v1 and iq_demo_trader_v2.1 files untouched.

STRATEGY FILTERS
----------------
- M1 candles; evaluate only closed candles.
- EMA20 / EMA50 trend direction.
- RSI14: CALL 50–70; PUT 30–50.
- ADX14 >= 20 and rising in at least 2 of the last 3 comparisons.
- +DI > -DI for CALL; -DI > +DI for PUT.
- Full-back rejection candle: dominant lower wick for CALL, upper wick for PUT.
- Offline proxy uses the next candle open as entry and the close after two
  complete candles as expiry reference.
- Fixed $1 stake and 84% payout assumption (research model only).

IMPORTANT RESEARCH LIMITATIONS
------------------------------
The candle-proxy model cannot reproduce broker quote timing, execution latency,
spread, OTC price construction, option availability, payout changes, ties,
platform settlement rules, or missing/irregular candle behavior. Its results
must not be presented as verified trading performance. A live demo integration
requires a separate review of the installed myiq client constructor and the
exact returned candle schema before use.

FILES
-----
iq_otc_trend_rider_dry_v1.py
    Main read-only polling and offline proxy analysis script.
test_iq_otc_trend_rider_dry_v1.py
    Offline unit tests; no credentials or network required.
.github/workflows/iq-otc-trend-rider-dry-v1.yml
    Manually dispatched GitHub Actions workflow.
README.txt
    This document.

LOCAL VALIDATION
----------------
python -m py_compile iq_otc_trend_rider_dry_v1.py test_iq_otc_trend_rider_dry_v1.py
python -m unittest -v test_iq_otc_trend_rider_dry_v1.py

OFFLINE RUN
-----------
Provide data/candles.csv with columns:
timestamp,open,high,low,close

Then run:
python iq_otc_trend_rider_dry_v1.py --mode offline --csv data/candles.csv

READ-ONLY POLLING
-----------------
GitHub Actions -> IQ OTC Trend Rider DRY V1 -> Run workflow -> mode=poll.
Required repository secrets: IQ_EMAIL and IQ_PASS.
The script polls active_id 1861 by default; set IQ_ACTIVE_ID if the verified
asset ID for the intended OTC pair differs.

Before enabling poll mode:
- Confirm myiq==0.1.3 is the same dependency/version used by the verified V7.2
  polling probe.
- Confirm the IQOption constructor/authentication interface against that probe.
- Confirm get_candles(active_id, 60, limit) returns candle dicts with timestamps
  and OHLC fields in the schema normalized by this script.
- Run a short, supervised poll and inspect the artifact.
No order execution is implemented or authorized by this package.

NOT FINANCIAL ADVICE. This is software research, not a recommendation to trade.
