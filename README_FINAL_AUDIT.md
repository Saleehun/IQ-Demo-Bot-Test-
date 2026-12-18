# IQ OTC Trend Rider — final read-only DRY package

**Read-only. DRY. No orders, real or demo, can be sent by this code.**
Existing `spikefade_v1` is not imported, referenced or modified.

## Files (put all in the repository ROOT, workflow in `.github/workflows/`)

| File | Purpose |
|---|---|
| `iq_otc_trend_rider_dry.py` | the implementation (Python standard library only, plus `myiq` for live modes) |
| `test_iq_otc_trend_rider_dry.py` | 110 offline tests |
| `.github/workflows/iq-otc-trend-rider-dry.yml` | GitHub Actions workflow (manual trigger) |
| `requirements.txt` | `myiq==0.1.3`, `PyYAML==6.0.3` (tests only) |
| `FINAL_AUDIT_REPORT.md` | PASS / FAIL / NOT VERIFIED checklist with evidence |

The older `*_v1` files and `iq-otc-trend-rider-dry-v1.yml` can stay in the repo; they do not conflict.
You may delete them later if you want a cleaner repo.

## Android steps (GitHub app or browser)
1. Add the files above to the repo (Add file → Create new file; paste each file's content; for the workflow, type the path `.github/workflows/iq-otc-trend-rider-dry.yml` as the file name).
2. Secrets `IQ_EMAIL` and `IQ_PASS` must already exist (Settings → Secrets and variables → Actions). They are used only in the final run step and are redacted from logs.
3. **First run: Actions → "IQ OTC Trend Rider DRY (final)" → Run workflow → mode = `inspect`.**
   This runs the unit tests and records the real installed `myiq` API (method signatures, `Candle` fields). No login.
4. **Second run: mode = `poll`, pair `EURUSD_OTC`, cycles `5`, catalogue `turbo`.**
   This resolves the pair from the live catalogue, fetches candles each minute, and logs evidence.
5. Download the artifact `iq-otc-trend-rider-dry-evidence` (contains `api_inspection.json`, `poll_summary.json`, `trend_rider.log`, and signals CSV if any).

## What a healthy `poll` log looks like
`CONNECTED` → `CATALOGUE_SHAPE` → `RESOLVED pair=… active_id=…` → `RAW_SHAPE {…"has_from_time": true…}` →
`NO_SIGNAL reason=…` or `DRY_SIGNAL … NO_ORDER_PLACED` → `SUMMARY … "order_count": 0`.
The workflow turns red (exit 1) if auth fails, the instrument is missing/closed, every cycle fails, or limits are hit.

## Rules implemented (all mandatory; any failure → no signal)
M1 closed candle only • EMA20 vs EMA50 sets direction • RSI14 CALL 50–70 / PUT 30–50 (inclusive) •
ADX14 ≥ 20 and rising in ≥ 2 of last 3 comparisons • +DI/−DI agree • rejection candle • one active signal per pair
(blocked until the 2-minute simulated expiry) • duplicate candle suppression • fixed $1 / 84% simulation only, no stake changes.

## Data-safety rules
Timestamps come only from explicit fields (`from_time`, `from`, …), never from `id`; values outside 2000–2100 are rejected
(this is what prevents 1970 dates). Candles must sit on 60-second boundaries, be unique, ascending, have valid OHLC.
"Closed" is decided by the clock (open + 60 s elapsed), not by position. Stale (>90 s since close), future, frozen-flat,
too-short (<100 contiguous candles) or gappy data is rejected and logged with a category
(`MALFORMED`, `SESSION_GAP`, `STALE`, `FUTURE`, `FROZEN_FEED`, `EMPTY`, `INSUFFICIENT_HISTORY`, `TRANSPORT_FAIL`).
A gap is reported as a gap (with the missing-minute count), not as corruption; the program cannot tell a genuine session
break from lost data, so it fails closed.

## Limitations (read before trusting anything)
* Offline tests do **not** prove broker compatibility. The live `myiq` response schema, catalogue shape and
  closed-candle semantics were **not** verified in the build environment (no network). The `inspect` and `poll` runs above are how you obtain that evidence.
* The `rejection candle` rule is an **interpretation** (the spec says "full-back rejection candle"). See report.
* Offline ledgers use candle-proxy settlement, not broker settlement. Break-even at 84% payout is ≈54.35%; indicator agreement or a small sample proves nothing about profitability.
* The catalogue type defaults to `turbo` (what the myiq README documents); `binary` is selectable but unverified.
