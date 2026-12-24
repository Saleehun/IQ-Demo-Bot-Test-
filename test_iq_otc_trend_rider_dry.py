"""Offline tests for iq_otc_trend_rider_dry. No network, no broker, no credentials.

Passing these tests does NOT prove live broker compatibility.
"""
import ast
import asyncio
import io
import json
import logging
import math
import random
import re
import tempfile
import unittest
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace

import iq_otc_trend_rider_dry as m

HERE = Path(__file__).resolve().parent
MAIN_SRC = HERE / "iq_otc_trend_rider_dry.py"
T0 = 1_800_000_000  # multiple of 60


import contextlib
import functools


@contextlib.contextmanager
def flags(**kw):
    """Temporarily set module settings (restored afterwards)."""
    old = {k: getattr(m, k) for k in kw}
    for k, v in kw.items():
        setattr(m, k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            setattr(m, k, v)


def enabled(**kw):
    """Decorator: run a test with some (normally disabled) rules switched on."""
    def deco(fn):
        @functools.wraps(fn)
        def wrapper(self, *a, **k):
            with flags(**kw):
                return fn(self, *a, **k)
        return wrapper
    return deco


# ---------------------------------------------------------------- helpers
def gen_rows(seed, drift, n=160, start=T0, key="from_time"):
    """Deterministic synthetic M1 candles (uses only Random.random())."""
    r = random.Random(seed)
    p, out = 1.1, []
    for i in range(n):
        o = p
        c = o + drift + (r.random() - 0.5) * 0.0006
        hi = max(o, c) + r.random() * 0.0004
        lo = min(o, c) - r.random() * 0.0004
        out.append({key: start + i * 60, "open": o, "high": hi, "low": lo, "close": c})
        p = c
    return out


CALL_CASE = (4, 0.00004, 142)     # seed, drift, index of the candle that fires a CALL (found by search)
PUT_CASE = (7, -0.00004, 108)    # same for PUT
CALL_N = CALL_CASE[2] + 1


def call_rows(extra=0, start=T0):
    """Deterministic candles whose LAST row fires a CALL under the current rules."""
    return gen_rows(CALL_CASE[0], CALL_CASE[1], n=CALL_N + extra, start=start)


def flat_trend_rows(n=120, start=T0):
    return [{"from_time": start + i * 60, "open": 1.1 + i * 1e-5, "max": 1.1 + i * 1e-5 + 2e-5,
             "min": 1.1 + i * 1e-5 - 2e-5, "close": 1.1 + i * 1e-5 + 1e-5} for i in range(n)]


def now_after(rows, extra=10.0):
    return rows[-1]["from_time"] + 60 + extra


# Independent textbook reference (Fraction arithmetic, different code structure)
def ref_rsi(closes, n=14):
    c = [Fraction(x).limit_denominator(10**9) for x in closes]
    ups = [max(c[i] - c[i - 1], 0) for i in range(1, len(c))]
    dns = [max(c[i - 1] - c[i], 0) for i in range(1, len(c))]
    ag, al = sum(ups[:n]) / n, sum(dns[:n]) / n
    res = {n: ag, }
    out = {n: (100 - 100 / (1 + ag / al)) if al else Fraction(100)}
    for k in range(n, len(ups)):
        ag = (ag * (n - 1) + ups[k]) / n
        al = (al * (n - 1) + dns[k]) / n
        out[k + 1] = (100 - 100 / (1 + ag / al)) if al else Fraction(100)
    return {k: float(v) for k, v in out.items()}


def ref_adx(h, l, c, n=14):
    N = len(c)
    F = lambda x: Fraction(x).limit_denominator(10**9)
    h, l, c = [F(x) for x in h], [F(x) for x in l], [F(x) for x in c]
    tr, p, mm = {}, {}, {}
    for i in range(1, N):
        u, d = h[i] - h[i - 1], l[i - 1] - l[i]
        p[i] = u if (u > d and u > 0) else Fraction(0)
        mm[i] = d if (d > u and d > 0) else Fraction(0)
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    # Wilder smoothing expressed as running AVERAGES (m.py uses running sums)
    atr, ap, am = sum(tr[i] for i in range(1, n + 1)) / n, sum(p[i] for i in range(1, n + 1)) / n, \
        sum(mm[i] for i in range(1, n + 1)) / n
    pdi, mdi, dx = {}, {}, {}
    for i in range(n, N):
        if i > n:
            atr = (atr * (n - 1) + tr[i]) / n
            ap = (ap * (n - 1) + p[i]) / n
            am = (am * (n - 1) + mm[i]) / n
        pdi[i], mdi[i] = 100 * ap / atr, 100 * am / atr
        dx[i] = 100 * abs(pdi[i] - mdi[i]) / (pdi[i] + mdi[i]) if (pdi[i] + mdi[i]) else Fraction(0)
    adx = {2 * n - 1: sum(dx[i] for i in range(n, 2 * n)) / n}
    for i in range(2 * n, N):
        adx[i] = (adx[i - 1] * (n - 1) + dx[i]) / n
    f = lambda d: {k: float(v) for k, v in d.items()}
    return f(pdi), f(mdi), f(adx)


def snap(**kw):
    base = dict(ts=T0, open=10.0, high=10.23, low=9.5, close=10.2, ema20=10.1, ema50=9.8, rsi14=60.0,
                adx_hist=(20.0, 21.0, 22.0, 23.0), plus_di=30.0, minus_di=10.0,
                ema20_prev=10.05, ema50_prev=9.79, atr14=0.4, chop_crosses=0)
    base.update(kw)
    return m.Snapshot(**base)


def put_snap(**kw):
    base = dict(open=10.2, high=10.7, low=9.97, close=10.0, ema20=10.1, ema50=10.4, rsi14=40.0,
                plus_di=10.0, minus_di=30.0, ema20_prev=10.15, ema50_prev=10.41)
    base.update(kw)
    return snap(**base)


# ---------------------------------------------------------------- timestamps
class TimestampTests(unittest.TestCase):
    def test_from_time_supported(self):
        c = m.normalize_candles(flat_trend_rows())
        self.assertEqual(c[0].ts, T0)

    def test_from_field_supported(self):
        rows = [{("from" if k == "from_time" else k): v for k, v in r.items()} for r in flat_trend_rows()]
        self.assertEqual(m.normalize_candles(rows)[0].ts, T0)

    def test_epoch_units(self):
        for mult in (1, 1000, 10**6, 10**9):
            self.assertEqual(m.epoch_seconds(T0 * mult), T0)

    def test_iso_aware_ok_naive_rejected(self):
        self.assertEqual(m.epoch_seconds("2027-01-15T08:00:00+00:00"), 1_800_000_000.0)
        self.assertEqual(m.epoch_seconds("2027-01-15T08:00:00Z"), 1_800_000_000.0)
        with self.assertRaisesRegex(ValueError, "naive"):
            m.epoch_seconds("2027-01-15T08:00:00")

    def test_numeric_string_ok(self):
        self.assertEqual(m.epoch_seconds(str(T0)), T0)

    def test_invalid_values_rejected(self):
        for bad in (None, True, float("nan"), float("inf"), "abc", [], {}):
            with self.assertRaises(ValueError):
                m.epoch_seconds(bad)

    def test_1970_regression_small_values_rejected(self):
        # Run 50289682321 showed 1970-01-13T16:34:49 (= 1,096,489 s): an ID read as a timestamp.
        with self.assertRaisesRegex(ValueError, "outside"):
            m.epoch_seconds(1_096_489)
        with self.assertRaises(ValueError):
            m.epoch_seconds(12345)

    def test_id_is_never_used_as_timestamp(self):
        rows = [{k: v for k, v in r.items() if k != "from_time"} | {"id": 1_096_489 + i}
                for i, r in enumerate(flat_trend_rows())]
        with self.assertRaisesRegex(ValueError, "never interpreted as timestamps"):
            m.normalize_candles(rows)

    def test_id_ignored_when_from_time_present(self):
        rows = [dict(r, id=5 + i) for i, r in enumerate(flat_trend_rows())]
        c = m.normalize_candles(rows)
        self.assertEqual(c[0].ts, T0)
        self.assertGreater(c[0].ts, 1_700_000_000)

    def test_conflicting_time_fields_rejected(self):
        rows = flat_trend_rows()
        rows[3]["from"] = rows[3]["from_time"] + 60
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            m.normalize_candles(rows)

    def test_at_field_not_used_as_open_time(self):
        rows = [{k: v for k, v in r.items() if k != "from_time"} | {"at": (T0 + i * 60) * 10**9}
                for i, r in enumerate(flat_trend_rows())]
        with self.assertRaisesRegex(ValueError, "Missing explicit"):
            m.normalize_candles(rows)

    def test_boundary_enforced(self):
        rows = flat_trend_rows()
        rows[5]["from_time"] += 7
        with self.assertRaisesRegex(ValueError, "60s boundary"):
            m.normalize_candles(rows)

    def test_to_time_duration_checked(self):
        rows = flat_trend_rows()
        for r in rows:
            r["to_time"] = r["from_time"] + 60
        m.normalize_candles(rows)
        rows[2]["to_time"] = rows[2]["from_time"] + 120
        with self.assertRaisesRegex(ValueError, "duration"):
            m.normalize_candles(rows)

    def test_model_like_object_supported(self):
        @dataclass
        class Candle:
            from_time: int
            open: float
            max: float
            min: float
            close: float
            id: int = 7
        data = [Candle(r["from_time"], r["open"], r["max"], r["min"], r["close"]) for r in flat_trend_rows()]
        self.assertEqual(len(m.normalize_candles(data)), 120)

    def test_pydantic_style_model_dump(self):
        class Fake:
            def __init__(self, d): self._d = d
            def model_dump(self): return self._d
        data = [Fake(r) for r in flat_trend_rows()]
        self.assertEqual(len(m.normalize_candles(data)), 120)


# ---------------------------------------------------------------- integrity
class IntegrityTests(unittest.TestCase):
    def test_empty_and_none(self):
        with self.assertRaises(m.EmptyResponseError):
            m.normalize_candles([])
        with self.assertRaises(m.EmptyResponseError):
            m.normalize_candles(None)

    def test_wrong_type_and_awaitable(self):
        with self.assertRaises(m.MalformedDataError):
            m.normalize_candles("text")

        async def coro():
            return []
        c = coro()
        try:
            with self.assertRaises(TypeError):
                m.normalize_candles(c)
        finally:
            c.close()

    def test_duplicate_timestamp(self):
        rows = flat_trend_rows()
        rows[4] = dict(rows[3])
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            m.normalize_candles(rows)

    def test_out_of_order(self):
        rows = flat_trend_rows()
        rows[4], rows[5] = rows[5], rows[4]
        with self.assertRaisesRegex(ValueError, "chronological"):
            m.normalize_candles(rows)

    def test_ohlc_violations(self):
        for field, value in (("min", 9.0 + 100), ("max", 0.5), ("open", -1.0), ("close", float("nan")),
                             ("close", "x"), ("open", None)):
            rows = flat_trend_rows()
            rows[10][field] = value
            with self.assertRaises(ValueError, msg=f"{field}={value!r}"):
                m.normalize_candles(rows)

    def test_missing_price_field(self):
        rows = flat_trend_rows()
        del rows[3]["close"]
        with self.assertRaisesRegex(ValueError, "missing required"):
            m.normalize_candles(rows)


# ---------------------------------------------------------------- gaps / closed / fresh
class ContinuityFreshnessTests(unittest.TestCase):
    def test_split_runs_and_gap_sizes(self):
        rows = flat_trend_rows(30)
        del rows[10:13]
        runs, gaps = m.split_runs(m.normalize_candles(rows))
        self.assertEqual([len(r) for r in runs], [10, 17])
        self.assertEqual(gaps[0].missing_minutes, 3)

    def test_session_gap_is_distinguished_from_malformed(self):
        rows = flat_trend_rows(150)
        del rows[100:110]
        now = now_after(rows)
        with self.assertRaises(m.SessionGapError) as ctx:
            m.process_cycle(rows, now, "EURUSD_OTC", m.PairState())
        self.assertEqual(ctx.exception.category, "SESSION_GAP")
        self.assertEqual(m.MalformedDataError.category, "MALFORMED")
        self.assertIn("failing closed", str(ctx.exception))

    def test_old_gap_with_long_recent_run_is_tolerated(self):
        rows = flat_trend_rows(260)
        del rows[10:15]
        res = m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())
        self.assertEqual(res.info["gap_count"], 1)
        self.assertGreaterEqual(res.info["run_length"], m.MIN_CONTIGUOUS_CANDLES)

    def test_insufficient_history(self):
        rows = flat_trend_rows(60)
        with self.assertRaises(m.InsufficientHistoryError):
            m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())

    def test_forming_candle_is_dropped_by_time(self):
        rows = flat_trend_rows(120)
        now = rows[-1]["from_time"] + 30       # last candle only 30s old -> forming
        res = m.process_cycle(rows, now, "EURUSD_OTC", m.PairState())
        self.assertEqual(res.info["forming_dropped"], 1)
        self.assertEqual(res.info["last_closed_open_utc"], m.iso_utc(rows[-2]["from_time"]))

    def test_all_closed_response_not_wrongly_trimmed(self):
        rows = flat_trend_rows(120)
        res = m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())
        self.assertEqual(res.info["forming_dropped"], 0)

    def test_stale_rejected(self):
        rows = flat_trend_rows(120)
        with self.assertRaisesRegex(ValueError, "stale"):
            m.process_cycle(rows, now_after(rows, 500), "EURUSD_OTC", m.PairState())

    def test_future_rejected(self):
        rows = flat_trend_rows(120)
        with self.assertRaisesRegex(ValueError, "future"):
            m.process_cycle(rows, rows[-1]["from_time"] - 120, "EURUSD_OTC", m.PairState())

    def test_frozen_feed_rejected(self):
        rows = flat_trend_rows(120)
        for r in rows[-6:]:
            r.update(open=1.2, max=1.2, min=1.2, close=1.2)
        with self.assertRaises(m.FrozenFeedError):
            m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())


# ---------------------------------------------------------------- indicators
class IndicatorTests(unittest.TestCase):
    def test_ema_hand_calculation(self):
        out = m.ema([1, 2, 3, 4, 5], 3)
        self.assertTrue(math.isnan(out[0]) and math.isnan(out[1]))
        self.assertEqual(out[2:], [2.0, 3.0, 4.0])

    def test_ema_warmup_positions(self):
        v = list(range(1, 80))
        self.assertTrue(math.isnan(m.ema(v, 50)[48]))
        self.assertFalse(math.isnan(m.ema(v, 50)[49]))
        self.assertFalse(math.isnan(m.ema(v, 20)[19]))

    def test_rsi_matches_exact_reference(self):
        rng = random.Random(5)
        closes, p = [], 100.0
        for _ in range(120):
            p += rng.random() - 0.5
            closes.append(round(p, 4))
        ref, got = ref_rsi(closes), m.rsi(closes)
        for k, v in ref.items():
            self.assertAlmostEqual(got[k], v, places=7, msg=f"idx {k}")
        self.assertTrue(math.isnan(got[13]))

    def test_rsi_worked_example_approximate(self):
        # Widely published 14-period worked example (values recalled from memory, so only a
        # loose +-0.1 sanity check; exact correctness is established by the Fraction reference).
        closes = [44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08, 45.89, 46.03,
                  45.61, 46.28, 46.28, 46.00, 46.03, 46.41, 46.22, 45.64]
        got = m.rsi(closes)[14:]
        for g, e in zip(got, (70.53, 66.32, 66.55, 69.41, 66.36, 57.97)):
            self.assertAlmostEqual(g, e, delta=0.1)

    def test_rsi_extremes(self):
        self.assertEqual(m.rsi([float(i) for i in range(1, 40)])[-1], 100.0)
        self.assertEqual(m.rsi([5.0] * 40)[-1], 50.0)
        self.assertEqual(m.rsi([float(40 - i) for i in range(40)])[-1], 0.0)

    def test_adx_di_match_exact_reference(self):
        rows = m.normalize_candles(gen_rows(11, 0.00002, n=140))
        h, l, c = [x.high for x in rows], [x.low for x in rows], [x.close for x in rows]
        pdi, mdi, adx = m.adx_di(h, l, c)
        rp, rm, ra = ref_adx(h, l, c)
        for k, v in rp.items():
            self.assertAlmostEqual(pdi[k], v, places=6)
            self.assertAlmostEqual(mdi[k], rm[k], places=6)
        for k, v in ra.items():
            self.assertAlmostEqual(adx[k], v, places=6)

    def test_adx_warmup_positions(self):
        rows = m.normalize_candles(gen_rows(2, 0.0, n=60))
        pdi, mdi, adx = m.adx_di([x.high for x in rows], [x.low for x in rows], [x.close for x in rows])
        self.assertTrue(math.isnan(pdi[13]) and not math.isnan(pdi[14]))
        self.assertTrue(math.isnan(adx[26]) and not math.isnan(adx[27]))

    def test_adx_strong_uptrend_directional(self):
        n = 80
        c = [100 + i for i in range(n)]
        pdi, mdi, adx = m.adx_di([x + 0.5 for x in c], [x - 0.5 for x in c], c)
        self.assertGreater(pdi[-1], mdi[-1])
        self.assertGreater(adx[-1], 40)

    def test_atr_matches_exact_reference_and_hand_value(self):
        n = 40
        high, low, close = [11.0] * n, [9.0] * n, [10.0] * n
        got = m.atr(high, low, close)
        self.assertTrue(math.isnan(got[13]))
        self.assertAlmostEqual(got[14], 2.0)
        self.assertAlmostEqual(got[-1], 2.0)
        rows = m.normalize_candles(gen_rows(11, 0.00002, n=140))
        h, l, c = [x.high for x in rows], [x.low for x in rows], [x.close for x in rows]
        F = lambda x: Fraction(x).limit_denominator(10**9)
        tr = {i: max(F(h[i]) - F(l[i]), abs(F(h[i]) - F(c[i - 1])), abs(F(l[i]) - F(c[i - 1]))) for i in range(1, 140)}
        ref = sum(tr[i] for i in range(1, 15)) / 14
        refs = {14: ref}
        for i in range(15, 140):
            ref = (ref * 13 + tr[i]) / 14
            refs[i] = ref
        calc = m.atr(h, l, c)
        for i, v in refs.items():
            self.assertAlmostEqual(calc[i], float(v), places=8)

    def test_snapshot_uses_slope_lookback_and_atr(self):
        n = 60
        ind = {"ema20": [float(i) for i in range(n)], "ema50": [float(i) * 2 for i in range(n)],
               "rsi14": [60.0] * n, "plus_di": [30.0] * n, "minus_di": [10.0] * n,
               "adx14": [25.0] * n, "atr14": [0.7] * n}
        cs = [m.Candle(T0 + 60 * i, 10, 10.1, 9.9, 10) for i in range(n)]
        sn = m.snapshot_at(cs, ind, 50)
        self.assertEqual(sn.ema20_prev, 50 - m.EMA_SLOPE_LOOKBACK)
        self.assertEqual(sn.ema50_prev, 2.0 * (50 - m.EMA_SLOPE_LOOKBACK))
        self.assertEqual(sn.atr14, 0.7)
        early = m.snapshot_at(cs, ind, 1)
        self.assertTrue(math.isnan(early.ema20_prev))

    def test_ema20_cross_counter(self):
        ema_line = [10.0] * 12
        mk = lambda closes: [m.Candle(T0 + 60 * i, c, c + 0.01, c - 0.01, c) for i, c in enumerate(closes)]
        calm = mk([10.1] * 12)
        zig = mk([10.1, 9.9, 10.1, 9.9, 10.1, 9.9, 10.1, 9.9, 10.1, 9.9, 10.1, 9.9])
        self.assertEqual(m.ema20_crosses(calm, ema_line, 11, 10), 0)
        self.assertEqual(m.ema20_crosses(zig, ema_line, 11, 10), 9)
        touch = mk([10.1, 10.0, 10.1, 10.1, 10.1, 10.1, 10.1, 10.1, 10.1, 10.1, 10.1, 10.1])   # a touch is not a cross
        self.assertEqual(m.ema20_crosses(touch, ema_line, 11, 10), 0)

    def test_no_look_ahead(self):
        cs = m.normalize_candles(gen_rows(3, 0.00004, n=160))
        full = m.compute_indicators(cs)
        part = m.compute_indicators(cs[:120])
        for key in full:
            for i in range(120):
                a, b = full[key][i], part[key][i]
                self.assertTrue((math.isnan(a) and math.isnan(b)) or a == b, f"{key}[{i}]")

    def test_zero_range_gives_nan_not_crash(self):
        flat = [100.0] * 60
        pdi, mdi, adx = m.adx_di(flat, flat, flat)
        self.assertTrue(math.isnan(adx[-1]))


# ---------------------------------------------------------------- strategy
class StrategyTests(unittest.TestCase):
    def test_correct_call(self):
        d = m.decide(snap())
        self.assertEqual((d.direction, d.reason, d.pattern), ("CALL", "SIGNAL", "HAMMER"))
    def test_correct_put(self):
        d = m.decide(put_snap())
        self.assertEqual((d.direction, d.reason, d.pattern), ("PUT", "SIGNAL", "INVERTED_HAMMER"))
    def test_wrong_trend_rejected(self):
        # EMAs say uptrend (and point up) but RSI/DI/candle are the PUT setup -> not a signal
        up_trend = dict(ema20=10.6, ema50=10.3, ema20_prev=10.55, ema50_prev=10.29)
        self.assertEqual(m.decide(put_snap(**up_trend)).reason, "RSI_OUT_OF_RANGE")
        self.assertEqual(m.decide(snap(ema20=10.0, ema50=10.0)).reason, "NO_TREND")

    @enabled(REQUIRE_EMA_POINTING=True)
    def test_emas_must_both_point_in_trade_direction(self):
        self.assertEqual(m.decide(snap(ema20_prev=10.2)).reason, "EMA_NOT_POINTING")      # EMA20 falling
        self.assertEqual(m.decide(snap(ema50_prev=10.0)).reason, "EMA_NOT_POINTING")      # EMA50 flat
        self.assertEqual(m.decide(snap(ema50_prev=10.5)).reason, "EMA_NOT_POINTING")      # EMA50 falling
        self.assertEqual(m.decide(put_snap(ema20_prev=10.05)).reason, "EMA_NOT_POINTING")  # EMA20 rising in a PUT
        self.assertEqual(m.decide(put_snap(ema50_prev=10.3)).reason, "EMA_NOT_POINTING")   # EMA50 flat in a PUT

    def test_rsi_outside_range(self):
        for rsi in (45.0, 70.1, 90.0):
            self.assertEqual(m.decide(snap(rsi14=rsi)).reason, "RSI_OUT_OF_RANGE", rsi)
        for rsi in (29.9, 55.0, 10.0):
            self.assertEqual(m.decide(put_snap(rsi14=rsi)).reason, "RSI_OUT_OF_RANGE", rsi)

    @enabled(RSI_DEAD_ZONE=2.0)
    def test_rsi_dead_zone_around_50(self):
        for rsi in (48.5, 50.0, 51.99):
            self.assertEqual(m.decide(snap(rsi14=rsi)).reason, "RSI_NEAR_50", rsi)
            self.assertEqual(m.decide(put_snap(rsi14=rsi)).reason, "RSI_NEAR_50", rsi)

    def test_rsi_boundaries_inclusive(self):
        for rsi in (50.0, 70.0):
            self.assertEqual(m.decide(snap(rsi14=rsi)).direction, "CALL", rsi)
        for rsi in (30.0, 50.0):
            self.assertEqual(m.decide(put_snap(rsi14=rsi)).direction, "PUT", rsi)
    @enabled(REQUIRE_CHOP_FILTER=True)
    def test_choppy_ema20_blocks_trade(self):
        self.assertEqual(m.decide(snap(chop_crosses=2)).direction, "CALL")
        self.assertEqual(m.decide(snap(chop_crosses=3)).reason, "CHOPPY_EMA20")
        self.assertEqual(m.decide(put_snap(chop_crosses=5)).reason, "CHOPPY_EMA20")

    @enabled(REQUIRE_PULLBACK=True)
    def test_pullback_required(self):
        # CALL: low must come within 0.5 x ATR (0.2) of EMA20 (10.1) and the candle must close above it
        self.assertEqual(m.decide(snap(low=10.31, open=10.35, close=10.45, high=10.46)).reason, "NO_PULLBACK")
        self.assertEqual(m.decide(snap(ema20=10.25)).reason, "NO_PULLBACK")                 # closes below EMA20 (10.2 < 10.25)
        self.assertEqual(m.decide(snap(low=10.3, open=10.3, close=10.4, high=10.41)).reason, "NO_PULLBACK")
        # PUT mirror: high must reach EMA20 - 0.2 and the candle must close below EMA20
        self.assertEqual(m.decide(put_snap(high=9.85, open=9.84, close=9.7, low=9.6)).reason, "NO_PULLBACK")
        self.assertEqual(m.decide(put_snap(ema20=9.95)).reason, "NO_PULLBACK")              # closes above EMA20 (10.0 > 9.95)

    @enabled(REQUIRE_PULLBACK=True)
    def test_pullback_reach_boundary(self):
        # reach limit = ema20 + 0.5*atr = 10.3: just inside passes the pullback rule (then fails the hammer rule)
        self.assertEqual(m.decide(snap(low=10.29, open=10.31, close=10.45, high=10.46, atr14=0.4)).reason,
                         "NO_REJECTION_CANDLE")
        # just outside fails the pullback rule itself
        self.assertEqual(m.decide(snap(low=10.31, open=10.32, close=10.45, high=10.46, atr14=0.4)).reason,
                         "NO_PULLBACK")

    def test_signal_flags_adx_above_preferred_25(self):
        rows = call_rows()
        res = m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())
        self.assertEqual(res.signal.adx_above_preferred_25, res.signal.adx14 > 25)

    @enabled(REQUIRE_TREND_STRENGTH=True)
    def test_trend_strength_confirmation(self):
        # |EMA20-EMA50| must be at least 0.5 x ATR14 (0.2 here)
        self.assertEqual(m.decide(snap(ema20=10.1, ema50=9.95, ema50_prev=9.94)).reason, "TREND_TOO_WEAK")   # gap .15
        self.assertEqual(m.decide(snap(ema20=10.1, ema50=9.85, ema50_prev=9.84)).direction, "CALL")          # gap .25
        self.assertEqual(m.decide(put_snap(ema20=10.1, ema50=10.25, ema50_prev=10.26)).reason, "TREND_TOO_WEAK")
        old = m.REQUIRE_TREND_STRENGTH
        m.REQUIRE_TREND_STRENGTH = False
        try:
            self.assertEqual(m.decide(snap(ema20=10.1, ema50=10.0, ema50_prev=9.99)).direction, "CALL")
        finally:
            m.REQUIRE_TREND_STRENGTH = old

    @enabled(REQUIRE_FOLLOW_THROUGH=True)
    def test_follow_through_confirmation(self):
        cs = [m.Candle(T0 + 60 * k, 10, 10.1, 9.9, 10) for k in range(60)]
        hammer = m.Candle(T0 + 60 * 58, 10.0, 10.23, 9.5, 10.2)
        ind = {"ema20": [10.1] * 60, "ema50": [9.8] * 60, "rsi14": [60.0] * 60, "plus_di": [30.0] * 60,
               "minus_di": [10.0] * 60, "adx14": [20.0 + 0.5 * k for k in range(60)], "atr14": [0.4] * 60}
        ind["ema20"] = [10.1 + 0.01 * (k - 58) for k in range(60)]      # rising; 10.10 at the hammer
        ind["ema50"] = [9.8 + 0.01 * (k - 58) for k in range(60)]       # rising; gap 0.30 >= 0.5 x ATR
        def case(conf):
            c = list(cs)
            c[58], c[59] = hammer, conf
            return m.evaluate(c, ind, 59)[0]
        good = m.Candle(T0 + 60 * 59, 10.2, 10.35, 10.19, 10.3)          # green, closes above the hammer's close
        self.assertEqual(case(good).direction, "CALL")
        red = m.Candle(T0 + 60 * 59, 10.2, 10.22, 10.0, 10.05)
        self.assertEqual(case(red).reason, "NO_FOLLOW_THROUGH")
        weak = m.Candle(T0 + 60 * 59, 10.1, 10.25, 10.05, 10.15)         # green but closes below the hammer's close (10.2)
        self.assertEqual(case(weak).reason, "NO_FOLLOW_THROUGH")
        old = m.REQUIRE_FOLLOW_THROUGH
        m.REQUIRE_FOLLOW_THROUGH = False
        try:
            self.assertEqual(m.evaluate(cs, ind, 59)[1].ts, cs[59].ts)    # off: the evaluated candle is the hammer itself
        finally:
            m.REQUIRE_FOLLOW_THROUGH = old

    def test_disabled_rules_are_really_off_by_default(self):
        for name in ("REQUIRE_EMA_POINTING", "REQUIRE_PULLBACK", "REQUIRE_CHOP_FILTER", "REQUIRE_TREND_STRENGTH",
                     "REQUIRE_FOLLOW_THROUGH", "REJ_REQUIRE_CLOSE_DIRECTION"):
            self.assertIs(getattr(m, name), False, name)
        self.assertEqual(m.RSI_DEAD_ZONE, 0.0)
        self.assertTrue(m.REQUIRE_ADX_RISING)                                # the user kept ADX rising
        self.assertEqual(m.EXPIRY_SECONDS, 60)
        # a setup that the removed rules used to refuse now passes: EMAs not pointing, price far from EMA20,
        # choppy, RSI exactly 50, weak trend, red hammer
        d = m.decide(snap(ema20_prev=10.5, ema50_prev=9.9, ema20=10.1, ema50=10.05, rsi14=50.0, chop_crosses=9,
                          open=10.2, close=10.0, low=9.5, high=10.23, atr14=5.0))
        self.assertEqual((d.direction, d.pattern), ("CALL", "HAMMER"))

    def test_adx_rising_switch(self):
        flat = snap(adx_hist=(25.0, 24.0, 23.0, 22.0))
        self.assertEqual(m.decide(flat).reason, "ADX_NOT_RISING")
        old = m.REQUIRE_ADX_RISING
        m.REQUIRE_ADX_RISING = False
        try:
            self.assertEqual(m.decide(flat).direction, "CALL")
        finally:
            m.REQUIRE_ADX_RISING = old

    def test_adx_below_threshold(self):
        self.assertEqual(m.decide(snap(adx_hist=(15.0, 16.0, 17.0, 19.99))).reason, "ADX_BELOW_20")
        self.assertEqual(m.decide(snap(adx_hist=(15.0, 16.0, 17.0, 20.0))).direction, "CALL")

    def test_adx_not_rising(self):
        self.assertEqual(m.decide(snap(adx_hist=(25.0, 24.0, 23.0, 22.0))).reason, "ADX_NOT_RISING")
        self.assertEqual(m.decide(snap(adx_hist=(25.0, 26.0, 25.5, 25.0))).reason, "ADX_NOT_RISING")  # 1 of 3

    def test_adx_rising_two_of_three_ok(self):
        self.assertEqual(m.decide(snap(adx_hist=(25.0, 24.0, 25.0, 26.0))).direction, "CALL")  # 2 of 3

    def test_di_disagreement(self):
        self.assertEqual(m.decide(snap(plus_di=10.0, minus_di=30.0)).reason, "DI_DISAGREES")
        self.assertEqual(m.decide(put_snap(plus_di=30.0, minus_di=10.0)).reason, "DI_DISAGREES")

    def test_missing_rejection_candle(self):
        # CALL needs a long LOWER wick; PUT needs a long UPPER wick
        self.assertEqual(m.decide(snap(low=10.0, high=10.2)).reason, "NO_REJECTION_CANDLE")     # no wick
        self.assertEqual(m.decide(put_snap(high=10.2, low=10.0)).reason, "NO_REJECTION_CANDLE")
        self.assertEqual(m.decide(snap(open=10.0, close=10.2, high=10.7, low=10.0)).reason,
                         "NO_REJECTION_CANDLE")                                                  # upper wick only
        self.assertEqual(m.decide(put_snap(open=10.2, close=10.0, high=10.2, low=9.5)).reason,
                         "NO_REJECTION_CANDLE")                                                  # lower wick only

    def test_hammer_shape_rules(self):
        h = lambda o, c, hi, lo, d="CALL": m.rejection_candle(
            {"open": o, "close": c, "high": hi, "low": lo}, d)
        # textbook hammer: small body near the top, long lower wick, tiny upper wick
        self.assertTrue(h(10.00, 10.20, 10.23, 9.50))
        # user 2026-12-23: ANY colour is fine for the hammer shape (red hammer, doji-style hammer)
        self.assertTrue(h(10.20, 10.00, 10.23, 9.50))
        self.assertTrue(h(10.0, 10.0, 10.01, 9.50))
        # body too large (not "small body")
        self.assertFalse(h(9.7, 10.2, 10.23, 9.5))
        # lower wick not long enough (< 60% of range)
        self.assertFalse(h(10.0, 10.1, 10.15, 9.85))
        # long upper wick as well (not "little or no" opposite wick)
        self.assertFalse(h(10.0, 10.1, 10.9, 9.2))
        # inverted hammer for PUT mirrors the rule on the upper wick, either colour
        self.assertTrue(h(10.2, 10.0, 10.7, 9.97, "PUT"))
        self.assertTrue(h(10.0, 10.2, 10.7, 9.97, "PUT"))
        self.assertFalse(h(10.2, 10.0, 10.23, 9.50, "PUT"))
        # zero range and unknown direction
        self.assertFalse(h(1, 1, 1, 1))
        self.assertFalse(h(10.0, 10.2, 10.23, 9.5, "HOLD"))
    def test_each_hammer_threshold_is_independently_enforced(self):
        h = lambda o, c, hi, lo: m.rejection_candle({"open": o, "close": c, "high": hi, "low": lo}, "CALL")
        # reference: a valid hammer on a 1.0-range candle
        self.assertTrue(h(9.85, 9.92, 10.0, 9.0))
        # wick >= 2 x body fails ONLY (wick .62 < 2 x .33, everything else fine)
        self.assertFalse(h(9.62, 9.95, 10.0, 9.0))
        # opposite wick too long ONLY (upper .30)
        self.assertFalse(h(9.62, 9.72, 10.0, 9.0))
        # wick < 60% of range ONLY (wick .55/.99, body .25, upper .19)
        self.assertFalse(h(9.55, 9.80, 9.99, 9.0))
        # body > 1/3 of range (also breaks the wick rule; shape clearly not a hammer)
        self.assertFalse(h(9.4, 9.9, 10.0, 9.0))

    def test_colour_switch(self):
        red_hammer = {"open": 10.2, "close": 10.0, "high": 10.23, "low": 9.5}
        self.assertTrue(m.rejection_candle(red_hammer, "CALL"))           # default: any colour
        with flags(REJ_REQUIRE_CLOSE_DIRECTION=True):
            self.assertFalse(m.rejection_candle(red_hammer, "CALL"))       # colour switch on: needs a green candle
    def test_nan_inputs_insufficient(self):
        self.assertEqual(m.decide(snap(rsi14=float("nan"))).reason, "INSUFFICIENT_HISTORY")
        self.assertEqual(m.decide(snap(adx_hist=(float("nan"), 1, 2, 3))).reason, "INSUFFICIENT_HISTORY")

    def test_end_to_end_call_and_put_through_pipeline(self):
        for (seed, drift, idx), want in ((CALL_CASE, "CALL"), (PUT_CASE, "PUT")):
            rows = gen_rows(seed, drift, n=idx + 1)
            res = m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())
            self.assertEqual(res.status, "SIGNAL", res.reason)
            self.assertEqual(res.signal.direction, want)
            # independent re-verification of every condition with the reference implementation
            h, l, c = ([r[k] for r in rows] for k in ("high", "low", "close"))
            pdi, mdi, adx = ref_adx(h, l, c)
            ref_r = ref_rsi(c)
            last = len(rows) - 1
            i = last - 1 if m.REQUIRE_FOLLOW_THROUGH else last      # the hammer candle
            conf, ham = rows[last], rows[i]
            if m.REQUIRE_FOLLOW_THROUGH:                              # the confirmation candle agrees
                if want == "CALL":
                    self.assertTrue(conf["close"] > conf["open"] and conf["close"] > ham["close"])
                else:
                    self.assertTrue(conf["close"] < conf["open"] and conf["close"] < ham["close"])
            self.assertEqual(res.signal.candle_open_utc, m.iso_utc(conf["from_time"]))
            self.assertGreaterEqual(adx[i], 20)
            self.assertAlmostEqual(res.signal.adx14, adx[i], places=6)
            self.assertAlmostEqual(res.signal.rsi14, ref_r[i], places=6)
            self.assertEqual(pdi[i] > mdi[i], want == "CALL")
            self.assertGreaterEqual(sum(adx[j] > adx[j - 1] for j in range(i - 2, i + 1)), 2)
            self.assertEqual(res.signal.note, "DRY_SIGNAL_ONLY_NO_ORDER")

    def test_signal_is_only_on_closed_candle(self):
        rows = call_rows()
        forming_now = rows[-1]["from_time"] + 20      # signal candle still forming
        res = m.process_cycle(rows, forming_now, "EURUSD_OTC", m.PairState())
        self.assertNotEqual(res.status, "SIGNAL")     # evaluates the previous closed candle instead
        self.assertEqual(res.info["forming_dropped"], 1)


# ---------------------------------------------------------------- duplicates / active
class DuplicateTests(unittest.TestCase):
    def setUp(self):
        self.rows = call_rows()
        self.now = now_after(self.rows)

    def test_same_candle_not_reevaluated(self):
        st = m.PairState()
        first = m.process_cycle(self.rows, self.now, "EURUSD_OTC", st)
        second = m.process_cycle(self.rows, self.now + 5, "EURUSD_OTC", st)
        self.assertEqual(first.status, "SIGNAL")
        self.assertEqual(second.status, "DUPLICATE_SUPPRESSED")
        self.assertIsNone(second.signal)

    def test_series_moving_backwards_rejected(self):
        st = m.PairState()
        m.process_cycle(self.rows, self.now, "EURUSD_OTC", st)
        with self.assertRaises(m.MalformedDataError):
            short = self.rows[:-3]
            m.process_cycle(short, now_after(short), "EURUSD_OTC", st)

    def test_one_active_signal_per_pair(self):
        st = m.PairState()
        st.active_until = self.rows[-1]["from_time"] + 60 + 30   # still active when next entry would occur
        res = m.process_cycle(self.rows, self.now, "EURUSD_OTC", st)
        self.assertEqual(res.status, "ACTIVE_SIGNAL_BLOCK")
        self.assertIsNone(res.signal)

    def test_signal_allowed_when_previous_expired(self):
        st = m.PairState()
        st.active_until = self.rows[-1]["from_time"] + 60       # expires exactly at this entry
        self.assertEqual(m.process_cycle(self.rows, self.now, "EURUSD_OTC", st).status, "SIGNAL")

    def test_active_window_set_after_signal(self):
        st = m.PairState()
        res = m.process_cycle(self.rows, self.now, "EURUSD_OTC", st)
        self.assertEqual(st.active_until, self.rows[-1]["from_time"] + 60 + m.EXPIRY_SECONDS)
        self.assertEqual(res.signal.sim_expiry_utc, m.iso_utc(st.active_until))

    def test_pairs_have_independent_state(self):
        a, b = m.PairState(), m.PairState()
        m.process_cycle(self.rows, self.now, "EURUSD_OTC", a)
        self.assertEqual(m.process_cycle(self.rows, self.now, "GBPUSD_OTC", b).status, "SIGNAL")


# ---------------------------------------------------------------- backtest / settlement
class BacktestTests(unittest.TestCase):
    def test_settle_win_loss_tie_one_minute_expiry(self):
        def fut(entry, close1, close2=None, close3=None):
            cs = [m.Candle(T0 + 60, entry, max(entry, close1), min(entry, close1), close1)]
            for k, c in enumerate((close2, close3), start=2):
                if c is not None:
                    cs.append(m.Candle(T0 + 60 * k, entry, max(entry, c), min(entry, c), c))
            return cs
        self.assertEqual(m.EXPIRY_CANDLES, 1)
        win = m.settle_proxy(T0, "CALL", fut(1.0, 1.1))
        loss = m.settle_proxy(T0, "PUT", fut(1.0, 1.1))
        tie = m.settle_proxy(T0, "CALL", fut(1.0, 1.0))
        self.assertEqual((win["outcome_proxy"], win["net_pnl_proxy_usd"]), ("WIN", 0.84))
        self.assertEqual((loss["outcome_proxy"], loss["net_pnl_proxy_usd"]), ("LOSS", -1.0))
        self.assertEqual((tie["outcome_proxy"], tie["net_pnl_proxy_usd"]), ("TIE", 0.0))
        self.assertIn("NOT_BROKER", win["settlement_type"])
        # later candles do not change the 1-minute result, but 2/3-minute horizons use them
        two = fut(1.0, 1.1, 0.9, 1.2)
        self.assertEqual(m.settle_proxy(T0, "CALL", two)["outcome_proxy"], "WIN")
        self.assertEqual(m.settle_proxy(T0, "CALL", two, horizon=2)["outcome_proxy"], "LOSS")
        self.assertEqual(m.settle_proxy(T0, "CALL", two, horizon=3)["outcome_proxy"], "WIN")

    def test_settle_requires_contiguous_future(self):
        bad = [m.Candle(T0 + 300, 1, 1, 1, 1)]
        with self.assertRaises(m.DataError):
            m.settle_proxy(T0, "CALL", bad)
        with self.assertRaises(m.DataError):
            m.settle_proxy(T0, "CALL", [])
        with self.assertRaises(m.DataError):
            m.settle_proxy(T0, "CALL", [m.Candle(T0 + 60, 1, 1, 1, 1)], horizon=2)

    def test_backtest_spacing_and_stats(self):
        cs = m.normalize_candles(gen_rows(8, 0.00004, n=600))
        recs = m.run_backtest(cs)
        self.assertGreater(len(recs), 0)
        times = [m.epoch_seconds(r["signal_candle_open_utc"]) for r in recs]
        self.assertTrue(all(b - a >= m.EXPIRY_SECONDS for a, b in zip(times, times[1:])))   # never overlapping
        stats = m.summarize_records(recs)
        self.assertEqual(stats["trades"], len(recs))
        self.assertAlmostEqual(stats["break_even_win_rate"], 0.5435, places=4)
        self.assertIn("prove nothing", stats["warning"])

    def test_backtest_skips_short_runs(self):
        self.assertEqual(m.run_backtest(m.normalize_candles(flat_trend_rows(50))), [])

    def test_break_even_constant(self):
        self.assertAlmostEqual(m.BREAK_EVEN_WIN_RATE, 1 / 1.84, places=9)

    def test_wilson(self):
        lo, hi = m.wilson_interval(55, 100)
        self.assertLess(lo, 0.55)
        self.assertGreater(hi, 0.55)
        self.assertEqual(m.wilson_interval(0, 0), (0.0, 1.0))


# ---------------------------------------------------------------- catalogue
class CatalogueTests(unittest.TestCase):
    def test_documented_dict_keyed_by_id(self):
        cat = {76: {"ticker": "EURUSD-OTC", "is_open": True, "profit_percent": 84},
               81: {"ticker": "GBPUSD-OTC", "is_open": True},
               1: {"ticker": "EURUSD", "is_open": True}}
        self.assertEqual(m.resolve_otc_active_id(cat, "EURUSD_OTC"), 76)

    def test_string_keys_and_front_prefix(self):
        cat = {"76": {"name": "front.EURUSD-OTC"}}
        self.assertEqual(m.resolve_otc_active_id(cat, "EURUSD_OTC"), 76)

    def test_list_and_wrapper_shapes(self):
        cat = {"actives": [{"name": "EURUSD-OTC", "id": 76}, {"name": "GBPUSD-OTC", "id": 81}]}
        self.assertEqual(m.resolve_otc_active_id(cat, "EURUSD_OTC"), 76)
        self.assertEqual(m.resolve_otc_active_id([{"name": "EURJPY-OTC", "active_id": 79}], "EURJPY_OTC"), 79)

    def test_name_to_id_mapping_shape(self):
        self.assertEqual(m.resolve_otc_active_id({"EURUSD-OTC": 76, "GBPUSD-OTC": 81}, "EURUSD_OTC"), 76)

    def test_plain_pair_is_not_confused_with_otc(self):
        with self.assertRaisesRegex(ValueError, "not found"):
            m.resolve_otc_active_id({1: {"ticker": "EURUSD"}}, "EURUSD_OTC")

    def test_missing_instrument(self):
        with self.assertRaisesRegex(ValueError, "not found"):
            m.resolve_otc_active_id({81: {"ticker": "GBPUSD-OTC"}}, "EURUSD_OTC")

    def test_ambiguous(self):
        cat = {"actives": [{"name": "EURUSD-OTC", "id": 76}, {"name": "EURUSD-OTC", "id": 99}]}
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            m.resolve_otc_active_id(cat, "EURUSD_OTC")

    def test_conflicting_key_and_id(self):
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            m.resolve_otc_active_id({76: {"ticker": "EURUSD-OTC", "id": 77}}, "EURUSD_OTC")

    def test_closed_or_suspended_rejected(self):
        for entry in ({"ticker": "EURUSD-OTC", "is_open": False}, {"ticker": "EURUSD-OTC", "suspended": True}):
            with self.assertRaisesRegex(ValueError, "closed"):
                m.resolve_otc_active_id({76: entry}, "EURUSD_OTC")

    def test_empty_and_non_otc_target(self):
        with self.assertRaises(m.CatalogueError):
            m.resolve_otc_active_id({}, "EURUSD_OTC")
        with self.assertRaises(m.CatalogueError):
            m.resolve_otc_active_id({1: {"ticker": "EURUSD"}}, "EURUSD")



class LiveEvidenceShapeTests(unittest.TestCase):
    """Shapes observed in the real GitHub poll run of 2026-12-18 (EURUSD_OTC, myiq 0.1.3)."""

    def test_real_candle_fields_normalize_to_correct_2026_dates(self):
        @dataclass
        class Candle:               # same field names/types as the logged RAW_SHAPE
            id: int
            from_time: int
            to_time: int
            open: float
            close: float
            min: float
            max: float
            volume: float
        start = 1_797_627_180  # 2026-12-18T20:53:00Z area, multiple of 60
        start -= start % 60
        raw = [Candle(900_000 + i, start + i * 60, start + i * 60 + 60, 1.0750, 1.0751, 1.0749, 1.0752, 0.0)
               for i in range(150)]
        cs = m.normalize_candles(raw)
        self.assertEqual(len(cs), 150)
        self.assertTrue(m.iso_utc(cs[0].ts).startswith("2026-12-"))
        self.assertFalse(any(m.iso_utc(c.ts).startswith("1970") for c in cs))
        self.assertEqual(cs[0].to_ts - cs[0].ts, 60)

    def test_real_catalogue_entry_shape_resolves_id_76(self):
        entry = {"enabled": True, "image": "x", "is_open": True, "market_open": True,
                 "name": "front.EURUSD-OTC", "profit_percent": 84, "schedule": [], "suspended": False,
                 "ticker": "EURUSD-OTC"}
        info = m.resolve_otc_instrument({76: entry, 1: dict(entry, ticker="EURUSD", name="front.EURUSD")},
                                        "EURUSD_OTC")
        self.assertEqual((info["active_id"], info["open_status"]), (76, True))



class CatalogueDiagnosticsTests(unittest.TestCase):
    CAT = {
        76: {"ticker": "EURUSD-OTC", "is_open": True},
        81: {"ticker": "GBPUSD-OTC", "is_open": True},
        79: {"ticker": "EURJPY-OTC", "is_open": False, "market_open": False, "schedule": [[1, 2], [3, 4]]},
        5: {"ticker": "USDJPY", "is_open": True},
    }

    def test_missing_pair_diagnostics_list_alternatives(self):
        d = m.describe_otc_catalogue(self.CAT, "USDJPY_OTC")
        self.assertEqual(d["target_entries"], [])
        self.assertEqual(d["otc_like_count"], 3)
        self.assertEqual([r["ticker"] for r in d["non_otc_same_base"]], ["USDJPY"])
        self.assertIsNone(d["historical_id_entry"])          # id 85 absent

    def test_closed_pair_diagnostics_show_flags_and_schedule(self):
        d = m.describe_otc_catalogue(self.CAT, "EURJPY_OTC")
        self.assertEqual(len(d["target_entries"]), 1)
        self.assertIs(d["target_entries"][0]["is_open"], False)
        self.assertIn("[[1, 2]", d["target_entries"][0]["schedule_preview"])
        self.assertEqual(d["historical_id_entry"]["ticker"], "EURJPY-OTC")

    def test_poll_logs_diagnostics_on_missing_pair(self):
        broker = FakeBroker(catalogue=self.CAT)
        tmp = tempfile.mkdtemp()
        clock = Clock(T0 + 65)
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_poll(poll_args(tmp, 1, pair="USDJPY_OTC"),
                                          client_factory=lambda: m.ReadOnlyIQ(broker),
                                          clock=clock, sleeper=clock.sleep))
        out = "\n".join(cm.output)
        summary = json.loads((Path(tmp) / "poll_summary.json").read_text())
        self.assertEqual(code, 1)
        self.assertIn("CATALOGUE_DIAGNOSTICS", out)
        self.assertEqual(summary["aborted"], "CATALOGUE_FAIL")
        self.assertEqual(summary["catalogue_diagnostics"]["otc_like_count"], 3)
        self.assertEqual(broker.fetches, 0)
        self.assertEqual(summary["signals"], 0)

    def test_live_observed_failures_still_fail_closed(self):
        # 2026-12-19 live runs: USDJPY_OTC absent, EURJPY_OTC (id 79) reported closed
        with self.assertRaisesRegex(ValueError, "not found"):
            m.resolve_otc_instrument(self.CAT, "USDJPY_OTC")
        with self.assertRaisesRegex(ValueError, r"\(id 79\) is reported closed"):
            m.resolve_otc_instrument(self.CAT, "EURJPY_OTC")


# ---------------------------------------------------------------- scan mode
SCAN_CAT = {
    76: {"ticker": "EURUSD-OTC", "is_open": True},
    81: {"ticker": "GBPUSD-OTC", "is_open": True},
    85: {"ticker": "USDJPY-OTC", "is_open": True},
    79: {"ticker": "EURJPY-OTC", "is_open": False},
    9999: {"ticker": "BTCUSD-OTC", "is_open": True},
    123: {"ticker": "AMAZON-OTC", "is_open": True},
    1: {"ticker": "EURUSD", "is_open": True},
    2111: {"name": "front.AUDUSD-OTC", "is_open": True, "suspended": True},
}


class FakeMultiBroker:
    """Read-only stand-in with one candle handler per active id."""
    def __init__(self, catalogue, handlers):
        self.catalogue_data = catalogue
        self.handlers = handlers
        self.fetched = []
        self.starts = self.closes = 0
        self.order_calls = 0

    async def start(self): self.starts += 1
    async def close(self): self.closes += 1
    async def get_actives(self, kind): return self.catalogue_data

    async def fetch_candles(self, active_id, duration, total):
        self.fetched.append(active_id)
        handler = self.handlers[active_id]          # KeyError = fetched a pair that must not be fetched
        out = handler()
        if isinstance(out, BaseException):
            raise out
        return out

    def buy_blitz(self, *a, **k):
        self.order_calls += 1
        raise AssertionError("ORDER PATH REACHED")


def scan_args(tmp, cycles=2, **kw):
    d = dict(catalogue="turbo", cycles=cycles, limit=150, poll_offset=5.0, max_runtime=1800.0,
             output_dir=Path(tmp))
    d.update(kw)
    return SimpleNamespace(**d)


class ScanTests(unittest.TestCase):
    def fresh(self, clock):
        last_open = (int(clock.t) // 60 - 1) * 60
        return call_rows(start=last_open - (CALL_N - 1) * 60)

    def run_scan(self, broker, clock, cycles=2, sleeper=None, **kw):
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_scan(scan_args(tmp, cycles, **kw), client_factory=lambda: m.ReadOnlyIQ(broker),
                                          clock=clock, sleeper=sleeper or clock.sleep))
        summary = json.loads((Path(tmp) / "scan_summary.json").read_text())
        return code, summary, "\n".join(cm.output), Path(tmp)

    def test_discover_only_open_otc_forex(self):
        pairs, skipped = m.discover_otc_forex(SCAN_CAT)
        self.assertEqual([p["pair"] for p in pairs], ["EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC"])
        self.assertEqual([p["active_id"] for p in pairs], [76, 81, 85])
        self.assertEqual(skipped, {"EURJPY_OTC": "closed/suspended", "AUDUSD_OTC": "closed/suspended"})

    def test_discover_rejects_ambiguity_and_non_forex(self):
        cat = {"actives": [{"name": "EURUSD-OTC", "id": 76}, {"name": "EURUSD-OTC", "id": 99},
                           {"name": "XAUUSD-OTC", "id": 5}, {"name": "USDUSD-OTC", "id": 6}]}
        pairs, skipped = m.discover_otc_forex(cat)
        self.assertEqual(pairs, [])
        self.assertEqual(skipped, {"EURUSD_OTC": "ambiguous catalogue entry"})

    def test_scan_isolates_failures_and_signals_only_from_valid_pairs(self):
        clock = Clock(T0 + 141 * 60 + 65 + 60 * 10)
        bad = lambda: [dict(r, high=r["low"] - 0.01) for r in self.fresh(clock)]
        broker = FakeMultiBroker(SCAN_CAT, {76: lambda: self.fresh(clock), 81: lambda: self.fresh(clock),
                                            85: bad})
        code, summary, logs, tmp = self.run_scan(broker, clock, cycles=1)
        self.assertEqual(code, 0)
        self.assertEqual(sorted(set(broker.fetched)), [76, 81, 85])     # BTC/stock/closed/regular never fetched
        self.assertEqual(summary["signals"], 2)
        self.assertEqual(summary["per_pair"]["USDJPY_OTC"]["failures"], {"MALFORMED": 1})
        self.assertEqual(summary["per_pair"]["EURUSD_OTC"]["signals"], 1)
        self.assertEqual(summary["order_count"], 0)
        self.assertEqual(broker.order_calls, 0)
        self.assertIn("SCAN_PAIRS open=3 skipped=2", logs)
        self.assertIn("NO_ORDER_PLACED", logs)
        with (tmp / "trend_rider_dry_signals.csv").open() as fh:
            import csv
            self.assertEqual({r["pair"] for r in csv.DictReader(fh)}, {"EURUSD_OTC", "GBPUSD_OTC"})
        self.assertEqual(broker.closes, 1)

    def test_transport_error_on_one_pair_does_not_stop_others(self):
        clock = Clock(T0 + 141 * 60 + 65 + 600)
        broker = FakeMultiBroker(SCAN_CAT, {76: lambda: ConnectionResetError("ws"), 81: lambda: self.fresh(clock),
                                            85: lambda: self.fresh(clock)})
        code, summary, _, _ = self.run_scan(broker, clock, cycles=1)
        self.assertEqual(code, 0)
        self.assertEqual(summary["per_pair"]["EURUSD_OTC"]["failures"], {"TRANSPORT_FAIL": 1})
        self.assertEqual(summary["signals"], 2)

    def test_duplicate_suppressed_per_pair_across_cycles(self):
        clock = Clock(T0 + 141 * 60 + 65 + 600)
        frozen = self.fresh(clock)                       # same candles both cycles; clock advance keeps them fresh
        for r in frozen:
            pass
        broker = FakeMultiBroker(SCAN_CAT, {76: lambda: frozen, 81: lambda: frozen, 85: lambda: frozen})
        async def tiny_sleep(_): clock.t += 10          # stay inside the 90 s freshness window
        code, summary, _, _ = self.run_scan(broker, clock, cycles=2, sleeper=tiny_sleep)
        self.assertEqual(summary["per_pair"]["EURUSD_OTC"]["signals"], 1)
        self.assertEqual(summary["per_pair"]["EURUSD_OTC"]["duplicates"], 1)

    def test_pair_that_closes_is_dropped_on_refresh(self):
        clock = Clock(T0 + 141 * 60 + 65 + 600)
        cat = {k: dict(v) for k, v in SCAN_CAT.items()}
        broker = FakeMultiBroker(cat, {76: lambda: self.fresh(clock), 81: lambda: self.fresh(clock),
                                       85: lambda: self.fresh(clock)})
        async def sleeper(_):
            cat[81]["is_open"] = False
            clock.t += 60
        old = m.SCAN_CATALOGUE_REFRESH_EVERY
        m.SCAN_CATALOGUE_REFRESH_EVERY = 1
        try:
            code, summary, _, _ = self.run_scan(broker, clock, cycles=2, sleeper=sleeper)
        finally:
            m.SCAN_CATALOGUE_REFRESH_EVERY = old
        self.assertEqual(broker.fetched.count(81), 1)
        self.assertEqual(broker.fetched.count(76), 2)
        self.assertEqual(summary["skipped_pairs"]["GBPUSD_OTC"], "closed/suspended")

    def test_no_open_pairs_aborts(self):
        clock = Clock(T0 + 1000)
        broker = FakeMultiBroker({79: {"ticker": "EURJPY-OTC", "is_open": False}}, {})
        code, summary, logs, _ = self.run_scan(broker, clock, cycles=1)
        self.assertEqual((code, summary["aborted"]), (1, "CATALOGUE_FAIL"))
        self.assertEqual(broker.fetched, [])

    def test_all_pairs_failing_exits_nonzero_and_reconnects(self):
        clock = Clock(T0 + 1000)
        brokers = []
        def factory():
            b = FakeMultiBroker(SCAN_CAT, {76: lambda: [], 81: lambda: [], 85: lambda: []})
            brokers.append(b)
            return b
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_scan(scan_args(tmp, 3), client_factory=lambda: m.ReadOnlyIQ(factory()),
                                          clock=clock, sleeper=clock.sleep))
        summary = json.loads((Path(tmp) / "scan_summary.json").read_text())
        self.assertEqual(code, 1)
        self.assertEqual(summary["cycles_ok"], 0)
        self.assertEqual(summary["signals"], 0)
        self.assertGreaterEqual(summary["reconnects"], 1)
        self.assertIn("SCAN_CYCLE_FAILED", "\n".join(cm.output))

    def test_cycle_budget_stops_fetching_more_pairs(self):
        clock = Clock(T0 + 1000)
        broker = FakeMultiBroker(SCAN_CAT, {})
        old = m.SCAN_CYCLE_BUDGET_SECONDS
        m.SCAN_CYCLE_BUDGET_SECONDS = -1.0
        try:
            code, summary, logs, _ = self.run_scan(broker, clock, cycles=1)
        finally:
            m.SCAN_CYCLE_BUDGET_SECONDS = old
        self.assertIn("CYCLE_BUDGET_EXCEEDED", logs)
        self.assertEqual(broker.fetched, [])
        self.assertEqual(code, 1)

    def test_auth_failure_in_scan(self):
        class Bad(FakeMultiBroker):
            async def start(self): raise PermissionError("nope hunter2")
        clock = Clock(T0 + 1000)
        code, summary, logs, _ = self.run_scan(Bad(SCAN_CAT, {}), clock, cycles=1)
        self.assertEqual((code, summary["aborted"]), (1, "AUTH_OR_CONNECT_FAIL"))

    def test_default_runtime_scales_with_cycles(self):
        import os
        for k in ("IQ_EMAIL", "IQ_PASS"):
            os.environ.pop(k, None)
        seen = {}
        orig = m.run_scan
        async def spy(args, *a, **k):
            seen["rt"] = args.max_runtime
            return 0
        m.run_scan = spy
        try:
            m.main(["--mode", "scan", "--cycles", "200", "--output-dir", tempfile.mkdtemp()])
        finally:
            m.run_scan = orig
        self.assertEqual(seen["rt"], 200 * 60 + 900)

    def test_scan_cli_requires_credentials(self):
        import os
        for k in ("IQ_EMAIL", "IQ_PASS"):
            os.environ.pop(k, None)
        self.assertEqual(m.main(["--mode", "scan", "--cycles", "1", "--output-dir", tempfile.mkdtemp()]), 2)



class ForwardLedgerTests(unittest.TestCase):
    CAT = {76: {"ticker": "EURUSD-OTC", "is_open": True}}
    S = CALL_CASE[2]          # index of the signal candle

    def rows_for(self):
        return call_rows(extra=4)            # signal at S, then 4 more candles

    def run_two_cycles(self, rows, first_view):
        clock = Clock(rows[self.S]["from_time"] + 65)
        calls = {"n": 0}

        def handler():
            calls["n"] += 1
            return first_view if calls["n"] == 1 else rows[:self.S + 4]     # S+1..S+3 now closed

        async def sleeper(_):
            clock.t = rows[self.S + 3]["from_time"] + 65
        broker = FakeMultiBroker(self.CAT, {76: handler})
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_scan(scan_args(tmp, 2), client_factory=lambda: m.ReadOnlyIQ(broker),
                                          clock=clock, sleeper=sleeper))
        summary = json.loads((Path(tmp) / "scan_summary.json").read_text())
        return code, summary, "\n".join(cm.output), Path(tmp), broker

    def read_ledger(self, tmp):
        import csv
        with (tmp / "scan_forward_ledger.csv").open() as fh:
            return list(csv.DictReader(fh))

    def test_signal_is_scored_at_three_horizons(self):
        rows = self.rows_for()
        S = self.S
        code, summary, logs, tmp, broker = self.run_two_cycles(rows, rows[:S + 1])
        self.assertEqual(code, 0)
        ledger = self.read_ledger(tmp)
        self.assertEqual(len(ledger), 1)
        row = ledger[0]
        self.assertEqual((row["pair"], row["direction"]), ("EURUSD_OTC", "CALL"))
        self.assertEqual(row["signal_candle_open_utc"], m.iso_utc(rows[S]["from_time"]))
        entry = rows[S + 1]["open"]
        self.assertAlmostEqual(float(row["entry_proxy_open"]), entry)
        for h in (1, 2, 3):
            exit_ = rows[S + h]["close"]
            want = "WIN" if exit_ > entry else ("TIE" if exit_ == entry else "LOSS")
            self.assertAlmostEqual(float(row[f"exit_close_{h}m"]), exit_)
            self.assertEqual(row[f"outcome_proxy_{h}m"], want)
        self.assertEqual(row["outcome_proxy"], row["outcome_proxy_1m"])      # primary expiry = 1 minute
        self.assertEqual(row["outcome_at_signal_price_1m"], "")             # no forming candle in this fake feed
        self.assertIn("NOT_BROKER", row["settlement_type"])
        self.assertIn("DRY_SETTLED", logs)
        self.assertEqual(summary["forward_test"]["trades"], 1)
        self.assertEqual(set(summary["forward_test_by_horizon"]), {f"{h}m_{k}" for h in (1, 2, 3)
                                                                   for k in ("next_open", "signal_price")})
        self.assertEqual(summary["order_count"], 0)
        self.assertEqual(broker.order_calls, 0)

    def test_price_at_signal_time_is_recorded_and_scored(self):
        rows = self.rows_for()
        S = self.S
        forming = dict(rows[S + 1], close=rows[S + 1]["open"] + 0.00007)       # price seen when the signal fired
        code, summary, logs, tmp, _ = self.run_two_cycles(rows, rows[:S + 1] + [forming])
        row = self.read_ledger(tmp)[0]
        self.assertAlmostEqual(float(row["entry_price_at_signal"]), forming["close"])
        self.assertAlmostEqual(float(row["signal_delay_s"]), 5.0, places=1)
        exit1 = rows[S + 1]["close"]
        want = "WIN" if exit1 > forming["close"] else ("TIE" if exit1 == forming["close"] else "LOSS")
        self.assertEqual(row["outcome_at_signal_price_1m"], want)

    def test_signal_still_pending_when_run_ends_early(self):
        rows = self.rows_for()
        clock = Clock(rows[self.S]["from_time"] + 65)
        broker = FakeMultiBroker(self.CAT, {76: lambda: rows[:self.S + 1]})
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            asyncio.run(m.run_scan(scan_args(tmp, 1), client_factory=lambda: m.ReadOnlyIQ(broker),
                                   clock=clock, sleeper=clock.sleep))
        summary = json.loads((Path(tmp) / "scan_summary.json").read_text())
        self.assertEqual(summary["signals"], 1)
        self.assertEqual(summary["forward_test"]["trades"], 0)
        self.assertEqual(summary["forward_test"]["unsettled_pending"], 1)
        self.assertTrue((Path(tmp) / "scan_forward_ledger.csv").read_text().startswith("pair,"))

    def test_unsettled_signal_dropped_with_warning(self):
        rows = self.rows_for()
        pending = [{"pair": "EURUSD_OTC", "ts": rows[self.S]["from_time"] - 600, "direction": "CALL"}]
        ledger = []
        with self.assertLogs("iq_otc_trend_rider", level="WARNING") as cm:
            m._settle_pending(pending, ledger, "EURUSD_OTC", rows[:60], rows[self.S]["from_time"] + 5000)
        self.assertEqual((pending, ledger), ([], []))
        self.assertIn("DRY_UNSETTLED", cm.output[0])

    def test_other_pairs_pending_untouched(self):
        rows = self.rows_for()
        pending = [{"pair": "GBPUSD_OTC", "ts": rows[100]["from_time"], "direction": "PUT"}]
        ledger = []
        m._settle_pending(pending, ledger, "EURUSD_OTC", rows, rows[-1]["from_time"] + 70)
        self.assertEqual(len(pending), 1)
        self.assertEqual(ledger, [])

    def test_horizon_summary_counts(self):
        recs = [{"outcome_proxy_1m": "WIN", "outcome_at_signal_price_1m": "LOSS"},
                {"outcome_proxy_1m": "LOSS", "outcome_at_signal_price_1m": ""}]
        out = m.horizon_summary(recs)
        self.assertEqual((out["1m_next_open"]["wins"], out["1m_next_open"]["losses"]), (1, 1))
        self.assertEqual(out["1m_signal_price"]["n"], 1)
        self.assertEqual(out["2m_next_open"]["n"], 0)



# ---------------------------------------------------------------- replay / history
def two_pair_candles(n=600, gap=None):
    a, b = gen_rows(8, 0.00004, n=n), gen_rows(13, -0.00004, n=n)
    if gap:
        del a[gap[0]:gap[1]]
    return {"AAAUSD_OTC": m.normalize_candles(a), "BBBUSD_OTC": m.normalize_candles(b)}


class ReplayTests(unittest.TestCase):
    def test_every_evaluation_is_counted_once_in_the_funnel(self):
        res = m.replay_pairs(two_pair_candles())
        per_pair_eval = 600 - 3 - (m.MIN_CONTIGUOUS_CANDLES - 1)
        self.assertEqual(res["evaluations"], 2 * per_pair_eval)
        self.assertEqual(sum(res["rule_funnel_first_failed_rule"].values()), res["evaluations"])
        self.assertEqual(res["rule_funnel_first_failed_rule"].get("SIGNAL", 0),
                         res["signals"] + res["blocked_by_active_signal"])
        self.assertGreaterEqual(res["signals"], 3)
        self.assertEqual(res["primary"]["trades"], res["signals"])
        self.assertEqual(res["per_pair"]["AAAUSD_OTC"]["evaluated"], per_pair_eval)

    def test_records_cover_all_horizons_and_halves_add_up(self):
        res = m.replay_pairs(two_pair_candles())
        recs = res["_records"]
        for r in recs:
            for h in m.SETTLE_HORIZONS:
                self.assertIn(r[f"outcome_proxy_{h}m"], ("WIN", "LOSS", "TIE"))
            self.assertEqual(r["outcome_proxy"], r[f"outcome_proxy_{m.EXPIRY_CANDLES}m"])
            self.assertEqual(r["outcome_at_signal_price_1m"], "")        # no live price in history
        self.assertEqual(res["first_half_by_time"]["trades"] + res["second_half_by_time"]["trades"], len(recs))
        self.assertEqual(res["by_direction"]["CALL"]["trades"] + res["by_direction"]["PUT"]["trades"], len(recs))
        self.assertEqual(res["by_horizon"]["1m_next_open"]["n"], len(recs))

    def test_replay_scores_with_future_candles_only(self):
        # a signal's result must come from candles AFTER the signal candle
        cs = two_pair_candles()
        res = m.replay_pairs(cs)
        by_ts = {c.ts: c for c in cs["AAAUSD_OTC"]}
        rec = next(r for r in res["_records"] if r["pair"] == "AAAUSD_OTC")
        sig_ts = int(m.epoch_seconds(rec["signal_candle_open_utc"]))
        self.assertAlmostEqual(float(rec["entry_proxy_open"]), by_ts[sig_ts + 60].open)
        self.assertAlmostEqual(float(rec["exit_close_1m"]), by_ts[sig_ts + 60].close)
        self.assertAlmostEqual(float(rec["exit_close_3m"]), by_ts[sig_ts + 180].close)

    def test_truncated_history_gives_identical_earlier_signals(self):
        full = m.replay_pairs(two_pair_candles(600))["_records"]
        part = m.replay_pairs(two_pair_candles(450))["_records"]
        cutoff = m.iso_utc(T0 + 60 * (450 - 4))
        early_full = [(r["pair"], r["signal_candle_open_utc"], r["direction"]) for r in full
                      if r["signal_candle_open_utc"] < cutoff]
        early_part = [(r["pair"], r["signal_candle_open_utc"], r["direction"]) for r in part
                      if r["signal_candle_open_utc"] < cutoff]
        self.assertEqual(early_full, early_part)        # no look-ahead: later data never changes earlier decisions

    def test_gap_splits_runs_and_short_runs_are_unused(self):
        res = m.replay_pairs(two_pair_candles(600, gap=(300, 310)))
        st = res["per_pair"]["AAAUSD_OTC"]
        self.assertEqual(st["gaps"], 1)
        self.assertEqual(st["usable_runs"], 2)
        self.assertLess(st["evaluated"], res["per_pair"]["BBBUSD_OTC"]["evaluated"])

    def test_empty_replay_is_safe(self):
        res = m.replay_pairs({"X_OTC": m.normalize_candles(flat_trend_rows(50))})
        self.assertEqual((res["evaluations"], res["signals"]), (0, 0))
        self.assertIsNone(res["signals_per_1000_evaluations"])

    def test_candle_csv_roundtrip(self):
        tmp = Path(tempfile.mkdtemp())
        cs = two_pair_candles(130)
        m.write_candle_csv(tmp / "c.csv", cs)
        by_pair, skipped = m.group_candle_rows(m.read_candle_csv(tmp / "c.csv"), "DEFAULT")
        self.assertEqual(skipped, {})
        self.assertEqual({p: [c.ts for c in v] for p, v in by_pair.items()},
                         {p: [c.ts for c in v] for p, v in cs.items()})
        self.assertAlmostEqual(by_pair["BBBUSD_OTC"][5].close, cs["BBBUSD_OTC"][5].close, places=9)

    def test_group_rows_isolates_bad_pair(self):
        rows = [dict(r, pair="GOOD_OTC") for r in flat_trend_rows(120)] + \
               [{"pair": "BAD_OTC", "id": "5", "open": 1, "high": 1, "low": 1, "close": 1}]
        by_pair, skipped = m.group_candle_rows(rows, "X")
        self.assertEqual(list(by_pair), ["GOOD_OTC"])
        self.assertIn("MALFORMED", skipped["BAD_OTC"])


class HistoryModeTests(unittest.TestCase):
    CAT = {76: {"ticker": "EURUSD-OTC", "is_open": True}, 81: {"ticker": "GBPUSD-OTC", "is_open": True},
           85: {"ticker": "USDJPY-OTC", "is_open": True}, 79: {"ticker": "EURJPY-OTC", "is_open": False},
           9999: {"ticker": "BTCUSD-OTC", "is_open": True}}

    def history_rows(self, clock, seed, drift, n=600, forming=True):
        last_open = (int(clock.t) // 60 - 1) * 60
        rows = gen_rows(seed, drift, n=n, start=last_open - (n - 1) * 60)
        if forming:
            rows.append(dict(rows[-1], from_time=last_open + 60))      # the still-forming candle
        return rows

    def run_history(self, broker, clock, limit=1000, **kw):
        tmp = tempfile.mkdtemp()
        args = SimpleNamespace(catalogue="turbo", limit=limit, max_runtime=1800.0, output_dir=Path(tmp), **kw)
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_history(args, client_factory=lambda: m.ReadOnlyIQ(broker), clock=clock))
        summary = json.loads((Path(tmp) / "history_summary.json").read_text())
        return code, summary, "\n".join(cm.output), Path(tmp)

    def test_history_downloads_all_open_forex_pairs_and_replays(self):
        clock = Clock(T0 + 10_000 * 60 + 65)
        broker = FakeMultiBroker(self.CAT, {76: lambda: self.history_rows(clock, 8, 0.00004),
                                            81: lambda: self.history_rows(clock, 13, -0.00004),
                                            85: lambda: self.history_rows(clock, 8, 0.00004)})
        code, summary, logs, tmp = self.run_history(broker, clock)
        self.assertEqual(code, 0)
        self.assertEqual(sorted(summary["fetched"]), ["EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC"])
        self.assertEqual(sorted(set(broker.fetched)), [76, 81, 85])          # BTC / closed pair never fetched
        self.assertTrue(all(v["candles"] == 600 for v in summary["fetched"].values()))   # forming candle dropped
        self.assertGreater(summary["replay"]["evaluations"], 1000)
        self.assertEqual(summary["order_count"], 0)
        self.assertEqual(broker.order_calls, 0)
        by_pair, _ = m.group_candle_rows(m.read_candle_csv(tmp / "candles_history.csv"), "X")
        self.assertEqual(len(by_pair), 3)
        self.assertTrue((tmp / "history_ledger.csv").exists())
        self.assertIn("REPLAY_SUMMARY", logs)
        self.assertEqual(broker.closes, 1)

    def test_one_failing_pair_does_not_stop_history(self):
        clock = Clock(T0 + 10_000 * 60 + 65)
        broker = FakeMultiBroker(self.CAT, {76: lambda: ConnectionResetError("ws"),
                                            81: lambda: self.history_rows(clock, 13, -0.00004),
                                            85: lambda: []})
        code, summary, logs, _ = self.run_history(broker, clock)
        self.assertEqual(code, 0)
        self.assertEqual(sorted(summary["fetched"]), ["GBPUSD_OTC"])
        self.assertEqual(set(summary["failed"]), {"EURUSD_OTC", "USDJPY_OTC"})
        self.assertIn("TRANSPORT_FAIL", summary["failed"]["EURUSD_OTC"])
        self.assertIn("EMPTY", summary["failed"]["USDJPY_OTC"])

    def test_nothing_fetched_exits_nonzero(self):
        clock = Clock(T0 + 10_000 * 60 + 65)
        broker = FakeMultiBroker(self.CAT, {76: lambda: [], 81: lambda: [], 85: lambda: []})
        code, summary, _, tmp = self.run_history(broker, clock)
        self.assertEqual((code, summary["aborted"]), (1, "NO_DATA"))
        self.assertFalse((tmp / "candles_history.csv").exists())

    def test_auth_failure_and_no_pairs(self):
        clock = Clock(T0 + 1000)

        class Bad(FakeMultiBroker):
            async def start(self): raise PermissionError("nope hunter2")
        import os
        os.environ["IQ_PASS"] = "hunter2"          # redaction works on the configured secret
        try:
            code, summary, logs, _ = self.run_history(Bad(self.CAT, {}), clock)
        finally:
            os.environ.pop("IQ_PASS", None)
        self.assertEqual((code, summary["aborted"]), (1, "AUTH_OR_CONNECT_FAIL"))
        self.assertNotIn("hunter2", logs)
        self.assertIn("***", logs)
        code, summary, _, _ = self.run_history(FakeMultiBroker({79: {"ticker": "EURJPY-OTC", "is_open": False}}, {}), clock)
        self.assertEqual((code, summary["aborted"]), (1, "CATALOGUE_FAIL"))

    def test_runtime_limit_stops_download(self):
        clock = Clock(T0 + 10_000 * 60 + 65)
        broker = FakeMultiBroker(self.CAT, {76: lambda: self.history_rows(clock, 8, 0.00004),
                                            81: lambda: self.history_rows(clock, 13, -0.00004),
                                            85: lambda: self.history_rows(clock, 8, 0.00004)})
        tmp = tempfile.mkdtemp()
        args = SimpleNamespace(catalogue="turbo", limit=1000, max_runtime=-1.0, output_dir=Path(tmp))
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            code = asyncio.run(m.run_history(args, client_factory=lambda: m.ReadOnlyIQ(broker), clock=clock))
        self.assertEqual(code, 1)
        self.assertEqual(broker.fetched, [])

    def test_cli_limits_and_defaults(self):
        import os
        for k in ("IQ_EMAIL", "IQ_PASS"):
            os.environ.pop(k, None)
        seen = {}
        orig_h, orig_s = m.run_history, m.run_scan

        async def spy_h(args, *a, **k):
            seen["history"] = args.limit
            return 0

        async def spy_s(args, *a, **k):
            seen["scan"] = args.limit
            return 0
        m.run_history, m.run_scan = spy_h, spy_s
        try:
            m.main(["--mode", "history", "--output-dir", tempfile.mkdtemp()])
            m.main(["--mode", "scan", "--limit", "1000", "--cycles", "1", "--output-dir", tempfile.mkdtemp()])
        finally:
            m.run_history, m.run_scan = orig_h, orig_s
        self.assertEqual(seen, {"history": 1000, "scan": 150})



class AccountCheckTests(unittest.TestCase):
    class Bal:
        def __init__(self, type_, id_, amount, **extra):
            self.type, self.id, self.amount = type_, id_, amount
            self.__dict__.update(extra)

    class FakeAcct:
        def __init__(self, balances, fail=False):
            self.balances, self.fail = balances, fail
            self.order_calls = 0
            self.switch_calls = 0
            self.started = self.closed = 0
            self.active_balance_id = 111

        async def start(self):
            self.started += 1

        async def close(self):
            self.closed += 1

        async def get_balances(self):
            if self.fail:
                raise ConnectionResetError("ws closed")
            return self.balances

        async def change_balance(self, _id):
            self.switch_calls += 1

        def buy_blitz(self, *a, **k):
            self.order_calls += 1

    def run_it(self, fake):
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp)
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_account(args, client_factory=lambda: m.ReadOnlyIQ(fake)))
        return code, json.loads((tmp / "account_overview.json").read_text()), "\n".join(cm.output)

    def test_overview_lists_types_but_never_amounts_or_ids(self):
        fake = self.FakeAcct([self.Bal(1, 987654321, 12345.67, currency="USD"),
                              self.Bal(4, 123456789, 54321.99, selected=True)])
        code, report, logs = self.run_it(fake)
        self.assertEqual(code, 0)
        self.assertEqual(report["overview"]["balance_count"], 2)
        self.assertEqual(sorted(b["type"] for b in report["overview"]["balances"]), [1, 4])
        blob = json.dumps(report) + logs
        for secret in ("987654321", "123456789", "12345.67", "54321.99"):
            self.assertNotIn(secret, blob)
        self.assertIn("selected", blob)                      # boolean flags are reported, values are not secrets
        self.assertIn("active_balance_id", blob)             # member NAMES that mention balance are reported
        self.assertNotIn("111", report["overview"]["client_members_mentioning_balance"].__repr__())

    def test_account_check_never_switches_balance_or_orders(self):
        fake = self.FakeAcct([self.Bal(4, 1, 1.0)])
        self.run_it(fake)
        self.assertEqual((fake.order_calls, fake.switch_calls, fake.started, fake.closed), (0, 0, 1, 1))

    def test_account_check_failure_is_visible(self):
        code, report, logs = self.run_it(self.FakeAcct([], fail=True))
        self.assertEqual(code, 1)
        self.assertIn("ACCOUNT_CHECK_FAIL", logs)
        self.assertIn("ConnectionResetError", report["error"])

    def test_facade_still_hides_order_and_switch_methods(self):
        facade = m.ReadOnlyIQ(self.FakeAcct([]))
        for name in ("buy_blitz", "change_balance", "get_balances"):
            with self.assertRaises(AttributeError):
                getattr(facade, name)

    def test_inspect_report_has_signature_table_when_library_present(self):
        rep = m.inspect_api()
        self.assertTrue("Balance_fields" in rep or "import_error" in rep)   # library may be absent offline



# ---------------------------------------------------------------- demo gateway (fake broker only)
class DBal:
    def __init__(self, type_, id_, amount=0.0):
        self.type, self.id, self.amount, self.currency = type_, id_, amount, "USD"


class FakeDispatcher:
    def __init__(self):
        self.handlers = {}

    def add_listener(self, name, fn):
        self.handlers.setdefault(name, []).append(fn)

    def emit(self, name, msg):
        for fn in self.handlers.get(name, []):
            fn(msg)


class FakeDemoClient:
    REAL, PRACTICE = 111, 222

    def __init__(self, balances=None, active=None, switch_works=True, catalogue=None, handlers=None,
                 order_delay=0.0, release_after_fetches=None):
        self.order_delay = order_delay
        self.release_after_fetches = release_after_fetches
        self.order_gate = asyncio.Event() if release_after_fetches else None
        self.order_result = {"status": "win", "profit": 0.84, "user_balance_id": 222, "instrument": "blitz"}
        self.balances = balances if balances is not None else [DBal(1, self.REAL), DBal(4, self.PRACTICE)]
        self.active_balance_id = self.REAL if active is None else active
        self.switch_works = switch_works
        self.dispatcher = FakeDispatcher()
        self.orders, self.switches = [], []
        self.catalogue_data = catalogue or {76: {"ticker": "EURUSD-OTC", "is_open": True}}
        self.handlers = handlers or {}
        self.fetched = []
        self.started = self.closed = 0

    async def start(self): self.started += 1
    async def close(self): self.closed += 1
    async def get_balances(self): return self.balances
    async def get_actives(self, kind): return self.catalogue_data

    async def change_balance(self, balance_id):
        self.switches.append(balance_id)
        if self.switch_works:
            self.active_balance_id = balance_id

    async def buy_blitz(self, active_id, direction, amount, duration):
        self.orders.append({"active_id": active_id, "direction": direction, "amount": amount,
                            "duration": duration, "balance_at_send": self.active_balance_id})
        if self.order_delay:
            await asyncio.sleep(self.order_delay)
        if self.order_gate is not None:
            await self.order_gate.wait()
        return self.order_result          # like the real library: returns when the RESULT arrives

    async def fetch_candles(self, active_id, duration, total):
        self.fetched.append(active_id)
        if self.order_gate is not None and len(self.fetched) >= self.release_after_fetches:
            self.order_gate.set()
        return self.handlers[active_id]()


class DemoGuardTests(unittest.TestCase):
    def setUp(self):
        self._polls = (m.DEMO_SWITCH_POLLS, m.DEMO_SWITCH_POLL_INTERVAL)
        m.DEMO_SWITCH_POLLS, m.DEMO_SWITCH_POLL_INTERVAL = 2, 0.0

    def tearDown(self):
        m.DEMO_SWITCH_POLLS, m.DEMO_SWITCH_POLL_INTERVAL = self._polls

    def gw(self, client=None, max_orders=1):
        client = client or FakeDemoClient()
        return client, m.DemoGateway(client, max_orders)

    def test_selects_and_verifies_the_practice_balance(self):
        client, gw = self.gw()
        info = asyncio.run(gw.select_practice())
        self.assertEqual(client.switches, [FakeDemoClient.PRACTICE])
        self.assertTrue(info["practice_verified_active"] and not info["was_practice_before_switch"])
        self.assertEqual(client.active_balance_id, FakeDemoClient.PRACTICE)

    def test_no_switch_call_when_practice_already_active(self):
        client, gw = self.gw(FakeDemoClient(active=FakeDemoClient.PRACTICE))
        info = asyncio.run(gw.select_practice())
        self.assertEqual(client.switches, [])
        self.assertTrue(info["was_practice_before_switch"])

    def test_switch_that_does_not_take_effect_refuses_everything(self):
        client, gw = self.gw(FakeDemoClient(switch_works=False))
        with self.assertRaisesRegex(m.DemoGuardError, "did not become the practice"):
            asyncio.run(gw.select_practice())
        with self.assertRaises(m.DemoGuardError):
            asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        self.assertEqual(client.orders, [])

    def test_missing_or_duplicate_practice_balance_refused(self):
        for balances in ([DBal(1, 111)], [DBal(4, 222), DBal(4, 333)], []):
            client, gw = self.gw(FakeDemoClient(balances=balances))
            with self.assertRaises(m.DemoGuardError):
                asyncio.run(gw.select_practice())
            self.assertEqual(client.switches, [])

    def test_order_before_practice_selected_is_refused(self):
        client, gw = self.gw()
        with self.assertRaisesRegex(m.DemoGuardError, "never selected"):
            asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        self.assertEqual(client.orders, [])

    def test_order_goes_out_on_the_practice_balance_with_exact_parameters(self):
        client, gw = self.gw()
        asyncio.run(gw.select_practice())
        res = asyncio.run(gw.place_demo_order(76, "PUT", 1.0, 60))
        self.assertTrue(res["sent"])
        self.assertEqual(client.orders, [{"active_id": 76, "direction": "put", "amount": 1.0, "duration": 60,
                                          "balance_at_send": FakeDemoClient.PRACTICE}])

    def test_bad_stake_duration_direction_or_id_refused(self):
        client, gw = self.gw(max_orders=5)
        asyncio.run(gw.select_practice())
        for args in ((76, "CALL", 2.0, 60), (76, "CALL", 0.5, 60), (76, "CALL", 1.0, 120), (76, "CALL", 1.0, 30),
                     (76, "BUY", 1.0, 60), (76, "call", 1.0, 60), (0, "CALL", 1.0, 60), (True, "CALL", 1.0, 60),
                     ("76", "CALL", 1.0, 60)):
            with self.assertRaises(m.DemoGuardError, msg=args):
                asyncio.run(gw.place_demo_order(*args))
        self.assertEqual(client.orders, [])

    def test_order_cap_and_hard_cap(self):
        client, gw = self.gw(max_orders=2)
        asyncio.run(gw.select_practice())
        asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        asyncio.run(gw.place_demo_order(76, "PUT", 1.0, 60))
        with self.assertRaisesRegex(m.DemoGuardError, "cap"):
            asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        self.assertEqual(len(client.orders), 2)
        self.assertEqual(m.DemoGateway(FakeDemoClient(), 99).max_orders, m.DEMO_HARD_CAP_ORDERS)
        self.assertEqual(m.DemoGateway(FakeDemoClient(), 0).max_orders, 0)
        c0, g0 = self.gw(max_orders=0)
        asyncio.run(g0.select_practice())
        with self.assertRaises(m.DemoGuardError):
            asyncio.run(g0.place_demo_order(76, "CALL", 1.0, 60))
        self.assertEqual(c0.orders, [])

    def test_balance_flipping_back_to_real_blocks_the_order(self):
        client, gw = self.gw()
        asyncio.run(gw.select_practice())
        client.active_balance_id = FakeDemoClient.REAL            # something switched the account behind our back
        with self.assertRaisesRegex(m.DemoGuardError, "NOT the practice"):
            asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        self.assertEqual(client.orders, [])

    def test_gateway_cannot_be_reconfigured_and_hides_other_methods(self):
        client, gw = self.gw()
        with self.assertRaises(AttributeError):
            gw.max_orders = 99
        for name in ("buy_blitz", "change_balance", "get_balances", "dispatcher"):
            with self.assertRaises(AttributeError):
                getattr(gw, name)

    def test_event_capture_redacts_account_identifying_fields(self):
        client, gw = self.gw()
        self.assertTrue(gw.attach_event_capture())
        self.assertEqual(sorted(client.dispatcher.handlers), sorted(m.DEMO_EVENT_NAMES))
        client.dispatcher.emit("position-changed", {"name": "position-changed", "msg": {
            "user_balance_id": 222, "user_id": 5, "status": "closed", "pnl": 0.84,
            "nested": {"balance_amount": 9999.5, "instrument": "turbo"}, "ssid": "secret-token"}})
        blob = json.dumps(gw.events)
        for leaked in ("222", "9999.5", "secret-token", "user_id", "balance"):
            self.assertNotIn(leaked, blob)
        self.assertIn("closed", blob)
        self.assertIn("0.84", blob)
        for _ in range(300):
            client.dispatcher.emit("order-created", {"k": 1})
        self.assertLessEqual(len(gw.events), 200)

    def test_event_capture_absent_dispatcher_is_reported(self):
        client = FakeDemoClient()
        del client.dispatcher
        self.assertFalse(m.DemoGateway(client).attach_event_capture())

    # ------------- modes
    def run_mode(self, coro_fn, client):
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, pair="EURUSD_OTC", catalogue="turbo", cycles=2, limit=150,
                               poll_offset=5.0, max_runtime=1800.0, max_orders=1)
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(coro_fn(args, client))
        return code, tmp, "\n".join(cm.output)

    def test_demo_check_switches_to_practice_and_sends_no_order(self):
        client = FakeDemoClient()
        code, tmp, logs = self.run_mode(lambda a, c: m.run_demo_check(a, lambda: m.DemoGateway(c, 0)), client)
        self.assertEqual(code, 0)
        self.assertEqual(client.orders, [])
        self.assertIn("DEMO_GUARD_OK", logs)
        self.assertEqual(json.loads((tmp / "demo_summary.json").read_text())["order_count"], 0)
        self.assertEqual(client.closed, 1)

    def test_demo_check_fails_closed_when_switch_does_not_work(self):
        client = FakeDemoClient(switch_works=False)
        code, tmp, logs = self.run_mode(lambda a, c: m.run_demo_check(a, lambda: m.DemoGateway(c, 0)), client)
        self.assertEqual(code, 1)
        self.assertIn("DEMO_GUARD_FAIL", logs)
        self.assertEqual(client.orders, [])

    def test_demo_test_sends_exactly_one_practice_order_and_saves_events(self):
        client = FakeDemoClient()
        slept = []

        async def sleeper(sec):
            slept.append(sec)
            client.dispatcher.emit("position-changed", {"status": "closed", "user_balance_id": 222})
        code, tmp, logs = self.run_mode(
            lambda a, c: m.run_demo_test(a, lambda: m.DemoGateway(c, 1), sleeper=sleeper), client)
        self.assertEqual(code, 0)
        self.assertEqual(len(client.orders), 1)
        self.assertEqual(client.orders[0]["balance_at_send"], FakeDemoClient.PRACTICE)
        self.assertEqual(slept, [m.DEMO_EVENT_GRACE_SECONDS])
        events = json.loads((tmp / "demo_events.json").read_text())
        self.assertEqual(events, [{"status": "closed"}])
        summary = json.loads((tmp / "demo_summary.json").read_text())
        self.assertEqual((summary["order_count"], summary["events_captured"]), (1, 1))
        self.assertIn("DEMO_ORDER_RESULT", logs)
        self.assertEqual((summary["demo_results"]["wins"], summary["demo_results"]["results"]), (1, 1))
        saved = json.loads((tmp / "demo_orders.json").read_text())[0]["result"]
        self.assertEqual(saved["result"], {"status": "win", "profit": 0.84, "instrument": "blitz"})   # redacted result kept
        self.assertNotIn("222", json.dumps(saved))

    def test_demo_test_result_timeout_still_reports_the_order_that_was_sent(self):
        client = FakeDemoClient(order_delay=1.0)
        old = m.DEMO_RESULT_TIMEOUT
        m.DEMO_RESULT_TIMEOUT = 0.05
        try:
            code, tmp, logs = self.run_mode(lambda a, c: m.run_demo_test(a, lambda: m.DemoGateway(c, 1)), client)
        finally:
            m.DEMO_RESULT_TIMEOUT = old
        self.assertEqual(code, 1)
        summary = json.loads((tmp / "demo_summary.json").read_text())
        self.assertEqual(summary["order_count"], 1)                      # the order WAS sent
        self.assertIn("TimeoutError", summary["error"])
        self.assertIn("An order WAS sent", logs)

    def test_default_result_wait_is_longer_than_the_option_and_the_librarys_own_wait(self):
        self.assertGreaterEqual(m.DEMO_RESULT_TIMEOUT, 120)             # the library waits up to 90 s itself

    def test_demo_test_uses_another_open_pair_when_the_requested_one_is_closed(self):
        cat = {76: {"ticker": "EURUSD-OTC", "is_open": False}, 81: {"ticker": "GBPUSD-OTC", "is_open": True},
               85: {"ticker": "USDJPY-OTC", "is_open": True}, 79: {"ticker": "EURJPY-OTC", "is_open": False},
               9999: {"ticker": "BTCUSD-OTC", "is_open": True}}
        client = FakeDemoClient(catalogue=cat)
        code, tmp, logs = self.run_mode(lambda a, c: m.run_demo_test(a, lambda: m.DemoGateway(c, 1)), client)
        self.assertEqual(code, 0)
        self.assertEqual([o["active_id"] for o in client.orders], [81])           # GBPUSD_OTC, never a closed or non-forex pair
        self.assertEqual(client.orders[0]["balance_at_send"], FakeDemoClient.PRACTICE)
        self.assertIn("DEMO_TEST_FALLBACK", logs)
        self.assertEqual(json.loads((tmp / "demo_summary.json").read_text())["pair"], "GBPUSD_OTC")
        self.assertEqual(json.loads((tmp / "demo_orders.json").read_text())[0]["pair"], "GBPUSD_OTC")

    def test_pick_open_forex_pair_prefers_majors_and_skips_closed(self):
        cat = {76: {"ticker": "EURUSD-OTC", "is_open": False}, 2201: {"ticker": "NOKJPY-OTC", "is_open": True},
               78: {"ticker": "USDCHF-OTC", "is_open": True}}
        self.assertEqual(m.pick_open_forex_pair(cat)["pair"], "USDCHF_OTC")
        self.assertEqual(m.pick_open_forex_pair(cat, exclude="USDCHF_OTC")["pair"], "NOKJPY_OTC")
        self.assertIsNone(m.pick_open_forex_pair({79: {"ticker": "EURJPY-OTC", "is_open": False}}))

    def test_demo_test_sends_nothing_when_guard_fails_or_pair_closed(self):
        for client in (FakeDemoClient(switch_works=False),
                       FakeDemoClient(catalogue={76: {"ticker": "EURUSD-OTC", "is_open": False}})):
            code, tmp, logs = self.run_mode(
                lambda a, c: m.run_demo_test(a, lambda: m.DemoGateway(c, 1)), client)
            self.assertEqual(code, 1)
            self.assertEqual(client.orders, [])

    def rows_now(self, clock):
        last_open = (int(clock.t) // 60 - 1) * 60
        return call_rows(start=last_open - (CALL_N - 1) * 60)

    def test_demo_trade_orders_on_signals_up_to_the_cap_and_never_more(self):
        clock = Clock(T0 + 200 * 60 + 65)
        cat = {76: {"ticker": "EURUSD-OTC", "is_open": True}, 81: {"ticker": "GBPUSD-OTC", "is_open": True}}
        client = FakeDemoClient(catalogue=cat, handlers={76: lambda: self.rows_now(clock),
                                                         81: lambda: self.rows_now(clock)})
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, catalogue="turbo", cycles=1, limit=150, poll_offset=5.0,
                               max_runtime=1800.0, max_orders=1, timing="closed")
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_demo_trade(args, client_factory=lambda: m.DemoGateway(client, 1),
                                                clock=clock, sleeper=clock.sleep))
        logs = "\n".join(cm.output)
        self.assertEqual(code, 0)
        self.assertEqual(len(client.orders), 1)                              # two signals, cap is one
        self.assertEqual(client.orders[0]["balance_at_send"], FakeDemoClient.PRACTICE)
        self.assertEqual(client.orders[0]["amount"], 1.0)
        self.assertIn("DEMO_ORDER_SKIPPED", logs)                            # second signal skipped by the cap
        self.assertIn("DEMO_ORDER_STARTED", logs)
        self.assertIn("DEMO_WAITING_FOR_RESULTS", logs)
        self.assertIn("DEMO_ORDER_RESULT", logs)
        orders = json.loads((tmp / "demo_orders.json").read_text())
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0]["status"], "RESULT_RECEIVED")
        self.assertEqual(orders[0]["classified"]["outcome"], "WIN")
        trade_summary = json.loads((tmp / "demo_summary.json").read_text())
        self.assertEqual(trade_summary["order_count"], 1)
        self.assertEqual(trade_summary["demo_results"]["wins"], 1)
        self.assertEqual(json.loads((tmp / "scan_summary.json").read_text())["signals"], 2)

    def test_a_waiting_order_never_stalls_the_scan(self):
        clock = Clock(T0 + 200 * 60 + 65)
        cat = {76: {"ticker": "EURUSD-OTC", "is_open": True}, 81: {"ticker": "GBPUSD-OTC", "is_open": True}}
        # the order only completes once the scan has fetched cycle 2 for both pairs (4 fetches)
        client = FakeDemoClient(catalogue=cat, release_after_fetches=4,
                                handlers={76: lambda: self.rows_now(clock), 81: lambda: self.rows_now(clock)})
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, catalogue="turbo", cycles=2, limit=150, poll_offset=5.0,
                               max_runtime=100000.0, max_orders=1, timing="closed")

        async def go():
            return await asyncio.wait_for(
                m.run_demo_trade(args, client_factory=lambda: m.DemoGateway(client, 1), clock=clock,
                                 sleeper=clock.sleep), timeout=10)
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            code = asyncio.run(go())            # would hang (and fail) if the scan waited for the order
        self.assertEqual(code, 0)
        self.assertEqual(len(client.fetched), 4)
        self.assertEqual(json.loads((tmp / "demo_orders.json").read_text())[0]["status"], "RESULT_RECEIVED")

    def test_failed_order_is_recorded_not_hidden(self):
        clock = Clock(T0 + 200 * 60 + 65)
        client = FakeDemoClient(handlers={76: lambda: self.rows_now(clock)}, order_delay=1.0)
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, catalogue="turbo", cycles=1, limit=150, poll_offset=5.0,
                               max_runtime=1800.0, max_orders=1, timing="closed")
        old = m.DEMO_RESULT_TIMEOUT
        m.DEMO_RESULT_TIMEOUT = 0.05
        try:
            with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
                asyncio.run(m.run_demo_trade(args, client_factory=lambda: m.DemoGateway(client, 1),
                                             clock=clock, sleeper=clock.sleep))
        finally:
            m.DEMO_RESULT_TIMEOUT = old
        rec = json.loads((tmp / "demo_orders.json").read_text())[0]
        self.assertEqual(rec["status"], "FAILED")
        self.assertIn("TimeoutError", rec["error"])
        self.assertIn("DEMO_ORDER_FAIL", "\n".join(cm.output))
        self.assertEqual(json.loads((tmp / "demo_summary.json").read_text())["order_count"], 1)

    def test_demo_trade_aborts_before_scanning_if_guard_fails(self):
        clock = Clock(T0 + 200 * 60 + 65)
        client = FakeDemoClient(switch_works=False, handlers={76: lambda: self.rows_now(clock)})
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, catalogue="turbo", cycles=1, limit=150, poll_offset=5.0,
                               max_runtime=1800.0, max_orders=3, timing="closed")
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            code = asyncio.run(m.run_demo_trade(args, client_factory=lambda: m.DemoGateway(client, 3),
                                                clock=clock, sleeper=clock.sleep))
        self.assertEqual(code, 1)
        self.assertEqual((client.orders, client.fetched), ([], []))
        self.assertEqual(json.loads((tmp / "scan_summary.json").read_text())["aborted"], "DEMO_GUARD_FAIL")

    def test_plain_scan_still_cannot_order_even_if_the_client_could(self):
        clock = Clock(T0 + 200 * 60 + 65)
        client = FakeDemoClient(handlers={76: lambda: self.rows_now(clock)})
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, catalogue="turbo", cycles=1, limit=150, poll_offset=5.0,
                               max_runtime=1800.0)
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            asyncio.run(m.run_scan(args, client_factory=lambda: m.ReadOnlyIQ(client), clock=clock,
                                   sleeper=clock.sleep))
        self.assertEqual((client.orders, client.switches), ([], []))



class DemoResultTests(unittest.TestCase):
    LIVE = {"status": "closed", "result": "win", "profit": 0.8700000000000001, "pnl": 0.8700000000000001,
            "order_id": 14565211897}

    def test_live_result_shape_is_a_win_with_87_percent_payout(self):
        c = m.classify_demo_result(self.LIVE)
        self.assertEqual(c["outcome"], "WIN")
        self.assertAlmostEqual(c["pnl"], 0.87)

    def test_loss_tie_and_unknown_labels(self):
        self.assertEqual(m.classify_demo_result({"result": "loose", "pnl": -1.0})["outcome"], "LOSS")
        self.assertEqual(m.classify_demo_result({"result": "equal", "pnl": 0.0})["outcome"], "TIE")
        self.assertEqual(m.classify_demo_result({"status": "closed", "pnl": -1.0})["outcome"], "LOSS")   # no label: sign of pnl
        self.assertEqual(m.classify_demo_result({"status": "closed", "profit": 0.84})["outcome"], "WIN")
        # label alone (no money field) must be enough, and a recognised label wins over a missing pnl
        self.assertEqual(m.classify_demo_result({"result": "win"}), {"outcome": "WIN", "pnl": None})
        self.assertEqual(m.classify_demo_result({"result": "loose"})["outcome"], "LOSS")
        self.assertEqual(m.classify_demo_result({"result": "equal"})["outcome"], "TIE")
        self.assertEqual(m.classify_demo_result({"result": "WIN "})["outcome"], "WIN")                   # case/space tolerant
        self.assertEqual(m.classify_demo_result({"result": "???"})["outcome"], "UNKNOWN")
        self.assertEqual(m.classify_demo_result(None)["outcome"], "UNKNOWN")
        self.assertEqual(m.classify_demo_result({"result": "win", "pnl": True})["pnl"], None)           # bool is not money

    def test_summary_counts_and_payout(self):
        res = [self.LIVE, dict(self.LIVE, pnl=0.85, profit=0.85), {"result": "loss", "pnl": -1.0},
               {"result": "equal", "pnl": 0.0}, {"weird": 1}]
        s = m.summarize_demo_orders(res)
        self.assertEqual((s["results"], s["wins"], s["losses"], s["ties"], s["unknown"]), (5, 2, 1, 1, 1))
        self.assertAlmostEqual(s["win_rate_ex_ties"], 2 / 3)
        self.assertAlmostEqual(s["total_pnl_usd"], 0.87 + 0.85 - 1.0, places=2)
        self.assertAlmostEqual(s["average_payout_on_wins"], 0.86, places=3)
        empty = m.summarize_demo_orders([])
        self.assertEqual((empty["results"], empty["win_rate_ex_ties"], empty["total_pnl_usd"]), (0, None, 0.0))



LIVE_EVENTS = json.loads('[{"name": "position-changed", "msg": {"external_id": 14566014529, "active_id": 1380, "status": "open", "open_quote": 17.790275, "open_time": 1797994636582, "pnl": -0.99, "invest": 1, "raw_event": {"binary_options_option_changed1": {"option_id": 14566014529, "active_id": 1380, "profit_percent": 184, "direction": "call", "result": "opened", "amount": 1, "expiration_size": 60, "rollover_params": {"amount_multiplier": 2, "max_count": 5, "offset": 0, "deadtime": 5, "offset_from_expiration": 60}, "open_time": 1797994636, "expiration_time": 1797994696}}}}, {"name": "position-changed", "msg": {"external_id": 14566014529, "active_id": 1380, "status": "closed", "open_quote": 17.790275, "close_quote": 17.784245, "close_reason": "loose", "open_time": 1797994636582, "close_time": 1797994696000, "pnl": -1, "invest": 1, "raw_event": {"binary_options_option_changed1": {"option_id": 14566014529, "active_id": 1380, "profit_percent": 184, "direction": "call", "result": "loose", "amount": 1, "expiration_size": 60, "rollover_params": {"amount_multiplier": 2, "max_count": 5, "offset": 0, "deadtime": 5, "offset_from_expiration": 60}, "open_time": 1797994636, "expiration_time": 1797994696}}}}]')


class DemoFactsTests(unittest.TestCase):
    """Built from the real broker events of the 2026-12-23 demo-trade run (USDZAR_OTC call, a loss)."""
    OID = 14566014529

    def test_facts_from_the_real_events(self):
        facts = m.order_facts_from_events(LIVE_EVENTS, self.OID)
        self.assertEqual(facts["payout_percent"], 84)                       # profit_percent 184
        self.assertEqual(facts["open_quote"], 17.790275)
        self.assertEqual(facts["close_quote"], 17.784245)
        self.assertEqual(facts["close_reason"], "loose")
        self.assertEqual(facts["status"], "closed")
        self.assertEqual(facts["expiration_seconds"], 60)
        self.assertTrue(facts["rollover_params_present"])
        self.assertAlmostEqual(facts["price_move_pct"], -0.0339, places=4)

    def test_facts_for_another_order_id_are_empty(self):
        self.assertEqual(m.order_facts_from_events(LIVE_EVENTS, 999), {})
        self.assertEqual(m.order_facts_from_events([], self.OID), {})
        self.assertEqual(m.order_facts_from_events([{"x": 1}, None, "junk"], self.OID), {})

    def test_event_option_id_reads_both_places(self):
        self.assertEqual(m._event_option_id(LIVE_EVENTS[0]), self.OID)
        only_raw = {"msg": {"raw_event": {"binary_options_option_changed1": {"option_id": 5}}}}
        self.assertEqual(m._event_option_id(only_raw), 5)
        self.assertIsNone(m._event_option_id({"msg": {"external_id": True}}))
        self.assertIsNone(m._event_option_id({"nothing": 1}))

    def test_real_loss_is_classified_loss_and_summarised(self):
        res = {"status": "closed", "result": "loose", "profit": -1, "pnl": -1, "order_id": self.OID}
        self.assertEqual(m.classify_demo_result(res), {"outcome": "LOSS", "pnl": -1.0})
        s = m.summarize_demo_orders([res])
        self.assertEqual((s["wins"], s["losses"], s["total_pnl_usd"]), (0, 1, -1.0))

    def test_extra_option_halts_further_orders(self):
        client = FakeDemoClient()
        gw = m.DemoGateway(client, 5)
        asyncio.run(gw.select_practice())
        gw.attach_event_capture()
        asyncio.run(gw.place_demo_order(76, "CALL", 1.0, 60))
        for e in LIVE_EVENTS:                                          # the one option we ordered: fine
            e = json.loads(json.dumps(e))
            e["msg"]["external_id"] = 111
            client.dispatcher.emit("position-changed", e)
        self.assertIsNone(gw.halted)
        second = json.loads(json.dumps(LIVE_EVENTS[0]))
        second["msg"]["external_id"] = 222                              # a SECOND option appears: rollover / repeat
        with self.assertLogs("iq_otc_trend_rider", level="ERROR"):
            client.dispatcher.emit("position-changed", second)
        self.assertIn("possible rollover", gw.halted)
        with self.assertRaisesRegex(m.DemoGuardError, "halted"):
            asyncio.run(gw.place_demo_order(76, "PUT", 1.0, 60))
        self.assertEqual(len(client.orders), 1)

    def test_demo_test_saves_the_brokers_own_facts(self):
        client = FakeDemoClient()
        original = client.buy_blitz

        async def buy_and_emit(active_id, direction, amount, duration):
            await original(active_id, direction, amount, duration)
            for e in LIVE_EVENTS:
                client.dispatcher.emit("position-changed", e)
            return {"status": "closed", "result": "loose", "profit": -1, "pnl": -1, "order_id": DemoFactsTests.OID}
        client.buy_blitz = buy_and_emit
        tmp = Path(tempfile.mkdtemp())
        args = SimpleNamespace(output_dir=tmp, pair="EURUSD_OTC", catalogue="turbo")
        gw_holder = {}

        def factory():
            gw_holder["gw"] = m.DemoGateway(client, 1)
            return gw_holder["gw"]

        async def fast_sleep(_):
            return None
        with self.assertLogs("iq_otc_trend_rider", level="INFO"):
            # one broker option, but our fake emits events for option OID while counting 1 order -> no halt
            code = asyncio.run(m.run_demo_test(args, factory, sleeper=fast_sleep))
        self.assertEqual(code, 0)
        summary = json.loads((tmp / "demo_summary.json").read_text())
        self.assertEqual(summary["order_facts"]["payout_percent"], 84)
        self.assertEqual(summary["demo_results"]["losses"], 1)
        self.assertIsNone(summary["halted"])



class RejectionFamilyTests(unittest.TestCase):
    """Bullish cases are (open, high, low, close); the bearish twins are the same candles flipped upside down."""
    ENGULF = ((10.03, 10.27, 9.90, 10.25), (10.20, 10.25, 10.00, 10.05), None)
    PIERCE = ((9.99, 10.22, 9.95, 10.20), (10.30, 10.32, 10.00, 10.02), None)
    TWEEZER = ((10.04, 10.18, 10.01, 10.15), (10.20, 10.22, 10.00, 10.05), None)
    STAR = ((10.22, 10.45, 10.20, 10.40), (10.20, 10.24, 10.15, 10.21), (10.50, 10.52, 10.20, 10.22))
    HAMMER_RED = ((10.20, 10.23, 9.50, 10.00), None, None)
    HAMMER_GREEN = ((10.00, 10.23, 9.50, 10.20), None, None)

    def bull(self, case):
        return m.rejection_patterns("CALL", *case)

    def bear(self, case):
        flip = lambda c: None if c is None else m._mirror(c)
        return m.rejection_patterns("PUT", *[flip(c) for c in case])

    def test_each_pattern_fires_for_calls(self):
        self.assertEqual(self.bull(self.ENGULF), ["BULLISH_ENGULFING"])
        self.assertEqual(self.bull(self.PIERCE), ["PIERCING_LINE"])
        self.assertIn("TWEEZER_BOTTOM", self.bull(self.TWEEZER))
        self.assertIn("MORNING_STAR", self.bull(self.STAR))
        self.assertEqual(self.bull(self.HAMMER_RED), ["HAMMER"])           # any colour
        self.assertEqual(self.bull(self.HAMMER_GREEN), ["HAMMER"])

    def test_each_pattern_fires_for_puts_as_the_mirror_image(self):
        self.assertEqual(self.bear(self.ENGULF), ["BEARISH_ENGULFING"])
        self.assertEqual(self.bear(self.PIERCE), ["DARK_CLOUD_COVER"])
        self.assertIn("TWEEZER_TOP", self.bear(self.TWEEZER))
        self.assertIn("EVENING_STAR", self.bear(self.STAR))
        self.assertEqual(self.bear(self.HAMMER_RED), ["INVERTED_HAMMER"])
        self.assertEqual(self.bear(self.HAMMER_GREEN), ["INVERTED_HAMMER"])

    def test_bullish_patterns_do_not_fire_for_puts_and_vice_versa(self):
        for case in (self.ENGULF, self.PIERCE, self.STAR, self.HAMMER_GREEN):
            self.assertEqual(m.rejection_patterns("PUT", *case), [], case)
            flip = [None if c is None else m._mirror(c) for c in case]
            self.assertEqual(m.rejection_patterns("CALL", *flip), [], case)

    def test_near_misses_do_not_fire(self):
        # previous candle green: no engulfing / piercing / tweezer
        green_prev = (10.0, 10.25, 9.95, 10.2)
        self.assertEqual(m.rejection_patterns("CALL", (10.03, 10.27, 9.90, 10.25), green_prev), [])
        # engulfing needs the body to cover the previous body (opens above its close here)
        self.assertEqual(m.rejection_patterns("CALL", (10.08, 10.27, 9.90, 10.25), self.ENGULF[1]), [])
        # piercing needs a close ABOVE the previous body's midpoint (10.16)
        self.assertEqual(m.rejection_patterns("CALL", (9.99, 10.20, 9.95, 10.12), self.PIERCE[1]), [])
        # star: middle candle too big
        big_mid = (10.10, 10.30, 10.00, 10.25)
        self.assertNotIn("MORNING_STAR", m.rejection_patterns("CALL", self.STAR[0], big_mid, self.STAR[2]))
        # a plain doji is not a one-sided rejection
        self.assertEqual(m.rejection_patterns("CALL", (10.0, 10.3, 9.7, 10.0), None, None), [])
        # unknown direction / zero-range candle
        self.assertEqual(m.rejection_patterns("HOLD", *self.ENGULF), [])
        self.assertEqual(m.rejection_patterns("CALL", (1, 1, 1, 1), (1, 1, 1, 1), (1, 1, 1, 1)), [])

    def test_decide_uses_the_family_and_reports_the_pattern(self):
        d = m.decide(snap(open=10.03, high=10.27, low=9.90, close=10.25, prev1=self.ENGULF[1]))
        self.assertEqual((d.direction, d.pattern), ("CALL", "BULLISH_ENGULFING"))
        d = m.decide(snap(open=10.0, high=10.2, low=10.0, close=10.2, prev1=None))        # no pattern at all
        self.assertEqual(d.reason, "NO_REJECTION_CANDLE")
        both = m.decide(snap(open=10.0, high=10.25, low=9.5, close=10.2, prev1=(10.2, 10.25, 9.5, 10.02)))
        self.assertIn("HAMMER", both.pattern)

    def test_snapshot_carries_the_two_previous_candles(self):
        cs = [m.Candle(T0 + 60 * k, 10 + k, 11 + k, 9 + k, 10.5 + k) for k in range(60)]
        ind = {k: [1.0] * 60 for k in ("ema20", "ema50", "rsi14", "plus_di", "minus_di", "adx14", "atr14")}
        sn = m.snapshot_at(cs, ind, 30)
        self.assertEqual(sn.prev1, (cs[29].open, cs[29].high, cs[29].low, cs[29].close))
        self.assertEqual(sn.prev2, (cs[28].open, cs[28].high, cs[28].low, cs[28].close))
        self.assertIsNone(m.snapshot_at(cs, ind, 0).prev1)
        self.assertIsNone(m.snapshot_at(cs, ind, 1).prev2)

    def test_pattern_is_recorded_on_the_signal(self):
        rows = call_rows()
        res = m.process_cycle(rows, now_after(rows), "EURUSD_OTC", m.PairState())
        self.assertEqual(res.status, "SIGNAL")
        self.assertTrue(res.signal.pattern)
        self.assertIn(res.signal.pattern.split("+")[0], m.BULLISH_NAMES.values())



# ---------------------------------------------------------------- multi-pair fetching / entry at the open
class FetchPairsTests(unittest.TestCase):
    def test_runs_in_parallel_within_the_limit_and_isolates_failures(self):
        state = {"now": 0, "peak": 0}

        class C:
            async def fetch_candles(self, active_id, total):
                state["now"] += 1
                state["peak"] = max(state["peak"], state["now"])
                await asyncio.sleep(0.05)
                state["now"] -= 1
                if active_id == 3:
                    raise ConnectionResetError("boom")
                return [active_id]
        pairs = [{"pair": f"P{i}", "active_id": i} for i in range(1, 13)]
        loop_start = __import__("time").monotonic()
        out = asyncio.run(m.fetch_pairs(C(), pairs, 150, 4))
        elapsed = __import__("time").monotonic() - loop_start
        self.assertEqual(state["peak"], 4)
        self.assertLess(elapsed, 0.05 * 12 * 0.6)                      # far faster than one after another
        self.assertIsInstance(out["P3"], ConnectionResetError)
        self.assertEqual(out["P12"], [12])
        self.assertEqual(len(out), 12)

    def test_per_fetch_timeout(self):
        class Slow:
            async def fetch_candles(self, active_id, total):
                await asyncio.sleep(1.0 if active_id == 2 else 0)
                return [active_id]
        out = asyncio.run(m.fetch_pairs(Slow(), [{"pair": "A", "active_id": 1}, {"pair": "B", "active_id": 2}],
                                        150, 2, timeout=0.05))
        self.assertEqual(out["A"], [1])
        self.assertIsInstance(out["B"], asyncio.TimeoutError)

    def test_concurrent_scan_gives_the_same_result_as_sequential(self):
        def run(conc):
            clock = Clock(T0 + 200 * 60 + 65)
            broker = FakeMultiBroker(SCAN_CAT, {76: lambda: ScanTests.fresh(None, clock),
                                                81: lambda: ScanTests.fresh(None, clock),
                                                85: lambda: []})
            tmp = tempfile.mkdtemp()
            with self.assertLogs("iq_otc_trend_rider", level="INFO"):
                asyncio.run(m.run_scan(scan_args(tmp, 1, concurrency=conc), client_factory=lambda: m.ReadOnlyIQ(broker),
                                       clock=clock, sleeper=clock.sleep))
            d = json.loads((Path(tmp) / "scan_summary.json").read_text())
            return d["signals"], {k: (v["cycles_ok"], v["failures"], v["signals"]) for k, v in d["per_pair"].items()}
        self.assertEqual(run(1), run(8))


class LiveHarness:
    """Builds candle responses for the two moments of a minute: just before and just after the close."""

    @staticmethod
    def rows(clock, before_edit=None, after_edit=None, drop_forming=False):
        t = clock.t
        minute = int(t // 60) * 60
        if t % 60 > 30:                                              # before the close: last row is still forming
            rows = call_rows(start=minute - (CALL_N - 1) * 60)
            if before_edit:
                before_edit(rows[-1])
            return rows[:-1] if drop_forming else rows
        rows = call_rows(start=minute - CALL_N * 60)                 # after: that row is closed, a new one forms
        if after_edit:
            after_edit(rows[-1])
        rows.append(dict(rows[-1], from_time=minute))
        return rows

    @staticmethod
    def make_red(row):
        row["close"] = row["open"] - 0.0001
        row["low"] = min(row["low"], row["close"])


def live_args(tmp, **kw):
    d = dict(catalogue="turbo", cycles=1, limit=150, max_runtime=10_000.0, output_dir=Path(tmp), concurrency=8,
             lead=4.0)
    d.update(kw)
    return SimpleNamespace(**d)


class PreCloseTests(unittest.TestCase):
    CAT = {76: {"ticker": "EURUSD-OTC", "is_open": True}}

    def run_live(self, handler, cycles=1, **kw):
        clock = Clock(T0 + 400 * 60 + 10)
        broker = FakeMultiBroker(self.CAT, {76: lambda: handler(clock)})
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_live(live_args(tmp, cycles=cycles, **kw),
                                          client_factory=lambda: m.ReadOnlyIQ(broker), clock=clock,
                                          sleeper=clock.sleep))
        summary = json.loads((Path(tmp) / "live_summary.json").read_text())
        return code, summary, "\n".join(cm.output), Path(tmp), broker

    def test_signal_seen_before_the_close_and_confirmed_after(self):
        code, s, logs, tmp, broker = self.run_live(lambda c: LiveHarness.rows(c))
        self.assertEqual(code, 0)
        self.assertEqual((s["provisional"]["signals"], s["provisional"]["confirmed"], s["provisional"]["changed"]),
                         (1, 1, 0))
        self.assertEqual(s["provisional"]["final_only_not_traded"], 0)
        self.assertIn("PROVISIONAL_SIGNAL", logs)
        self.assertEqual(broker.fetched, [76, 76])                    # one pre-close and one confirmation fetch
        self.assertEqual(broker.order_calls, 0)
        self.assertIn("CONFIRMED", (tmp / "provisional_signals.csv").read_text())

    def test_signal_that_disappears_at_the_close_is_marked_changed(self):
        code, s, logs, tmp, _ = self.run_live(lambda c: LiveHarness.rows(c, after_edit=LiveHarness.make_red))
        self.assertEqual((s["provisional"]["signals"], s["provisional"]["changed"], s["provisional"]["confirmed"]),
                         (1, 1, 0))
        self.assertIn("status=CHANGED", logs)

    def test_signal_visible_only_after_the_close_is_not_traded(self):
        code, s, logs, tmp, _ = self.run_live(lambda c: LiveHarness.rows(c, before_edit=LiveHarness.make_red))
        self.assertEqual(s["provisional"]["signals"], 0)
        self.assertEqual(s["provisional"]["final_only_not_traded"], 1)
        self.assertIn("FINAL_ONLY", logs)

    def test_never_acts_when_the_forming_candle_is_missing(self):
        code, s, logs, tmp, _ = self.run_live(lambda c: LiveHarness.rows(c, drop_forming=True))
        self.assertEqual(s["provisional"]["signals"], 0)
        self.assertEqual(s["failures_by_category"].get("NOT_CURRENT"), 1)

    def test_slow_pass_never_produces_a_late_entry(self):
        def slow(clock):
            before = clock.t % 60 > 30
            rows = LiveHarness.rows(clock)
            if before:
                clock.t = (int(clock.t // 60) + 1) * 60 + 0.5          # the answer arrives after the open
            return rows
        code, s, logs, tmp, _ = self.run_live(slow)
        self.assertEqual(s["provisional"]["signals"], 0)
        self.assertEqual(s["failures_by_category"].get("LATE_AFTER_OPEN"), 1)

    def test_read_only_preclose_scan_cannot_order(self):
        code, s, logs, tmp, broker = self.run_live(lambda c: LiveHarness.rows(c), cycles=3)
        self.assertEqual((broker.order_calls, s["order_count"]), (0, 0))
        self.assertEqual(s["cycles_ok"], 3)

    # ------------- demo-trade entering at the open
    def run_trade(self, cycles, max_orders, pace=True, emit_events=False, **kw):
        clock = Clock(T0 + 400 * 60 + 10)
        client = FakeDemoClient(handlers={76: lambda: LiveHarness.rows(clock)})
        waits = []

        async def order_sleeper(sec):
            waits.append(sec)
        if emit_events:
            original = client.buy_blitz

            async def buy_and_emit(active_id, direction, amount, duration):
                await original(active_id, direction, amount, duration)
                boundary = (int(clock.t // 60)) * 60
                client.dispatcher.emit("position-changed", {"msg": {"external_id": 7, "open_time": boundary * 1000 + 250,
                                                                     "status": "closed"}})
                return {"status": "closed", "result": "win", "pnl": 0.84, "order_id": 7}
            client.buy_blitz = buy_and_emit
        tmp = Path(tempfile.mkdtemp())
        args = live_args(tmp, cycles=cycles, max_orders=max_orders, pace=pace, timing="preclose", **kw)
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_demo_trade(args, client_factory=lambda: m.DemoGateway(client, max_orders),
                                                clock=clock, sleeper=clock.sleep, order_sleeper=order_sleeper))
        orders = json.loads((tmp / "demo_orders.json").read_text())
        return code, client, orders, waits, "\n".join(cm.output), tmp

    def test_order_is_timed_to_the_next_open_on_the_practice_balance(self):
        code, client, orders, waits, logs, tmp = self.run_trade(1, 1)
        self.assertEqual(code, 0)
        self.assertEqual(len(client.orders), 1)
        self.assertEqual(client.orders[0]["balance_at_send"], FakeDemoClient.PRACTICE)
        self.assertEqual(orders[0]["entry_boundary_epoch"], T0 + 401 * 60)
        # the pass runs at boundary - 4 s, the order waits until boundary - 0.3 s
        self.assertEqual(len(waits), 1)
        self.assertAlmostEqual(waits[0], 4.0 - m.ENTRY_SEND_LEAD_SECONDS, places=2)

    def test_entry_delay_after_the_open_is_measured_from_the_brokers_open_time(self):
        code, client, orders, waits, logs, tmp = self.run_trade(1, 1, emit_events=True)
        self.assertIn("entry_delay_after_open_s", orders[0])
        self.assertLess(abs(orders[0]["entry_delay_after_open_s"]), 61)

    def test_orders_are_spread_over_the_run(self):
        code, client, orders, waits, logs, tmp = self.run_trade(cycles=10, max_orders=2)
        self.assertEqual(len(client.orders), 2)
        gap = orders[1]["entry_boundary_epoch"] - orders[0]["entry_boundary_epoch"]
        self.assertGreaterEqual(gap, 300)                              # 10 minutes / 2 orders
        self.assertIn("reason=pacing", logs)

    def test_without_pacing_orders_go_out_on_consecutive_minutes(self):
        code, client, orders, waits, logs, tmp = self.run_trade(cycles=10, max_orders=3, pace=False)
        self.assertEqual(len(client.orders), 3)
        stamps = [o["entry_boundary_epoch"] for o in orders]
        self.assertEqual([b - a for a, b in zip(stamps, stamps[1:])], [60, 60])

    def test_many_orders_allowed_up_to_the_hard_cap(self):
        self.assertEqual(m.DEMO_HARD_CAP_ORDERS, 60)
        code, client, orders, waits, logs, tmp = self.run_trade(cycles=8, max_orders=60, pace=False)
        self.assertEqual(len(client.orders), 8)                        # one per minute of data, none refused

    def test_open_order_limit(self):
        client = FakeDemoClient(order_delay=0.2)
        gw = m.DemoGateway(client, 60)
        old = m.DEMO_MAX_OPEN_ORDERS
        m.DEMO_MAX_OPEN_ORDERS = 1

        async def go():
            await gw.select_practice()
            first = asyncio.ensure_future(gw.place_demo_order(76, "CALL", 1.0, 60))
            await asyncio.sleep(0.02)
            with self.assertRaisesRegex(m.DemoGuardError, "waiting"):
                await gw.place_demo_order(76, "PUT", 1.0, 60)
            await first
            await gw.place_demo_order(76, "PUT", 1.0, 60)             # free again once the first finished
        try:
            asyncio.run(go())
        finally:
            m.DEMO_MAX_OPEN_ORDERS = old
        self.assertEqual(len(client.orders), 2)


class TimingCliTests(unittest.TestCase):
    def test_timing_defaults_and_validation(self):
        seen = {}
        orig = (m.run_live, m.run_scan, m.run_demo_trade)

        async def spy_live(a, *x, **k):
            seen["live"] = (a.timing, a.concurrency, a.lead)
            return 0

        async def spy_scan(a, *x, **k):
            seen["scan"] = a.timing
            return 0

        async def spy_trade(a, *x, **k):
            seen["trade"] = (a.timing, a.pace, a.max_orders)
            return 0
        m.run_live, m.run_scan, m.run_demo_trade = spy_live, spy_scan, spy_trade
        try:
            out = ["--output-dir", tempfile.mkdtemp()]
            m.main(["--mode", "scan"] + out)
            m.main(["--mode", "scan", "--timing", "preclose"] + out)
            m.main(["--mode", "demo-trade", "--confirm-demo-only", m.DEMO_CONFIRM_PHRASE, "--max-orders", "50"] + out)
            for bad in (["--concurrency", "0"], ["--concurrency", "99"], ["--lead", "1"], ["--lead", "99"]):
                with self.assertRaises(SystemExit):
                    m.main(["--mode", "scan"] + bad + out)
        finally:
            m.run_live, m.run_scan, m.run_demo_trade = orig
        self.assertEqual(seen["scan"], "closed")
        self.assertEqual(seen["live"], ("preclose", 8, 4.0))
        self.assertEqual(seen["trade"], ("preclose", True, 50))


# ---------------------------------------------------------------- safety
FORBIDDEN = re.compile(r"(^|_)(buy|sell|place_order|open_position|execute_order|recovery|martingale|"
                       r"stake_escalat\w*|buy_blitz|buy_digital)($|_)", re.I)


class SafetyTests(unittest.TestCase):
    def _tree(self):
        return ast.parse(MAIN_SRC.read_text(encoding="utf-8"))

    def test_order_identifiers_exist_only_inside_demo_gateway(self):
        tree = self._tree()
        gateway = next(n for n in ast.walk(tree) if isinstance(n, ast.ClassDef) and n.name == "DemoGateway")
        lo, hi = gateway.lineno, gateway.end_lineno
        outside, inside = [], 0
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Name):
                names.append(node.id)
            elif isinstance(node, ast.Attribute):
                names.append(node.attr)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                names.append(node.name)
            elif isinstance(node, ast.arg):
                names.append(node.arg)
            for n in names:
                if FORBIDDEN.search(n):
                    if lo <= node.lineno <= hi:
                        inside += 1
                    else:
                        outside.append((n, node.lineno))
        self.assertEqual(outside, [])
        self.assertEqual(inside, 1)                                   # exactly one order call exists

    def test_place_demo_order_is_called_only_from_the_demo_paths(self):
        tree = self._tree()
        funcs = [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
        callers = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) \
                    and node.func.attr == "place_demo_order":
                enclosing = [f for f in funcs if f.lineno <= node.lineno <= f.end_lineno]
                callers.add(max(enclosing, key=lambda f: f.lineno).name)     # innermost function
        self.assertEqual(callers, {"_demo_order_task", "run_demo_test"})

    def test_read_only_modes_never_reference_the_demo_gateway(self):
        tree = self._tree()
        read_only = {"run_poll", "run_history", "run_account", "run_scan", "run_live", "fetch_pairs",
                     "default_client_factory", "inspect_api", "replay_pairs"}
        seen = set()
        for fn in ast.walk(tree):
            if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)) and fn.name in read_only:
                seen.add(fn.name)
                for node in ast.walk(fn):
                    ident = node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else ""
                    self.assertNotIn(ident, ("DemoGateway", "demo_client_factory", "place_demo_order",
                                             "select_practice"), fn.name)
        self.assertEqual(seen, read_only)

    def test_demo_modes_require_the_typed_confirmation_before_anything_starts(self):
        import os
        for k in ("IQ_EMAIL", "IQ_PASS"):
            os.environ.pop(k, None)
        for mode in m.DEMO_MODES:
            for bad in ([], ["--confirm-demo-only", "yes"], ["--confirm-demo-only", "YES-DEMO-ONLY "]):
                with self.assertRaises(SystemExit, msg=(mode, bad)):
                    m.main(["--mode", mode, "--output-dir", tempfile.mkdtemp()] + bad)
        with self.assertRaises(SystemExit):
            m.main(["--mode", "demo-trade", "--confirm-demo-only", m.DEMO_CONFIRM_PHRASE, "--max-orders", "61",
                    "--output-dir", tempfile.mkdtemp()])
        # right phrase but no credentials: stops at configuration (exit 2), never reaching a broker
        self.assertEqual(m.main(["--mode", "demo-check", "--confirm-demo-only", m.DEMO_CONFIRM_PHRASE,
                                 "--output-dir", tempfile.mkdtemp()]), 2)

    def test_no_order_strings_called_dynamically(self):
        tree = ast.parse(MAIN_SRC.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ("getattr", "eval", "exec"):
                if node.func.id in ("eval", "exec"):
                    self.fail("eval/exec not allowed")
                # getattr only with the literal allow-listed names
                arg = node.args[1] if len(node.args) > 1 else None
                self.assertTrue(isinstance(arg, ast.Constant) and arg.value in
                                ("close", "model_dump", "dict", "_asdict", "get_all_actives_status",
                                 "get_actives", "IQOption", "Candle", "Balance", "type", "id", "active_balance_id", "dispatcher", "add_listener", "model_fields",
                                 "__annotations__", "annotation") or isinstance(arg, ast.Name),
                                f"unexpected getattr at line {node.lineno}")

    def test_no_spikefade_reference(self):
        text = MAIN_SRC.read_text(encoding="utf-8").lower()
        self.assertNotIn("spikefade", text)
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                self.assertFalse(any("spike" in a.name for a in node.names))
            if isinstance(node, ast.ImportFrom):
                self.assertNotIn("spike", node.module or "")

    def test_facade_blocks_everything_else(self):
        class Broker:
            calls = []
            def __getattr__(self, name):
                raise AssertionError(name)
            async def start(self): pass
        facade = m.ReadOnlyIQ(Broker())
        for name in ("buy_blitz", "buy", "sell", "place_order", "open_position", "execute_order", "ws", "_c2"):
            with self.assertRaises(AttributeError):
                getattr(facade, name)
        with self.assertRaises(AttributeError):
            facade.anything = 1

    def test_stake_is_constant_no_escalation_api(self):
        self.assertEqual(m.STAKE, 1.0)
        src = MAIN_SRC.read_text(encoding="utf-8")
        self.assertEqual(len(re.findall(r"^STAKE\s*=", src, re.M)), 1)
        self.assertEqual(m.DEMO_MAX_STAKE, m.STAKE)

    def test_stdlib_only_imports(self):
        tree = ast.parse(MAIN_SRC.read_text(encoding="utf-8"))
        allowed = {"argparse", "asyncio", "csv", "datetime", "inspect", "json", "logging", "math", "os", "re",
                   "sys", "time", "dataclasses", "pathlib", "typing", "__future__", "importlib", "myiq"}
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    self.assertIn(a.name.split(".")[0], allowed)
            elif isinstance(node, ast.ImportFrom):
                self.assertIn((node.module or "").split(".")[0], allowed)

    def test_no_secrets_in_package_sources(self):
        for p in HERE.glob("*.py"):
            self.assertIsNone(re.search(r"(password|passwd|secret|token)\s*=\s*['\"][^'\"]+['\"]", p.read_text(), re.I), p.name)


# ---------------------------------------------------------------- reliability (fake broker)
class FakeBroker:
    """Scripted read-only stand-in for the myiq client."""
    def __init__(self, catalogue=None, fetch_script=None, start_error=None, start_hang=False):
        self.catalogue_data = catalogue if catalogue is not None else {76: {"ticker": "EURUSD-OTC", "is_open": True}}
        self.script = list(fetch_script or [])
        self.start_error, self.start_hang = start_error, start_hang
        self.starts = self.closes = self.fetches = 0
        self.order_calls = 0

    async def start(self):
        self.starts += 1
        if self.start_hang:
            await asyncio.sleep(3600)
        if self.start_error:
            raise self.start_error

    async def close(self):
        self.closes += 1

    async def get_actives(self, kind):
        return self.catalogue_data

    async def fetch_candles(self, active_id, duration, total):
        self.fetches += 1
        item = self.script.pop(0) if self.script else self.script_default()
        if isinstance(item, BaseException):
            raise item
        return item() if callable(item) else item

    def script_default(self):
        raise ConnectionError("script exhausted")

    def buy_blitz(self, *a, **k):  # must never be reached
        self.order_calls += 1
        raise AssertionError("ORDER PATH REACHED")


class Clock:
    def __init__(self, start): self.t = float(start)
    def __call__(self): return self.t
    async def sleep(self, s): self.t += s


def poll_args(tmp, cycles=3, **kw):
    d = dict(pair="EURUSD_OTC", catalogue="turbo", cycles=cycles, limit=150, poll_offset=5.0,
             max_runtime=1800.0, output_dir=Path(tmp))
    d.update(kw)
    return SimpleNamespace(**d)


class ReliabilityTests(unittest.TestCase):
    def run_poll(self, broker_factory, cycles=3, clock_start=None, **kw):
        rows = call_rows()
        start = clock_start if clock_start is not None else rows[-1]["from_time"] + 65
        clock = self.clock = Clock(start)
        tmp = tempfile.mkdtemp()
        with self.assertLogs("iq_otc_trend_rider", level="INFO") as cm:
            code = asyncio.run(m.run_poll(poll_args(tmp, cycles, **kw),
                                          client_factory=lambda: m.ReadOnlyIQ(broker_factory()),
                                          clock=clock, sleeper=clock.sleep))
        summary = json.loads((Path(tmp) / "poll_summary.json").read_text())
        return code, summary, "\n".join(cm.output), Path(tmp)

    def good_rows(self):
        return call_rows()

    def test_happy_path_signal_then_duplicate_and_no_orders(self):
        rows = self.good_rows()
        broker = FakeBroker(fetch_script=[rows, rows])
        code, summary, logs, tmp = self.run_poll(lambda: broker, cycles=2)
        self.assertEqual(code, 0)
        self.assertEqual(summary["signals"], 1)
        self.assertEqual(summary["duplicates_suppressed"], 1)
        self.assertEqual(summary["order_count"], 0)
        self.assertEqual(broker.order_calls, 0)
        self.assertIn("NO_ORDER_PLACED", logs)
        self.assertTrue((tmp / "trend_rider_dry_signals.csv").exists())
        self.assertEqual(broker.closes, 1)

    def test_auth_failure_visible_no_signal(self):
        broker = FakeBroker(start_error=PermissionError("bad creds hunter2"))
        code, summary, logs, _ = self.run_poll(lambda: broker, cycles=2)
        self.assertEqual(code, 1)
        self.assertEqual(summary["aborted"], "AUTH_OR_CONNECT_FAIL")
        self.assertEqual(summary["signals"], 0)
        self.assertEqual(broker.fetches, 0)
        self.assertIn("AUTH_OR_CONNECT_FAIL", logs)

    def test_credentials_are_redacted(self):
        self.assertEqual(m.redact("login hunter2 failed", ("hunter2", None)), "login *** failed")

    def test_start_timeout(self):
        orig = m.CONNECT_TIMEOUT
        m.CONNECT_TIMEOUT = 0.05
        try:
            broker = FakeBroker(start_hang=True)
            code, summary, logs, _ = self.run_poll(lambda: broker, cycles=1)
        finally:
            m.CONNECT_TIMEOUT = orig
        self.assertEqual(code, 1)
        self.assertEqual(summary["aborted"], "AUTH_OR_CONNECT_FAIL")
        self.assertIn("Timed out", logs)

    def test_instrument_missing_from_catalogue(self):
        broker = FakeBroker(catalogue={81: {"ticker": "GBPUSD-OTC"}})
        code, summary, logs, _ = self.run_poll(lambda: broker, cycles=1)
        self.assertEqual((code, summary["aborted"]), (1, "CATALOGUE_FAIL"))
        self.assertEqual(broker.fetches, 0)
        self.assertIn("not found", logs)

    def test_instrument_closed(self):
        broker = FakeBroker(catalogue={76: {"ticker": "EURUSD-OTC", "is_open": False}})
        code, summary, _, _ = self.run_poll(lambda: broker, cycles=1)
        self.assertEqual((code, summary["aborted"]), (1, "CATALOGUE_FAIL"))

    def test_empty_candle_response(self):
        broker = FakeBroker(fetch_script=[[]])
        code, summary, logs, _ = self.run_poll(lambda: broker, cycles=1)
        self.assertEqual(code, 1)
        self.assertEqual(summary["failures_by_category"], {"EMPTY": 1})
        self.assertEqual(summary["signals"], 0)

    def test_api_timeout_then_reconnect_then_recovery(self):
        rows = self.good_rows()
        brokers = []

        def factory():
            def fresh():   # same values, timestamps re-based to the (advancing) fake clock
                last_open = (int(self.clock.t) // 60 - 1) * 60
                return call_rows(start=last_open - (CALL_N - 1) * 60)
            b = FakeBroker(fetch_script=[TimeoutError("t1"), TimeoutError("t2")] if not brokers else [fresh])
            brokers.append(b)
            return b
        code, summary, logs, _ = self.run_poll(factory, cycles=3)
        self.assertEqual(summary["reconnects"], 1)
        self.assertEqual(len(brokers), 2)
        self.assertEqual(brokers[0].closes, 1)
        self.assertEqual(summary["failures_by_category"].get("TRANSPORT_FAIL"), 2)
        self.assertIn("RECONNECT attempt=1", logs)
        self.assertEqual(summary["signals"], 1)   # recovered; signal only from valid data
        self.assertEqual(code, 0)

    def test_websocket_disconnect_all_cycles_fail_exit_nonzero(self):
        broker = FakeBroker(fetch_script=[ConnectionResetError("ws closed")] * 10)
        code, summary, logs, _ = self.run_poll(lambda: broker, cycles=3)
        self.assertEqual(code, 1)
        self.assertEqual(summary["signals"], 0)
        self.assertIn("TRANSPORT_FAIL", logs)

    def test_reconnect_limit_aborts(self):
        brokers = []

        def factory():
            b = FakeBroker(fetch_script=[ConnectionResetError("x")] * 50)
            brokers.append(b)
            return b
        code, summary, logs, _ = self.run_poll(factory, cycles=30)
        self.assertEqual(code, 1)
        self.assertEqual(summary["aborted"], "RECONNECT_LIMIT")
        self.assertEqual(summary["reconnects"], m.MAX_RECONNECTS)

    def test_malformed_candle_no_signal(self):
        rows = self.good_rows()
        rows[50]["high"] = rows[50]["low"] - 0.01
        code, summary, logs, _ = self.run_poll(lambda: FakeBroker(fetch_script=[rows]), cycles=1)
        self.assertEqual(summary["failures_by_category"], {"MALFORMED": 1})
        self.assertEqual(summary["signals"], 0)

    def test_duplicate_and_out_of_order_timestamps(self):
        dup = self.good_rows()
        dup[60] = dict(dup[59])
        ooo = self.good_rows()
        ooo[70], ooo[71] = ooo[71], ooo[70]
        for rows in (dup, ooo):
            code, summary, _, _ = self.run_poll(lambda r=rows: FakeBroker(fetch_script=[r]), cycles=1)
            self.assertEqual(summary["failures_by_category"], {"MALFORMED": 1})
            self.assertEqual(summary["signals"], 0)

    def test_stale_data_no_signal(self):
        rows = self.good_rows()
        code, summary, _, _ = self.run_poll(lambda: FakeBroker(fetch_script=[rows]), cycles=1,
                                            clock_start=rows[-1]["from_time"] + 900)
        self.assertEqual(summary["failures_by_category"], {"STALE": 1})
        self.assertEqual(summary["signals"], 0)

    def test_session_gap_logged_as_gap_not_malformed(self):
        rows = self.good_rows()
        del rows[100:104]
        code, summary, logs, _ = self.run_poll(lambda: FakeBroker(fetch_script=[rows]), cycles=1,
                                               clock_start=rows[-1]["from_time"] + 65)
        self.assertEqual(summary["failures_by_category"], {"SESSION_GAP": 1})
        self.assertIn("SESSION_GAP", logs)
        self.assertNotIn("MALFORMED", logs)

    def test_workflow_runtime_limit_stops_safely(self):
        rows = self.good_rows()
        broker = FakeBroker(fetch_script=[rows] * 10)
        code, summary, logs, _ = self.run_poll(lambda: broker, cycles=10, max_runtime=100.0)
        self.assertEqual(summary["aborted"], "RUNTIME_LIMIT")
        self.assertEqual(code, 1)
        self.assertIn("WORKFLOW_RUNTIME_LIMIT", logs)
        self.assertLess(broker.fetches, 10)
        self.assertEqual(broker.closes, 1)

    def test_raw_shape_evidence_recorded(self):
        rows = [dict(r, id=1_000_000 + i) for i, r in enumerate(self.good_rows())]
        code, summary, logs, _ = self.run_poll(lambda: FakeBroker(fetch_script=[rows]), cycles=1)
        shape = summary["raw_shape"]
        self.assertTrue(shape["has_from_time"] and shape["has_id_field"])
        self.assertEqual(shape["last_open_field_used"], "from_time")
        self.assertFalse(shape["last_raw_candle_still_forming"])
        self.assertIn("RAW_SHAPE", logs)

    def test_poll_alignment(self):
        self.assertAlmostEqual(m.seconds_until_next_poll(T0 + 10, 5), 55.0)
        self.assertAlmostEqual(m.seconds_until_next_poll(T0 + 62, 5), 3.0)
        self.assertGreaterEqual(m.seconds_until_next_poll(T0 + 59.99, 5), 5.0)

    def test_missing_credentials_without_factory(self):
        import os
        for k in ("IQ_EMAIL", "IQ_PASS"):
            os.environ.pop(k, None)
        with self.assertRaises(RuntimeError):
            asyncio.run(m.run_poll(poll_args(tempfile.mkdtemp())))


class CliTests(unittest.TestCase):
    def test_offline_mode_roundtrip(self):
        tmp = Path(tempfile.mkdtemp())
        rows = gen_rows(8, 0.00004, n=600)
        with (tmp / "c.csv").open("w", newline="") as fh:
            import csv
            w = csv.DictWriter(fh, fieldnames=["from_time", "open", "high", "low", "close"])
            w.writeheader()
            w.writerows(rows)
        code = m.main(["--mode", "offline", "--csv", str(tmp / "c.csv"), "--output-dir", str(tmp / "out")])
        self.assertEqual(code, 0)
        self.assertTrue((tmp / "out" / "trend_rider_simulated_ledger.csv").exists())
        summary = json.loads((tmp / "out" / "offline_summary.json").read_text())
        self.assertGreaterEqual(summary["primary"]["trades"], 1)
        self.assertEqual(summary["evaluations"], 600 - 3 - (m.MIN_CONTIGUOUS_CANDLES - 1))

    def test_offline_bad_csv_fails_closed(self):
        tmp = Path(tmp_dir := tempfile.mkdtemp())
        (tmp / "c.csv").write_text("id,open,high,low,close\n1,1,1,1,1\n")
        self.assertEqual(m.main(["--mode", "offline", "--csv", str(tmp / "c.csv"), "--output-dir", str(tmp / "o")]), 1)

    def test_inspect_mode_without_myiq_does_not_crash(self):
        tmp = Path(tempfile.mkdtemp())
        self.assertEqual(m.main(["--mode", "inspect", "--output-dir", str(tmp)]), 0)
        report = json.loads((tmp / "api_inspection.json").read_text())
        self.assertIn("python", report)

    def test_argument_limits(self):
        with self.assertRaises(SystemExit):
            m.main(["--cycles", "0"])
        with self.assertRaises(SystemExit):
            m.main(["--cycles", str(m.MAX_CYCLES + 1)])
        with self.assertRaises(SystemExit):
            m.main(["--limit", "50"])
        with self.assertRaises(SystemExit):
            m.main(["--pair", "BTCUSD"])


# ---------------------------------------------------------------- workflow / package files
class WorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import yaml
        except ImportError:
            raise unittest.SkipTest("PyYAML not installed")
        path = HERE / ".github" / "workflows" / "iq-otc-trend-rider-dry.yml"
        if not path.exists():
            raise unittest.SkipTest("workflow file not present in this layout")
        cls.text = path.read_text(encoding="utf-8")
        cls.wf = yaml.safe_load(cls.text)

    def test_valid_and_read_only_permissions(self):
        self.assertEqual(self.wf["permissions"], {"contents": "read"})
        trig = self.wf.get("on", self.wf.get(True))
        self.assertIn("workflow_dispatch", trig)

    def test_timeout_and_python(self):
        job = next(iter(self.wf["jobs"].values()))
        self.assertLessEqual(job["timeout-minutes"], 355)   # GitHub hosted jobs end at 360 min
        py = [s for s in job["steps"] if "setup-python" in s.get("uses", "")][0]
        self.assertEqual(str(py["with"]["python-version"]), "3.12")

    def test_secrets_only_in_poll_step(self):
        job = next(iter(self.wf["jobs"].values()))
        holders = [s["name"] for s in job["steps"] if "secrets." in json.dumps(s)]
        self.assertEqual(len(holders), 1)
        self.assertNotIn("echo", "".join(s.get("run", "") for s in job["steps"] if "secrets." in json.dumps(s)).lower().split("python")[0])

    def test_no_order_words_in_workflow(self):
        self.assertIsNone(re.search(r"\b(buy|sell|place_order|martingale)\b", self.text, re.I))

    def test_requirements_pinned(self):
        req = (HERE / "requirements.txt").read_text()
        self.assertIn("myiq==0.1.3", req)
        for line in req.splitlines():
            if line.strip() and not line.startswith("#"):
                self.assertIn("==", line)


if __name__ == "__main__":
    unittest.main(verbosity=2)
