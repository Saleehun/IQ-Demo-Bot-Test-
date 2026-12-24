#!/usr/bin/env python3
"""IQ OTC Trend Rider - final consolidated READ-ONLY DRY implementation.

SAFETY CONTRACT
  * inspect / offline / poll / scan / history / account are READ-ONLY. They reach the broker only
    through the ReadOnlyIQ allow-list facade (start, close, catalogue, fetch_candles, account shape);
    any other attribute of the broker client raises AttributeError.
  * The ONLY code that can send an order is DemoGateway.place_demo_order. It is used only by the three
    explicit demo modes (demo-check places none; demo-test places one; demo-trade places a few), each of
    which refuses to start without the typed confirmation phrase.
  * place_demo_order refuses unless, at that moment, the client's active balance is verified to be the
    PRACTICE (demo) balance. If that cannot be verified, nothing is sent. A real account can never be
    used, by design and by test.
  * Stake is fixed at STAKE (never changed, no Martingale); orders per run are capped (hard cap 60, at most 10 waiting for a result at once).

Modes
  inspect  record the installed myiq API (signatures, Candle fields). No login.
  offline  run the strategy over a local candle CSV (simulated proxy ledger).
  poll     read-only live candle polling of ONE pair, DRY signals only, no orders.
  scan     read-only live scan of EVERY open OTC forex pair in the catalogue, DRY signals only.
  demo-check / demo-test / demo-trade  DEMO-ACCOUNT ONLY (see safety contract); typed confirmation required.
  account  read-only check of the account's balance TYPES and library fields (no amounts, no ids, no orders).
  history  read-only download of up to 1000 recent M1 candles per open OTC forex pair, then an instant
           replay of the rules over them (hundreds of evaluations per pair, no waiting).

Standard library only (plus myiq for inspect/poll). Python 3.12.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import datetime as _dt
import inspect
import json
import logging
import math
import os
import re
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional

VERSION = "2.0.0-final-dry"
LOG = logging.getLogger("iq_otc_trend_rider")

# --------------------------------------------------------------------------
# Strategy / market constants (from the written specification)
# --------------------------------------------------------------------------
PAYOUT = 0.84
STAKE = 1.00                      # fixed reference stake, simulation only
BREAK_EVEN_WIN_RATE = 1.0 / (1.0 + PAYOUT)   # ~0.5435
TIMEFRAME_SECONDS = 60            # M1
EXPIRY_SECONDS = 60               # 1 minute (user's final rules; the first brief said 2 minutes)
EXPIRY_CANDLES = EXPIRY_SECONDS // TIMEFRAME_SECONDS
ADX_MIN = 20.0
CALL_RSI = (50.0, 70.0)
PUT_RSI = (30.0, 50.0)
ADX_RISE_MIN = 2                  # rising in >= 2 of the last 3 comparisons
REQUIRE_ADX_RISING = True         # from the original brief; absent from the user's later list (see report)
ADX_PREFERRED = 25.0              # recorded on each signal; NOT a filter
REQUIRE_EMA_POINTING = False      # DISABLED by the user (2026-12-23): both EMAs pointing in the trade direction
EMA_SLOPE_LOOKBACK = 3            # (only used when REQUIRE_EMA_POINTING is on)
RSI_DEAD_ZONE = 0.0               # DISABLED by the user: 0 = no dead zone around RSI 50
REQUIRE_PULLBACK = False          # DISABLED by the user: pullback towards EMA20
PULLBACK_ATR_MULT = 0.5           # (only used when REQUIRE_PULLBACK is on)
REQUIRE_CHOP_FILTER = False       # DISABLED by the user: candles crossing EMA20 repeatedly
CHOP_LOOKBACK = 10                # (only used when REQUIRE_CHOP_FILTER is on)
CHOP_MAX_CROSSES = 2              # of EMA20 within the last 10 candles; more than 2 = choppy
REQUIRE_TREND_STRENGTH = False    # OFF (my addition, not in the user's rules): EMA20/EMA50 clearly apart
TREND_GAP_ATR_MULT = 0.5          # |EMA20 - EMA50| >= 0.5 x ATR14
REQUIRE_FOLLOW_THROUGH = False    # OFF: waiting a candle contradicts 'enter at the open of the next candle'
SETTLE_HORIZONS = (1, 2, 3)       # forward ledger also scores 1, 2 and 3 minute expiries

# Rejection candle = HAMMER shape (user definition: "small body, long wick").
# CALL: hammer (long LOWER wick). PUT: inverted hammer / shooting star (long UPPER wick).
# The numeric thresholds are conventional textbook values chosen by the implementer,
# not given in the specification; they are explicit constants so they can be reviewed.
REJ_MAX_BODY_FRAC = 1.0 / 3.0        # body <= 1/3 of the candle range ("small body")
REJ_WICK_BODY_MULT = 2.0             # long wick >= 2 x body
REJ_MIN_WICK_RANGE_FRAC = 0.60       # long wick >= 60% of the candle range
REJ_MAX_OPPOSITE_WICK_FRAC = 0.20    # opposite wick <= 20% of range ("little or no")
REJ_REQUIRE_CLOSE_DIRECTION = False  # user 2026-12-23: any colour is fine for the hammer shape

# Data-quality constants
MIN_CONTIGUOUS_CANDLES = 100      # warm-up: EMA50 + ADX14 need convergence room
CLOSE_MARGIN_SECONDS = 1.0        # candle counts as closed only after open+60+margin
MAX_CLOSE_LAG_SECONDS = 90.0      # newest closed candle older than this = stale
FUTURE_TOLERANCE_SECONDS = 5.0
FROZEN_TAIL = 5                   # identical flat candles in a row = frozen feed

# Runtime constants
CONNECT_TIMEOUT = 60
CANDLE_TIMEOUT = 45
CLOSE_TIMEOUT = 15
RECONNECT_AFTER_FAILURES = 2
MAX_RECONNECTS = 3
ALLOWED_PAIRS = ("EURUSD_OTC", "GBPUSD_OTC", "USDJPY_OTC", "AUDUSD_OTC", "EURJPY_OTC")
# Historical evidence only (earlier realtime verification run). Used for a
# WARNING if the resolved ID differs, never for resolution itself.
HISTORICAL_OTC_IDS = {
    "EURUSD_OTC": 76, "GBPUSD_OTC": 81, "USDJPY_OTC": 85,
    "AUDUSD_OTC": 2111, "EURJPY_OTC": 79,
}
# Scan mode
FOREX_CURRENCIES = frozenset({
    "USD", "EUR", "GBP", "JPY", "AUD", "CAD", "CHF", "NZD", "SEK", "NOK", "DKK", "SGD", "HKD",
    "ZAR", "TRY", "MXN", "PLN", "CZK", "HUF", "CNH", "ILS", "THB"})
MAX_CYCLES = 330                    # ~5.5 h; GitHub-hosted jobs stop at 6 h
SCAN_CATALOGUE_REFRESH_EVERY = 5    # re-read the catalogue every N cycles (pairs open/close)
SCAN_CYCLE_BUDGET_SECONDS = 50.0    # stop fetching more pairs this cycle after this long
NAN = float("nan")
# Demo-order safety constants
PRACTICE_BALANCE_TYPE = 4           # myiq README: 1 = real, 4 = practice
DEMO_CONFIRM_PHRASE = "YES-DEMO-ONLY"
DEMO_MODES = ("demo-check", "demo-test", "demo-trade")
DEMO_HARD_CAP_ORDERS = 60           # no setting can exceed this per run (raised from 5 at the user's request)
DEMO_MAX_OPEN_ORDERS = 10           # never more than this many demo orders waiting for a result at once
DEMO_MAX_STAKE = STAKE              # the gateway refuses any other amount
DEMO_DURATION_SECONDS = EXPIRY_SECONDS
DEMO_SWITCH_POLLS = 50              # wait up to ~10 s for the switch to show
DEMO_SWITCH_POLL_INTERVAL = 0.2
DEMO_RESULT_TIMEOUT = DEMO_DURATION_SECONDS + 60   # the library's order call waits for the RESULT (~60 s)
DEMO_EVENT_GRACE_SECONDS = 5
# Faster entries (multi-pair fetching + decide on the nearly finished candle)
DEFAULT_CONCURRENCY = 8             # candle requests in flight at once
PRECLOSE_LEAD_SECONDS = 4.0         # start fetching this long before the candle closes
ENTRY_SEND_LEAD_SECONDS = 0.3       # send the order this long before the next candle opens
PRECLOSE_FETCH_TIMEOUT = 3.0        # a pair that has not answered by then is skipped for this minute
FINAL_CHECK_DELAY_SECONDS = 3.0     # re-check on the CLOSED candle this long after it closed
DEMO_EVENT_NAMES = ("order-created", "position-changed")


# --------------------------------------------------------------------------
# Errors (categories appear in logs so failures are distinguishable)
# --------------------------------------------------------------------------
class DataError(ValueError):
    category = "DATA"


class MalformedDataError(DataError):
    category = "MALFORMED"


class SessionGapError(DataError):
    category = "SESSION_GAP"


class InsufficientHistoryError(DataError):
    category = "INSUFFICIENT_HISTORY"


class StaleDataError(DataError):
    category = "STALE"


class FutureDataError(DataError):
    category = "FUTURE"


class FrozenFeedError(DataError):
    category = "FROZEN_FEED"


class EmptyResponseError(DataError):
    category = "EMPTY"


class DemoGuardError(RuntimeError):
    category = "DEMO_GUARD"


class CatalogueError(ValueError):
    category = "CATALOGUE"


# --------------------------------------------------------------------------
# Data classes
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Candle:
    ts: int                      # candle OPEN time, UTC epoch seconds
    open: float
    high: float
    low: float
    close: float
    to_ts: Optional[int] = None  # candle end time if the API supplied one


@dataclass(frozen=True)
class Gap:
    after_ts: int
    resume_ts: int
    missing_minutes: int


@dataclass(frozen=True)
class Snapshot:
    ts: int
    open: float
    high: float
    low: float
    close: float
    ema20: float
    ema50: float
    rsi14: float
    adx_hist: tuple              # last 4 ADX values, oldest first
    plus_di: float
    minus_di: float
    ema20_prev: float = NAN       # EMA20 EMA_SLOPE_LOOKBACK candles ago
    ema50_prev: float = NAN
    atr14: float = NAN
    chop_crosses: int = 0         # closes changing side of EMA20 in the last CHOP_LOOKBACK candles
    prev1: Optional[tuple] = None  # (open, high, low, close) of the candle before this one
    prev2: Optional[tuple] = None  # ... and the one before that


@dataclass(frozen=True)
class Decision:
    direction: Optional[str]     # "CALL" / "PUT" / None
    reason: str                  # "SIGNAL" or the first failed condition
    pattern: str = ""            # which rejection pattern(s) fired, e.g. "HAMMER+ENGULFING"


@dataclass(frozen=True)
class Signal:
    pair: str
    candle_open_utc: str
    candle_close_utc: str
    direction: str
    close_price: float
    ema20: float
    ema50: float
    rsi14: float
    adx14: float
    plus_di: float
    minus_di: float
    sim_entry_utc: str
    sim_expiry_utc: str
    stake_usd: float
    payout_rate: float
    price_at_signal: Optional[float] = None   # latest price of the forming candle when the signal was seen
    signal_delay_s: Optional[float] = None    # seconds after the signal candle closed
    adx_above_preferred_25: bool = False
    pattern: str = ""
    note: str = "DRY_SIGNAL_ONLY_NO_ORDER"


@dataclass
class PairState:
    last_ts: Optional[int] = None
    active_until: float = 0.0
    emitted: set = field(default_factory=set)


@dataclass
class CycleResult:
    status: str                  # SIGNAL / NO_SIGNAL / DUPLICATE_SUPPRESSED / ACTIVE_SIGNAL_BLOCK
    reason: str
    signal: Optional[Signal]
    info: dict


# --------------------------------------------------------------------------
# Timestamp handling
# --------------------------------------------------------------------------
_NUMERIC_RE = re.compile(r"^[+-]?\d+(\.\d+)?$")
_MIN_EPOCH = 946684800      # 2000-01-01
_MAX_EPOCH = 4102444800     # 2100-01-01


def epoch_seconds(value: Any) -> float:
    """Convert an explicit timestamp to UTC epoch seconds, or raise.

    Accepts epoch seconds / ms / us / ns (magnitude identifies the unit),
    aware datetimes, and ISO-8601 strings with an explicit offset. Rejects
    None, bool, NaN, naive datetimes/strings and anything outside 2000-2100,
    which is what stops small integers (IDs) becoming 1970 dates.
    """
    if value is None or isinstance(value, bool):
        raise MalformedDataError("Null/boolean is not a valid candle timestamp")
    if isinstance(value, str):
        text = value.strip()
        if _NUMERIC_RE.match(text):
            value = float(text)
        else:
            try:
                dt = _dt.datetime.fromisoformat(text)
            except ValueError as exc:
                raise MalformedDataError(f"Unparseable timestamp string: {value!r}") from exc
            value = dt
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            raise MalformedDataError(f"Ambiguous timezone-naive timestamp rejected: {value!r}")
        seconds = value.timestamp()
    elif isinstance(value, (int, float)):
        x = float(value)
        if not math.isfinite(x):
            raise MalformedDataError("Timestamp is not finite")
        magnitude = abs(x)
        if magnitude >= 1e17:
            x /= 1e9
        elif magnitude >= 1e14:
            x /= 1e6
        elif magnitude >= 1e11:
            x /= 1e3
        seconds = x
    else:
        raise MalformedDataError(f"Unsupported timestamp type: {type(value).__name__}")
    if not _MIN_EPOCH <= seconds <= _MAX_EPOCH:
        raise MalformedDataError(f"Timestamp outside supported 2000-2100 range: {value!r}")
    return float(seconds)


def iso_utc(ts: float) -> str:
    return _dt.datetime.fromtimestamp(ts, tz=_dt.timezone.utc).isoformat()


# --------------------------------------------------------------------------
# Candle normalisation and integrity
# --------------------------------------------------------------------------
OPEN_TIME_FIELDS = ("from_time", "from", "from_", "open_time", "time", "t")
END_TIME_FIELDS = ("to_time", "to")
OPEN_FIELDS = ("open", "o")
HIGH_FIELDS = ("high", "max", "h")
LOW_FIELDS = ("low", "min", "l")
CLOSE_FIELDS = ("close", "c")


def record_mapping(item: Any) -> dict:
    if isinstance(item, Mapping):
        return dict(item)
    for name in ("model_dump", "dict", "_asdict"):
        method = getattr(item, name, None)
        if callable(method):
            result = method()
            if isinstance(result, Mapping):
                return dict(result)
    if hasattr(item, "__dict__"):
        return dict(vars(item))
    raise MalformedDataError(f"Unsupported candle record type: {type(item).__name__}")


def _pick(rec: Mapping, names: Iterable[str], label: str, convert: Callable[[Any], float]) -> Optional[float]:
    """Return the single agreed value among alias fields, or None if absent."""
    values = []
    for name in names:
        if name in rec and rec[name] is not None:
            values.append((name, convert(rec[name])))
    if not values:
        return None
    first = values[0][1]
    for name, val in values[1:]:
        if val != first:
            raise MalformedDataError(f"Ambiguous {label}: fields {[n for n, _ in values]} disagree")
    return first


def _to_price(value: Any) -> float:
    if isinstance(value, bool) or value is None:
        raise MalformedDataError("Null/boolean price")
    try:
        x = float(value)
    except (TypeError, ValueError) as exc:
        raise MalformedDataError(f"Non-numeric price: {value!r}") from exc
    if not math.isfinite(x):
        raise MalformedDataError("Non-finite price")
    return x


def _candle_from_record(rec: Mapping, index: int) -> Candle:
    ts = _pick(rec, OPEN_TIME_FIELDS, "candle open timestamp", epoch_seconds)
    if ts is None:
        raise MalformedDataError(
            "Missing explicit candle timestamp (expected from_time/from/from_/open_time/time/t). "
            "Candle IDs are never interpreted as timestamps."
        )
    end = _pick(rec, END_TIME_FIELDS, "candle end timestamp", epoch_seconds)
    prices = {}
    for label, names in (("open", OPEN_FIELDS), ("high", HIGH_FIELDS),
                         ("low", LOW_FIELDS), ("close", CLOSE_FIELDS)):
        value = _pick(rec, names, f"{label} price", _to_price)
        if value is None:
            raise MalformedDataError(f"Candle #{index} missing required field: {label}")
        prices[label] = value
    o, h, l, c = prices["open"], prices["high"], prices["low"], prices["close"]
    if min(o, h, l, c) <= 0:
        raise MalformedDataError(f"Candle #{index}: OHLC prices must be positive")
    if l > min(o, c) or h < max(o, c) or l > h:
        raise MalformedDataError(f"Candle #{index}: inconsistent OHLC (o={o} h={h} l={l} c={c})")
    if ts != int(ts):
        raise MalformedDataError(f"Candle #{index}: timestamp {ts} is not whole seconds")
    ts_i = int(ts)
    if ts_i % TIMEFRAME_SECONDS != 0:
        raise MalformedDataError(f"Candle #{index}: open time {ts_i} is not on a 60s boundary")
    end_i = None
    if end is not None:
        end_i = int(end)
        duration = end_i - ts_i
        if not 0 < duration <= TIMEFRAME_SECONDS:
            raise MalformedDataError(
                f"Candle #{index}: end-start duration {duration}s is not a valid M1 candle")
    return Candle(ts_i, o, h, l, c, end_i)


def normalize_candles(raw: Any) -> list:
    """Normalise a broker candle response to a strictly validated Candle list."""
    if inspect.isawaitable(raw):
        raise TypeError("Candle response is awaitable; await fetch_candles() first")
    if raw is None:
        raise EmptyResponseError("Candle response is None")
    if not isinstance(raw, (list, tuple)):
        raise MalformedDataError(f"Expected list/tuple of candles, got {type(raw).__name__}")
    if len(raw) == 0:
        raise EmptyResponseError("Empty candle response")
    candles = [_candle_from_record(record_mapping(item), i) for i, item in enumerate(raw)]
    stamps = [c.ts for c in candles]
    if len(set(stamps)) != len(stamps):
        raise MalformedDataError("Duplicate candle timestamps detected")
    if any(b <= a for a, b in zip(stamps, stamps[1:])):
        raise MalformedDataError("Candle timestamps are not strictly chronological")
    return candles


def split_runs(candles: list) -> tuple:
    """Split into contiguous M1 runs. Returns (runs, gaps)."""
    runs, gaps = [], []
    current = [candles[0]]
    for prev, cur in zip(candles, candles[1:]):
        delta = cur.ts - prev.ts
        if delta == TIMEFRAME_SECONDS:
            current.append(cur)
        else:
            gaps.append(Gap(prev.ts, cur.ts, delta // TIMEFRAME_SECONDS - 1))
            runs.append(current)
            current = [cur]
    runs.append(current)
    return runs, gaps


def closed_candles(candles: list, now: float) -> list:
    """Candles whose 60s interval has fully elapsed (time-based, not positional)."""
    return [c for c in candles if c.ts + TIMEFRAME_SECONDS + CLOSE_MARGIN_SECONDS <= now]


def check_not_future(candles: list, now: float) -> None:
    ahead = candles[-1].ts - now
    if ahead > FUTURE_TOLERANCE_SECONDS:
        raise FutureDataError(f"Latest candle open time is in the future by {ahead:.1f}s")


def check_fresh(closed: list, now: float) -> float:
    if not closed:
        raise StaleDataError("No closed candle available (only a forming candle, or none)")
    lag = now - (closed[-1].ts + TIMEFRAME_SECONDS)
    if lag > MAX_CLOSE_LAG_SECONDS:
        raise StaleDataError(
            f"Latest closed candle is stale: closed {lag:.1f}s ago (maximum {MAX_CLOSE_LAG_SECONDS:.0f}s)")
    return lag


def check_not_frozen(run: list) -> None:
    tail = run[-FROZEN_TAIL:]
    if len(tail) == FROZEN_TAIL and all(
            c.open == c.high == c.low == c.close == tail[0].close for c in tail):
        raise FrozenFeedError(f"Last {FROZEN_TAIL} candles are identical flat prices (frozen feed)")


# --------------------------------------------------------------------------
# Catalogue resolution
# --------------------------------------------------------------------------
NAME_KEYS = ("name", "ticker", "symbol", "active_name", "instrument_name")
ID_KEYS = ("active_id", "activeId", "instrument_id", "instrumentId", "id")
OPEN_FLAG_KEYS = ("is_open", "open", "market_open", "enabled")


def _norm_name(text: str) -> str:
    t = text.strip().lower()
    if t.startswith("front."):
        t = t[len("front."):]
    return re.sub(r"[^a-z0-9]", "", t)


def _as_mapping(node: Any) -> Optional[dict]:
    if isinstance(node, Mapping):
        return dict(node)
    if isinstance(node, (str, bytes, int, float, bool, list, tuple)) or node is None:
        return None
    try:
        return record_mapping(node)
    except Exception:
        return None


def _walk(node: Any, parent_key: Optional[str] = None, depth: int = 0):
    if depth > 8:
        return
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from _walk(child, None, depth + 1)
        return
    mapping = _as_mapping(node)
    if mapping is None:
        return
    yield parent_key, mapping
    for key, value in mapping.items():
        if isinstance(value, (list, tuple)) or _as_mapping(value) is not None:
            yield from _walk(value, str(key), depth + 1)


def resolve_otc_instrument(catalogue: Any, pair: str) -> dict:
    """Resolve an EXACT OTC symbol in the catalogue. Never guesses.

    Handles: dict keyed by active ID -> info dict (documented myiq shape),
    list of dicts, wrapper dicts, and pydantic-like objects.
    Raises CatalogueError when missing, ambiguous, or reported closed.
    """
    if catalogue is None or (hasattr(catalogue, "__len__") and len(catalogue) == 0):
        raise CatalogueError("Catalogue is empty")
    target = _norm_name(pair)
    if not target.endswith("otc"):
        raise CatalogueError(f"{pair} is not an OTC symbol")
    found: dict = {}
    for parent_key, mapping in _walk(catalogue):
        names = [mapping[k] for k in NAME_KEYS if isinstance(mapping.get(k), str)]
        if any(_norm_name(n) == target for n in names):
            explicit = next((mapping[k] for k in ID_KEYS
                             if mapping.get(k) is not None
                             and not isinstance(mapping[k], (bool, dict, list, tuple))), None)
            keyed = parent_key if (parent_key is not None and str(parent_key).isdigit()) else None
            if explicit is not None and keyed is not None and str(explicit) != str(keyed):
                raise CatalogueError(f"Ambiguous catalogue entry for {pair}: id field {explicit} vs key {keyed}")
            ident = explicit if explicit is not None else keyed
            if ident is not None:
                found[str(ident)] = mapping
        # name -> id style:  {"EURUSD-OTC": 76}
        for key, value in mapping.items():
            if (_norm_name(str(key)) == target and not isinstance(value, (bool, dict, list, tuple))
                    and str(value).isdigit()):
                found.setdefault(str(value), {})
    if not found:
        raise CatalogueError(f"{pair} not found in current catalogue (instrument may be unavailable)")
    if len(found) != 1:
        raise CatalogueError(f"Ambiguous catalogue IDs for {pair}: {sorted(found)}")
    ident, entry = next(iter(found.items()))
    try:
        active_id = int(ident)
    except ValueError as exc:
        raise CatalogueError(f"Non-numeric active ID for {pair}: {ident!r}") from exc
    if active_id <= 0:
        raise CatalogueError(f"Invalid active ID for {pair}: {active_id}")
    open_status = None
    for key in OPEN_FLAG_KEYS:
        if isinstance(entry.get(key), bool):
            open_status = entry[key]
            break
    if entry.get("suspended") is True:
        open_status = False
    if open_status is False:
        raise CatalogueError(f"{pair} (id {active_id}) is reported closed/suspended in the catalogue")
    return {"pair": pair, "active_id": active_id, "open_status": open_status,
            "entry_keys": sorted(str(k) for k in entry)}


def resolve_otc_active_id(catalogue: Any, pair: str) -> int:
    return resolve_otc_instrument(catalogue, pair)["active_id"]


def describe_otc_catalogue(catalogue: Any, pair: str, max_items: int = 80) -> dict:
    """Diagnostics for a failed/odd lookup: which OTC-like instruments exist, and why the
    target may be missing. Names/flags only (no credentials, nothing personal)."""
    target = _norm_name(pair)
    base = target[:-3] if target.endswith("otc") else target
    hist = HISTORICAL_OTC_IDS.get(pair)
    otc_like, related, target_entries, hist_entry = [], [], [], None
    seen = set()
    for parent_key, mapping in _walk(catalogue):
        names = [mapping[k] for k in NAME_KEYS if isinstance(mapping.get(k), str)]
        if not names:
            continue
        norm = _norm_name(names[0])
        ident = next((mapping[k] for k in ID_KEYS if mapping.get(k) is not None), None)
        if ident is None and parent_key is not None and str(parent_key).isdigit():
            ident = parent_key
        flags = {k: mapping.get(k) for k in ("is_open", "market_open", "enabled", "suspended")
                 if isinstance(mapping.get(k), bool)}
        row = {"id": str(ident) if ident is not None else None, "ticker": names[0], **flags}
        sig = (row["id"], row["ticker"])
        if sig in seen:
            continue
        seen.add(sig)
        if norm.endswith("otc"):
            otc_like.append(row)
        if base and base in norm and not norm.endswith("otc"):
            related.append(row)
        if any(_norm_name(n) == target for n in names):
            schedule = mapping.get("schedule")
            target_entries.append({**row, "schedule_preview": json.dumps(schedule, default=str)[:300]
                                   if schedule is not None else None})
        if hist is not None and row["id"] == str(hist):
            hist_entry = row
    return {"pair": pair, "otc_like_count": len(otc_like), "otc_like": otc_like[:max_items],
            "non_otc_same_base": related[:10], "target_entries": target_entries,
            "historical_id": hist, "historical_id_entry": hist_entry}


def discover_otc_forex(catalogue: Any) -> tuple:
    """Find every OTC forex pair in the catalogue. Returns (open_pairs, skipped).

    open_pairs: list of {"pair": "EURUSD_OTC", "active_id": int}, sorted by pair.
    skipped:    {pair_or_name: reason} for closed/suspended/ambiguous entries.
    Forex = two known currency codes + OTC. Stocks, crypto, metals etc. are ignored.
    """
    found: dict = {}      # pair -> {id -> entry}
    for parent_key, mapping in _walk(catalogue):
        names = [mapping[k] for k in NAME_KEYS if isinstance(mapping.get(k), str)]
        if not names:
            continue
        norm = _norm_name(names[0])
        if not norm.endswith("otc") or len(norm) != 9:
            continue
        base = norm[:6].upper()
        if base[:3] not in FOREX_CURRENCIES or base[3:] not in FOREX_CURRENCIES or base[:3] == base[3:]:
            continue
        ident = next((mapping[k] for k in ID_KEYS
                      if mapping.get(k) is not None and not isinstance(mapping[k], (bool, dict, list, tuple))), None)
        keyed = parent_key if (parent_key is not None and str(parent_key).isdigit()) else None
        if ident is not None and keyed is not None and str(ident) != str(keyed):
            found.setdefault(base + "_OTC", {})["CONFLICT"] = mapping
            continue
        ident = ident if ident is not None else keyed
        if ident is None or not str(ident).isdigit() or int(ident) <= 0:
            continue
        found.setdefault(base + "_OTC", {})[str(int(ident))] = mapping
    open_pairs, skipped = [], {}
    for pair, ids in sorted(found.items()):
        if "CONFLICT" in ids or len(ids) != 1:
            skipped[pair] = "ambiguous catalogue entry"
            continue
        ident, entry = next(iter(ids.items()))
        status = None
        for key in OPEN_FLAG_KEYS:
            if isinstance(entry.get(key), bool):
                status = entry[key]
                break
        if entry.get("suspended") is True:
            status = False
        if status is False:
            skipped[pair] = "closed/suspended"
            continue
        open_pairs.append({"pair": pair, "active_id": int(ident)})
    return open_pairs, skipped


# --------------------------------------------------------------------------
# Indicators (Wilder / standard definitions, pure Python, causal)
# --------------------------------------------------------------------------
def ema(values: list, period: int) -> list:
    """EMA seeded with the SMA of the first `period` values (first value at index period-1)."""
    out = [NAN] * len(values)
    if len(values) < period:
        return out
    prev = sum(values[:period]) / period
    out[period - 1] = prev
    k = 2.0 / (period + 1)
    for i in range(period, len(values)):
        prev = values[i] * k + prev * (1.0 - k)
        out[i] = prev
    return out


def _rsi_value(avg_gain: float, avg_loss: float) -> float:
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    return 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)


def rsi(close: list, period: int = 14) -> list:
    """Wilder RSI. First value at index `period`."""
    n = len(close)
    out = [NAN] * n
    if n <= period:
        return out
    avg_gain = sum(max(close[i] - close[i - 1], 0.0) for i in range(1, period + 1)) / period
    avg_loss = sum(max(close[i - 1] - close[i], 0.0) for i in range(1, period + 1)) / period
    out[period] = _rsi_value(avg_gain, avg_loss)
    for i in range(period + 1, n):
        change = close[i] - close[i - 1]
        avg_gain = (avg_gain * (period - 1) + max(change, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-change, 0.0)) / period
        out[i] = _rsi_value(avg_gain, avg_loss)
    return out


def adx_di(high: list, low: list, close: list, period: int = 14) -> tuple:
    """Wilder ADX with +DI/-DI. Returns (plus_di, minus_di, adx).

    +DI/-DI first value at index `period`; ADX first value at index 2*period-1.
    """
    n = len(close)
    pdi, mdi, adx = [NAN] * n, [NAN] * n, [NAN] * n
    if n < 2 * period:
        return pdi, mdi, adx
    tr = [0.0] * n
    pdm = [0.0] * n
    mdm = [0.0] * n
    for i in range(1, n):
        up = high[i] - high[i - 1]
        down = low[i - 1] - low[i]
        pdm[i] = up if (up > down and up > 0) else 0.0
        mdm[i] = down if (down > up and down > 0) else 0.0
        tr[i] = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    s_tr = sum(tr[1:period + 1])
    s_p = sum(pdm[1:period + 1])
    s_m = sum(mdm[1:period + 1])
    dx = [NAN] * n
    for i in range(period, n):
        if i > period:
            s_tr = s_tr - s_tr / period + tr[i]
            s_p = s_p - s_p / period + pdm[i]
            s_m = s_m - s_m / period + mdm[i]
        if s_tr > 0:
            pdi[i] = 100.0 * s_p / s_tr
            mdi[i] = 100.0 * s_m / s_tr
            total = pdi[i] + mdi[i]
            dx[i] = 100.0 * abs(pdi[i] - mdi[i]) / total if total > 0 else 0.0
    seed = dx[period:2 * period]
    if all(not math.isnan(v) for v in seed):
        adx[2 * period - 1] = sum(seed) / period
        for i in range(2 * period, n):
            if math.isnan(dx[i]) or math.isnan(adx[i - 1]):
                adx[i] = NAN
            else:
                adx[i] = (adx[i - 1] * (period - 1) + dx[i]) / period
    return pdi, mdi, adx


def atr(high: list, low: list, close: list, period: int = 14) -> list:
    """Wilder ATR. First value at index `period`."""
    n = len(close)
    out = [NAN] * n
    if n <= period:
        return out
    tr = [0.0] * n
    for i in range(1, n):
        tr[i] = max(high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    prev = sum(tr[1:period + 1]) / period
    out[period] = prev
    for i in range(period + 1, n):
        prev = (prev * (period - 1) + tr[i]) / period
        out[i] = prev
    return out


def ema20_crosses(candles: list, ema20: list, i: int, lookback: int = CHOP_LOOKBACK) -> int:
    """How many times the close switched side of EMA20 within the last `lookback` candles."""
    sides = []
    for k in range(i - lookback + 1, i + 1):
        if k < 0 or math.isnan(ema20[k]):
            continue
        diff = candles[k].close - ema20[k]
        if diff != 0:
            sides.append(1 if diff > 0 else -1)
    return sum(1 for a, b in zip(sides, sides[1:]) if a != b)


def compute_indicators(candles: list) -> dict:
    close = [c.close for c in candles]
    high = [c.high for c in candles]
    low = [c.low for c in candles]
    pdi, mdi, adx = adx_di(high, low, close, 14)
    return {"ema20": ema(close, 20), "ema50": ema(close, 50), "rsi14": rsi(close, 14),
            "plus_di": pdi, "minus_di": mdi, "adx14": adx, "atr14": atr(high, low, close, 14)}


# --------------------------------------------------------------------------
# Strategy
# --------------------------------------------------------------------------
def rejection_candle(row: Any, direction: str) -> bool:
    """Hammer-shape rejection candle. row: mapping with open/high/low/close.

    CALL needs a hammer (long lower wick); PUT needs an inverted hammer (long upper wick).
    Shape rules: small body, long dominant wick, little or no opposite wick.
    """
    o, h, l, c = (float(row[k]) for k in ("open", "high", "low", "close"))
    span = h - l
    if span <= 0:
        return False
    body = abs(c - o)
    lower = min(o, c) - l
    upper = h - max(o, c)
    if direction == "CALL":
        long_wick, other_wick = lower, upper
        direction_ok = c > o
    elif direction == "PUT":
        long_wick, other_wick = upper, lower
        direction_ok = c < o
    else:
        return False
    if REJ_REQUIRE_CLOSE_DIRECTION and not direction_ok:
        return False
    return (body <= span * REJ_MAX_BODY_FRAC
            and long_wick >= body * REJ_WICK_BODY_MULT
            and long_wick >= span * REJ_MIN_WICK_RANGE_FRAC
            and other_wick <= span * REJ_MAX_OPPOSITE_WICK_FRAC)


# Rejection-candle FAMILY (user, 2026-12-23: "any colour with the hammer shape, add engulfing, doji, etc.").
# Each pattern needs a few thresholds to be defined at all; they are the minimum textbook values and are
# NOT from the user's rules (see report). Dragonfly / gravestone doji are hammer shapes with ~zero body and are
# covered by HAMMER; a plain doji has no direction and is not a rejection of one side, so it is not included.
PATTERN_STRONG_BODY_FRAC = 0.5    # a "long" candle body is >= 50% of its range (piercing / star first candle)
PATTERN_STAR_BODY_FRAC = 0.3      # the small middle candle of a star has a body <= 30% of its range
PATTERN_TWEEZER_TOL_FRAC = 0.1    # tweezer extremes within 10% of the larger candle range
BULLISH_NAMES = {"HAMMER": "HAMMER", "ENGULFING": "BULLISH_ENGULFING", "PIERCING": "PIERCING_LINE",
                 "TWEEZER": "TWEEZER_BOTTOM", "STAR": "MORNING_STAR"}
BEARISH_NAMES = {"HAMMER": "INVERTED_HAMMER", "ENGULFING": "BEARISH_ENGULFING", "PIERCING": "DARK_CLOUD_COVER",
                 "TWEEZER": "TWEEZER_TOP", "STAR": "EVENING_STAR"}


def _mirror(c: tuple) -> tuple:
    """Flip a candle upside down so every bearish pattern can be tested as a bullish one."""
    o, h, l, cl = c
    return (-o, -l, -h, -cl)


def _bullish_keys(cur: tuple, p1: Optional[tuple], p2: Optional[tuple]) -> list:
    o, h, l, c = cur
    keys = []
    if rejection_candle({"open": o, "high": h, "low": l, "close": c}, "CALL"):
        keys.append("HAMMER")
    if p1 is not None:
        o1, h1, l1, c1 = p1
        prev_red, now_green = c1 < o1, c > o
        if prev_red and now_green:
            if o <= c1 and c >= o1 and (c - o) > (o1 - c1):
                keys.append("ENGULFING")
            if (h1 > l1 and (o1 - c1) >= PATTERN_STRONG_BODY_FRAC * (h1 - l1) and o <= c1
                    and (o1 + c1) / 2 < c < o1):
                keys.append("PIERCING")
            widest = max(h - l, h1 - l1)
            if widest > 0 and abs(l - l1) <= PATTERN_TWEEZER_TOL_FRAC * widest:
                keys.append("TWEEZER")
        if p2 is not None and now_green:
            o2, h2, l2, c2 = p2
            if (c2 < o2 and h2 > l2 and (o2 - c2) >= PATTERN_STRONG_BODY_FRAC * (h2 - l2)
                    and h1 > l1 and abs(c1 - o1) <= PATTERN_STAR_BODY_FRAC * (h1 - l1)
                    and c > (o2 + c2) / 2):
                keys.append("STAR")
    return keys


def rejection_patterns(direction: str, cur: tuple, p1: Optional[tuple] = None, p2: Optional[tuple] = None) -> list:
    """Names of every rejection pattern the newest candle completes for `direction` (empty = none)."""
    if direction == "CALL":
        return [BULLISH_NAMES[k] for k in _bullish_keys(cur, p1, p2)]
    if direction == "PUT":
        m1 = _mirror(p1) if p1 is not None else None
        m2 = _mirror(p2) if p2 is not None else None
        return [BEARISH_NAMES[k] for k in _bullish_keys(_mirror(cur), m1, m2)]
    return []


def decide(s: Snapshot) -> Decision:
    """Apply every mandatory condition; report the first one that fails."""
    needed = [s.ema20, s.ema50, s.rsi14, s.plus_di, s.minus_di, *s.adx_hist]
    if REQUIRE_EMA_POINTING or REQUIRE_TREND_STRENGTH:
        needed += [s.ema20_prev, s.ema50_prev, s.atr14]
    if REQUIRE_PULLBACK:
        needed.append(s.atr14)
    if len(s.adx_hist) != 4 or any(math.isnan(v) for v in needed):
        return Decision(None, "INSUFFICIENT_HISTORY")
    if s.ema20 == s.ema50:
        return Decision(None, "NO_TREND")
    up = s.ema20 > s.ema50
    direction = "CALL" if up else "PUT"
    if REQUIRE_EMA_POINTING:
        slopes_ok = (s.ema20 > s.ema20_prev and s.ema50 > s.ema50_prev) if up else \
            (s.ema20 < s.ema20_prev and s.ema50 < s.ema50_prev)
        if not slopes_ok:
            return Decision(None, "EMA_NOT_POINTING")
    if REQUIRE_TREND_STRENGTH and abs(s.ema20 - s.ema50) < TREND_GAP_ATR_MULT * s.atr14:
        return Decision(None, "TREND_TOO_WEAK")
    if s.adx_hist[-1] < ADX_MIN:
        return Decision(None, "ADX_BELOW_20")
    if REQUIRE_ADX_RISING:
        rises = sum(1 for a, b in zip(s.adx_hist, s.adx_hist[1:]) if b > a)
        if rises < ADX_RISE_MIN:
            return Decision(None, "ADX_NOT_RISING")
    if RSI_DEAD_ZONE > 0 and abs(s.rsi14 - 50.0) < RSI_DEAD_ZONE:
        return Decision(None, "RSI_NEAR_50")
    lo, hi = CALL_RSI if up else PUT_RSI
    if not lo <= s.rsi14 <= hi:
        return Decision(None, "RSI_OUT_OF_RANGE")
    di_ok = s.plus_di > s.minus_di if up else s.minus_di > s.plus_di
    if not di_ok:
        return Decision(None, "DI_DISAGREES")
    if REQUIRE_CHOP_FILTER and s.chop_crosses > CHOP_MAX_CROSSES:
        return Decision(None, "CHOPPY_EMA20")
    if REQUIRE_PULLBACK:
        reach = PULLBACK_ATR_MULT * s.atr14
        pulled_back = (s.low <= s.ema20 + reach and s.close >= s.ema20) if up else \
            (s.high >= s.ema20 - reach and s.close <= s.ema20)
        if not pulled_back:
            return Decision(None, "NO_PULLBACK")
    patterns = rejection_patterns(direction, (s.open, s.high, s.low, s.close), s.prev1, s.prev2)
    if not patterns:
        return Decision(None, "NO_REJECTION_CANDLE")
    return Decision(direction, "SIGNAL", "+".join(patterns))


def _ohlc(c: Candle) -> tuple:
    return (c.open, c.high, c.low, c.close)


def snapshot_at(candles: list, ind: dict, i: int) -> Snapshot:
    c = candles[i]
    hist = tuple(ind["adx14"][i - 3:i + 1]) if i >= 3 else tuple([NAN] * 4)
    k = i - EMA_SLOPE_LOOKBACK
    e20p = ind["ema20"][k] if k >= 0 else NAN
    e50p = ind["ema50"][k] if k >= 0 else NAN
    return Snapshot(c.ts, c.open, c.high, c.low, c.close,
                    ind["ema20"][i], ind["ema50"][i], ind["rsi14"][i],
                    hist, ind["plus_di"][i], ind["minus_di"][i],
                    e20p, e50p, ind["atr14"][i], ema20_crosses(candles, ind["ema20"], i),
                    _ohlc(candles[i - 1]) if i >= 1 else None, _ohlc(candles[i - 2]) if i >= 2 else None)


def evaluate(candles: list, ind: dict, i: int) -> tuple:
    """Decision for a signal on candle i. Returns (Decision, Snapshot used).

    Without follow-through the hammer IS candle i. With REQUIRE_FOLLOW_THROUGH the hammer is candle
    i-1 and candle i must confirm it (green and closing above the hammer's close for CALL; red and
    closing below it for PUT); entry is then at the open of candle i+1.
    """
    if not REQUIRE_FOLLOW_THROUGH:
        snap = snapshot_at(candles, ind, i)
        return decide(snap), snap
    snap = snapshot_at(candles, ind, i - 1)
    d = decide(snap)
    if d.direction is None:
        return d, snap
    hammer, c = candles[i - 1], candles[i]
    confirmed = (c.close > c.open and c.close > hammer.close) if d.direction == "CALL" else \
        (c.close < c.open and c.close < hammer.close)
    if not confirmed:
        return Decision(None, "NO_FOLLOW_THROUGH"), snap
    return d, snap


def make_signal(pair: str, candle: Candle, s: Snapshot, direction: str,
                price_at_signal: Optional[float] = None, delay_s: Optional[float] = None,
                pattern: str = "") -> Signal:
    close_ts = candle.ts + TIMEFRAME_SECONDS
    return Signal(
        pair=pair, candle_open_utc=iso_utc(candle.ts), candle_close_utc=iso_utc(close_ts),
        direction=direction, close_price=candle.close, ema20=s.ema20, ema50=s.ema50,
        rsi14=s.rsi14, adx14=s.adx_hist[-1], plus_di=s.plus_di, minus_di=s.minus_di,
        sim_entry_utc=iso_utc(close_ts), sim_expiry_utc=iso_utc(close_ts + EXPIRY_SECONDS),
        stake_usd=STAKE, payout_rate=PAYOUT, price_at_signal=price_at_signal,
        signal_delay_s=None if delay_s is None else round(delay_s, 1),
        adx_above_preferred_25=s.adx_hist[-1] > ADX_PREFERRED, pattern=pattern)


# --------------------------------------------------------------------------
# One polling cycle: raw response -> validated -> decision
# --------------------------------------------------------------------------
def process_cycle(raw: Any, now: float, pair: str, state: PairState,
                  min_history: int = MIN_CONTIGUOUS_CANDLES) -> CycleResult:
    """Validate data and evaluate ONLY the newest closed candle.

    Raises a DataError subclass for any data problem; in that case no signal
    can result. Never raises for a normal no-signal outcome.
    """
    candles = normalize_candles(raw)
    check_not_future(candles, now)
    closed = closed_candles(candles, now)
    forming = len(candles) - len(closed)
    lag = check_fresh(closed, now)
    runs, gaps = split_runs(closed)
    run = runs[-1]
    info = {"raw_count": len(candles), "closed_count": len(closed), "forming_dropped": forming,
            "run_length": len(run), "gap_count": len(gaps), "close_lag_s": round(lag, 1),
            "last_closed_open_utc": iso_utc(closed[-1].ts)}
    if len(run) < min_history:
        if gaps:
            g = gaps[-1]
            raise SessionGapError(
                f"Latest contiguous run is {len(run)} candles (< {min_history}); last gap "
                f"{g.missing_minutes} missing minute(s) between {iso_utc(g.after_ts)} and "
                f"{iso_utc(g.resume_ts)}. Cannot tell session gap from data loss; failing closed")
        raise InsufficientHistoryError(f"Only {len(run)} contiguous closed candles (< {min_history})")
    check_not_frozen(run)
    last = run[-1]
    if state.last_ts is not None:
        if last.ts < state.last_ts:
            raise MalformedDataError("Candle series moved backwards relative to last evaluated candle")
        if last.ts == state.last_ts:
            return CycleResult("DUPLICATE_SUPPRESSED", "SAME_CANDLE", None, info)
    ind = compute_indicators(run)
    decision, snap = evaluate(run, ind, len(run) - 1)
    state.last_ts = last.ts
    if decision.direction is None:
        return CycleResult("NO_SIGNAL", decision.reason, None, info)
    key = (pair, last.ts, decision.direction)
    if key in state.emitted:
        return CycleResult("DUPLICATE_SUPPRESSED", "SIGNAL_ALREADY_EMITTED", None, info)
    if last.ts + TIMEFRAME_SECONDS < state.active_until:
        return CycleResult("ACTIVE_SIGNAL_BLOCK", "SIGNAL_STILL_ACTIVE", None, info)
    state.emitted.add(key)
    state.active_until = last.ts + TIMEFRAME_SECONDS + EXPIRY_SECONDS
    nxt = next((c for c in candles if c.ts == last.ts + TIMEFRAME_SECONDS), None)
    price_now = nxt.close if nxt is not None else None
    sig = make_signal(pair, last, snap, decision.direction, price_now,
                      now - (last.ts + TIMEFRAME_SECONDS), decision.pattern)
    return CycleResult("SIGNAL", "SIGNAL", sig, info)


# --------------------------------------------------------------------------
# Offline simulation (proxy settlement - NOT broker settlement)
# --------------------------------------------------------------------------
def _outcome(direction: str, entry: float, exit_price: float) -> str:
    if exit_price == entry:
        return "TIE"
    won = exit_price > entry if direction == "CALL" else exit_price < entry
    return "WIN" if won else "LOSS"


def settle_proxy(signal_candle_ts: int, direction: str, future: list, horizon: Optional[int] = None) -> dict:
    """Candle-proxy result: entry = open of the candle after the signal candle,
    exit = close of the candle `horizon` candles later (default: the configured expiry)."""
    n = horizon or EXPIRY_CANDLES
    if len(future) < n:
        raise DataError(f"Insufficient future candles for {n}-candle proxy expiry")
    for k in range(n):
        if future[k].ts != signal_candle_ts + TIMEFRAME_SECONDS * (k + 1):
            raise DataError("Future candles are not contiguous with the signal candle")
    entry = future[0].open
    exit_price = future[n - 1].close
    outcome = _outcome(direction, entry, exit_price)
    pnl = 0.0 if outcome == "TIE" else (STAKE * PAYOUT if outcome == "WIN" else -STAKE)
    return {"signal_candle_open_utc": iso_utc(signal_candle_ts), "direction": direction,
            "entry_proxy_open": entry, "expiry_proxy_close": exit_price,
            "stake_usd": STAKE, "payout_rate": PAYOUT, "outcome_proxy": outcome,
            "net_pnl_proxy_usd": round(pnl, 2),
            "settlement_type": "SIMULATED_CANDLE_PROXY_NOT_BROKER_SETTLEMENT"}


def run_backtest(candles: list, pair: str = "OFFLINE", min_history: int = MIN_CONTIGUOUS_CANDLES) -> list:
    """Replay the same decision rules causally over contiguous runs."""
    runs, _ = split_runs(candles)
    records = []
    for run in runs:
        if len(run) < min_history + EXPIRY_CANDLES:
            continue
        ind = compute_indicators(run)
        active_until = 0.0
        for i in range(min_history - 1, len(run) - EXPIRY_CANDLES):
            decision, _ = evaluate(run, ind, i)
            if decision.direction is None:
                continue
            c = run[i]
            if c.ts + TIMEFRAME_SECONDS < active_until:
                continue
            active_until = c.ts + TIMEFRAME_SECONDS + EXPIRY_SECONDS
            records.append(settle_proxy(c.ts, decision.direction, run[i + 1:i + 1 + EXPIRY_CANDLES]))
    return records


def wilson_interval(wins: int, n: int, z: float = 1.96) -> tuple:
    if n == 0:
        return (0.0, 1.0)
    p = wins / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return (max(0.0, centre - half), min(1.0, centre + half))


def summarize_records(records: list) -> dict:
    wins = sum(1 for r in records if r["outcome_proxy"] == "WIN")
    losses = sum(1 for r in records if r["outcome_proxy"] == "LOSS")
    ties = sum(1 for r in records if r["outcome_proxy"] == "TIE")
    decided = wins + losses
    lo, hi = wilson_interval(wins, decided)
    return {"trades": len(records), "wins": wins, "losses": losses, "ties": ties,
            "win_rate_ex_ties": (wins / decided) if decided else None,
            "wilson95_low": lo, "wilson95_high": hi,
            "break_even_win_rate": BREAK_EVEN_WIN_RATE,
            "net_pnl_proxy_usd": round(sum(r["net_pnl_proxy_usd"] for r in records), 2),
            "warning": "Proxy results only; small samples prove nothing about profitability."}


def write_csv(path: Path, records: list, fields: Optional[list] = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = fields or (list(records[0]) if records else ["empty"])
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=cols)
        writer.writeheader()
        writer.writerows(records)


def read_candle_csv(path: Path) -> list:
    with path.open("r", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


# --------------------------------------------------------------------------
# Replay over recorded candles (many pairs, many hours, no waiting)
# --------------------------------------------------------------------------
def replay_pairs(candles_by_pair: dict, min_history: int = MIN_CONTIGUOUS_CANDLES) -> dict:
    """Run the exact live rules over recorded candles, candle by candle, causally.

    Every candle after warm-up is one evaluation. Signals respect the one-active-signal gate and are
    scored at every horizon in SETTLE_HORIZONS with the candle-proxy method (no broker prices).
    """
    horizon = max(max(SETTLE_HORIZONS), EXPIRY_CANDLES)
    funnel: dict = {}
    records: list = []
    per_pair: dict = {}
    evaluated = blocked = 0
    for pair, candles in sorted(candles_by_pair.items()):
        runs, gaps = split_runs(candles)
        st = {"candles": len(candles), "gaps": len(gaps), "usable_runs": 0, "evaluated": 0, "signals": 0}
        for run in runs:
            if len(run) < min_history + horizon:
                continue
            st["usable_runs"] += 1
            ind = compute_indicators(run)
            active_until = 0.0
            for i in range(min_history - 1, len(run) - horizon):
                decision, _ = evaluate(run, ind, i)
                evaluated += 1
                st["evaluated"] += 1
                funnel[decision.reason] = funnel.get(decision.reason, 0) + 1
                if decision.direction is None:
                    continue
                c = run[i]
                if c.ts + TIMEFRAME_SECONDS < active_until:
                    blocked += 1
                    continue
                active_until = c.ts + TIMEFRAME_SECONDS + EXPIRY_SECONDS
                records.append(forward_record(pair, c.ts, decision.direction,
                                              run[i + 1:i + 1 + horizon], None, None))
                st["signals"] += 1
        per_pair[pair] = st
    records.sort(key=lambda r: (r["signal_candle_open_utc"], r["pair"]))
    half = len(records) // 2
    return {"pairs": len(per_pair), "evaluations": evaluated, "signals": len(records),
            "blocked_by_active_signal": blocked,
            "signals_per_1000_evaluations": round(1000.0 * len(records) / evaluated, 2) if evaluated else None,
            "rule_funnel_first_failed_rule": dict(sorted(funnel.items(), key=lambda kv: -kv[1])),
            "primary_expiry_minutes": EXPIRY_CANDLES,
            "primary": summarize_records(records),
            "by_horizon": horizon_summary(records),
            "first_half_by_time": summarize_records(records[:half]),
            "second_half_by_time": summarize_records(records[half:]),
            "by_direction": {d: summarize_records([r for r in records if r["direction"] == d])
                             for d in ("CALL", "PUT")},
            "per_pair": per_pair,
            "warning": "Candle-proxy results on recent history; small samples and rule tuning on the same data "
                       "overstate performance. Judge a rule set only on data it was not tuned on.",
            "_records": records}


CANDLE_CSV_FIELDS = ["pair", "from_time", "open", "high", "low", "close"]


def write_candle_csv(path: Path, candles_by_pair: dict) -> None:
    rows = [{"pair": pair, "from_time": c.ts, "open": c.open, "high": c.high, "low": c.low, "close": c.close}
            for pair, candles in sorted(candles_by_pair.items()) for c in candles]
    write_csv(path, rows, CANDLE_CSV_FIELDS)


def group_candle_rows(rows: list, default_pair: str) -> tuple:
    """Group raw CSV rows by their `pair` column (or one default pair). Returns (by_pair, skipped)."""
    grouped: dict = {}
    for row in rows:
        grouped.setdefault((row.get("pair") or default_pair), []).append(row)
    by_pair, skipped = {}, {}
    for pair, items in grouped.items():
        try:
            by_pair[pair] = normalize_candles(items)
        except DataError as exc:
            skipped[pair] = f"{exc.category}: {exc}"
    return by_pair, skipped


# --------------------------------------------------------------------------
# Broker access: allow-list read-only facade
# --------------------------------------------------------------------------
class ReadOnlyIQ:
    """Exposes ONLY start / close / catalogue / fetch_candles of a myiq client.

    Every other attribute (including any order method the library may have)
    raises AttributeError.
    """
    __slots__ = ("_c",)

    def __init__(self, client: Any):
        object.__setattr__(self, "_c", client)

    def __getattr__(self, name: str):
        raise AttributeError(f"ReadOnlyIQ does not expose {name!r} (read-only DRY program)")

    def __setattr__(self, name: str, value: Any):
        raise AttributeError("ReadOnlyIQ is immutable")

    async def start(self):
        return await _await(self._c.start(), CONNECT_TIMEOUT, "start()")

    async def close(self):
        closer = getattr(self._c, "close", None)
        if callable(closer):
            result = closer()
            if inspect.isawaitable(result):
                await asyncio.wait_for(result, timeout=CLOSE_TIMEOUT)

    async def catalogue(self, kind: str):
        """Fetch the active-instrument catalogue (documented myiq helpers, tried in order)."""
        errors = []
        try:
            import myiq  # type: ignore
            helper = getattr(myiq, "get_all_actives_status", None)
        except Exception as exc:  # myiq missing/import failure
            helper = None
            errors.append(f"import myiq: {type(exc).__name__}")
        if callable(helper):
            try:
                result = await _await(helper(self._c, instrument_type=kind), CONNECT_TIMEOUT,
                                      "get_all_actives_status()")
                LOG.info("CATALOGUE_SOURCE get_all_actives_status(instrument_type=%r)", kind)
                return result
            except Exception as exc:
                errors.append(f"get_all_actives_status: {type(exc).__name__}")
        method = getattr(self._c, "get_actives", None)
        if callable(method):
            try:
                result = await _await(method(kind), CONNECT_TIMEOUT, "get_actives()")
                LOG.info("CATALOGUE_SOURCE get_actives(%r)", kind)
                return result
            except Exception as exc:
                errors.append(f"get_actives: {type(exc).__name__}")
        raise CatalogueError("No catalogue method succeeded: " + "; ".join(errors or ["none available"]))

    async def account_overview(self) -> dict:
        """Read-only shape of the account: which balance TYPES exist and which fields/flags the
        library exposes. Never returns balance amounts or ids, and never switches balance."""
        c = self._c
        raw = await _await(c.get_balances(), CONNECT_TIMEOUT, "get_balances()")
        balances = []
        for b in list(raw):
            try:
                fields = record_mapping(b)
            except Exception:
                fields = {}
            balances.append({
                "type": getattr(b, "type", fields.get("type")),
                "field_names": sorted(str(k) for k in fields),
                "bool_flags": {str(k): v for k, v in fields.items() if isinstance(v, bool)}})
        attrs = sorted(n for n in dir(c) if "balance" in n.lower() and not n.startswith("__"))
        return {"balance_count": len(balances), "balances": balances,
                "client_members_mentioning_balance": [
                    {"name": n, "is_method": callable(getattr(c, n, None))} for n in attrs]}

    async def fetch_candles(self, active_id: int, total: int):
        return await _await(
            self._c.fetch_candles(active_id=active_id, duration=TIMEFRAME_SECONDS, total=total),
            CANDLE_TIMEOUT, "fetch_candles()")


_EVENT_DROP_KEYS = re.compile(r"(balance|user|ssid|token|email|password|session|cookie)", re.I)


def redact_event(obj: Any, depth: int = 0) -> Any:
    """Copy of a broker event with anything account-identifying removed (logs may be public)."""
    if depth > 6:
        return "<deep>"
    if isinstance(obj, Mapping):
        return {str(k): redact_event(v, depth + 1) for k, v in obj.items() if not _EVENT_DROP_KEYS.search(str(k))}
    if isinstance(obj, (list, tuple)):
        return [redact_event(v, depth + 1) for v in list(obj)[:20]]
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    try:
        return redact_event(record_mapping(obj), depth + 1)
    except Exception:
        return f"<{type(obj).__name__}>"


def _event_option_id(ev: Any) -> Optional[int]:
    """Broker option id carried by a captured (redacted) position/order event, if any."""
    msg = ev.get("msg") if isinstance(ev, Mapping) else None
    if not isinstance(msg, Mapping):
        return None
    oid = msg.get("external_id")
    if isinstance(oid, int) and not isinstance(oid, bool):
        return oid
    raw = msg.get("raw_event")
    if isinstance(raw, Mapping):
        for inner in raw.values():
            if isinstance(inner, Mapping) and isinstance(inner.get("option_id"), int):
                return inner["option_id"]
    return None


def order_facts_from_events(events: list, order_id: Any) -> dict:
    """What the broker itself recorded for one order: payout, entry/exit quotes, timing, close reason.

    Built from the live event shape (position-changed with msg.raw_event.binary_options_option_changed1).
    """
    facts: dict = {}
    for ev in events:
        msg = ev.get("msg") if isinstance(ev, Mapping) else None
        if not isinstance(msg, Mapping) or _event_option_id(ev) != order_id:
            continue
        raw_event = msg.get("raw_event")
        raw = next((v for v in raw_event.values() if isinstance(v, Mapping)), {}) if isinstance(raw_event, Mapping) else {}
        pp = raw.get("profit_percent")
        if isinstance(pp, (int, float)) and not isinstance(pp, bool):
            facts["payout_percent"] = pp - 100
        if raw.get("expiration_size") is not None:
            facts["expiration_seconds"] = raw["expiration_size"]
        facts["rollover_params_present"] = bool(facts.get("rollover_params_present")) or ("rollover_params" in raw)
        for src, dst in (("open_quote", "open_quote"), ("close_quote", "close_quote"),
                         ("close_reason", "close_reason"), ("open_time", "open_time_ms"),
                         ("close_time", "close_time_ms"), ("status", "status")):
            if msg.get(src) is not None:
                facts[dst] = msg[src]
    oq, cq = facts.get("open_quote"), facts.get("close_quote")
    if isinstance(oq, (int, float)) and isinstance(cq, (int, float)) and oq:
        facts["price_move_pct"] = round((cq - oq) / oq * 100.0, 4)
    return facts


_RESULT_WIN, _RESULT_LOSS, _RESULT_TIE = {"win", "won"}, {"loss", "loose", "lose", "lost"}, {"equal", "draw", "tie", "refund"}


def classify_demo_result(res: Any) -> dict:
    """Outcome of one demo order from the broker's result object.

    Live shape seen so far: {"status": "closed", "result": "win", "profit": 0.87, "pnl": 0.87, "order_id": ...}.
    The label is used when recognised; otherwise the sign of pnl/profit decides; otherwise UNKNOWN.
    """
    if not isinstance(res, Mapping):
        return {"outcome": "UNKNOWN", "pnl": None}
    label = str(res.get("result", "")).strip().lower()
    raw = res.get("pnl", res.get("profit"))
    pnl = float(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
    if label in _RESULT_WIN:
        outcome = "WIN"
    elif label in _RESULT_LOSS:
        outcome = "LOSS"
    elif label in _RESULT_TIE:
        outcome = "TIE"
    elif pnl is not None:
        outcome = "WIN" if pnl > 1e-9 else ("LOSS" if pnl < -1e-9 else "TIE")
    else:
        outcome = "UNKNOWN"
    return {"outcome": outcome, "pnl": pnl}


def summarize_demo_orders(results: list) -> dict:
    """Totals over the broker's own result objects (demo account). Not a candle proxy."""
    rows = [classify_demo_result(r) for r in results]
    wins = sum(1 for r in rows if r["outcome"] == "WIN")
    losses = sum(1 for r in rows if r["outcome"] == "LOSS")
    ties = sum(1 for r in rows if r["outcome"] == "TIE")
    lo, hi = wilson_interval(wins, wins + losses)
    win_pnls = [r["pnl"] for r in rows if r["outcome"] == "WIN" and r["pnl"] is not None]
    pnls = [r["pnl"] for r in rows if r["pnl"] is not None]
    return {"results": len(rows), "wins": wins, "losses": losses, "ties": ties,
            "unknown": sum(1 for r in rows if r["outcome"] == "UNKNOWN"),
            "win_rate_ex_ties": (wins / (wins + losses)) if wins + losses else None,
            "wilson95": [round(lo, 3), round(hi, 3)],
            "total_pnl_usd": round(sum(pnls), 2) if pnls else 0.0,
            "average_payout_on_wins": round(sum(win_pnls) / len(win_pnls) / STAKE, 3) if win_pnls else None,
            "note": "Broker-reported demo results; a handful of orders proves nothing about profitability."}


class DemoGateway(ReadOnlyIQ):
    """Read-only facade PLUS one guarded ability: send a demo order.

    Everything order-related in this program lives in this class. The guard is fail-closed.
    """
    __slots__ = ("practice_id", "orders_sent", "max_orders", "events", "option_ids", "halted", "open_orders")

    def __init__(self, client: Any, max_orders: int = 1):
        ReadOnlyIQ.__init__(self, client)
        cap = max(0, min(int(max_orders), DEMO_HARD_CAP_ORDERS))
        for key, value in (("practice_id", None), ("orders_sent", 0), ("max_orders", cap), ("events", []),
                           ("option_ids", set()), ("halted", None), ("open_orders", 0)):
            object.__setattr__(self, key, value)

    def __setattr__(self, name: str, value: Any):
        if name in ("practice_id", "orders_sent", "halted", "open_orders"):
            object.__setattr__(self, name, value)
        else:
            raise AttributeError(f"DemoGateway does not allow setting {name!r}")

    async def select_practice(self) -> dict:
        """Switch to the practice balance and PROVE it is active. Raises DemoGuardError otherwise."""
        c = self._c
        raw = await _await(c.get_balances(), CONNECT_TIMEOUT, "get_balances()")
        practice = [b for b in list(raw) if getattr(b, "type", None) == PRACTICE_BALANCE_TYPE]
        if len(practice) != 1:
            raise DemoGuardError(f"expected exactly one practice balance, found {len(practice)}")
        pid = getattr(practice[0], "id", None)
        if isinstance(pid, bool) or not isinstance(pid, int):
            raise DemoGuardError("practice balance id is not an integer")
        was_practice = getattr(c, "active_balance_id", None) == pid
        if not was_practice:
            await _await(c.change_balance(pid), CONNECT_TIMEOUT, "change_balance()")
        for _ in range(DEMO_SWITCH_POLLS):
            if getattr(c, "active_balance_id", None) == pid:
                break
            await asyncio.sleep(DEMO_SWITCH_POLL_INTERVAL)
        else:
            raise DemoGuardError("active balance did not become the practice balance; refusing to continue")
        self.practice_id = pid
        return {"practice_balance_found": True, "was_practice_before_switch": was_practice,
                "practice_verified_active": True}

    def verify_practice_active(self) -> None:
        pid = self.practice_id
        if pid is None:
            raise DemoGuardError("practice balance was never selected")
        if getattr(self._c, "active_balance_id", None) != pid:
            raise DemoGuardError("active balance is NOT the practice balance; order refused")

    def attach_event_capture(self) -> bool:
        add = getattr(getattr(self._c, "dispatcher", None), "add_listener", None)
        if not callable(add):
            return False
        for name in DEMO_EVENT_NAMES:
            add(name, self._on_event)
        return True

    def _on_event(self, msg: Any) -> None:
        event = redact_event(msg)
        if len(self.events) < 200:
            self.events.append(event)
        oid = _event_option_id(event)
        if oid is not None:
            self.option_ids.add(oid)
            # The broker's order record carries rollover settings (stake multiplier). If it ever reports
            # MORE options than we ordered, something re-opened trades: stop ordering immediately.
            if len(self.option_ids) > self.orders_sent and self.halted is None:
                self.halted = (f"broker reported {len(self.option_ids)} options for {self.orders_sent} "
                               f"order(s): possible rollover / automatic repeat")
                LOG.error("DEMO_HALT %s", self.halted)

    async def place_demo_order(self, active_id: int, direction: str, amount: float, duration: int) -> dict:
        """The ONLY order-sending code in this program."""
        if self.halted:
            raise DemoGuardError(f"halted: {self.halted}")
        if direction not in ("CALL", "PUT"):
            raise DemoGuardError(f"unsupported direction {direction!r}")
        if amount != DEMO_MAX_STAKE:
            raise DemoGuardError(f"stake must be exactly {DEMO_MAX_STAKE}")
        if duration != DEMO_DURATION_SECONDS:
            raise DemoGuardError(f"duration must be exactly {DEMO_DURATION_SECONDS}s")
        if isinstance(active_id, bool) or not isinstance(active_id, int) or active_id <= 0:
            raise DemoGuardError("invalid active id")
        if self.orders_sent >= self.max_orders:
            raise DemoGuardError(f"order cap reached ({self.max_orders})")
        if self.open_orders >= DEMO_MAX_OPEN_ORDERS:
            raise DemoGuardError(f"too many orders waiting for a result ({DEMO_MAX_OPEN_ORDERS})")
        self.verify_practice_active()
        self.orders_sent = self.orders_sent + 1          # count BEFORE sending: a failed send still uses a slot
        self.open_orders = self.open_orders + 1
        try:
            result = self._c.buy_blitz(active_id=active_id, direction=direction.lower(), amount=amount,
                                       duration=duration)
            if inspect.isawaitable(result):
                # The library's order call returns only when the RESULT arrives (about `duration` seconds).
                result = await asyncio.wait_for(result, timeout=DEMO_RESULT_TIMEOUT)
        finally:
            self.open_orders = self.open_orders - 1
        self.verify_practice_active()                    # still practice after the call
        return {"sent": True, "return_type": type(result).__name__, "orders_sent": self.orders_sent,
                "result": redact_event(result)}


async def _await(value: Any, timeout: float, label: str):
    if not inspect.isawaitable(value):
        raise TypeError(f"myiq {label} did not return an awaitable")
    try:
        return await asyncio.wait_for(value, timeout=timeout)
    except asyncio.TimeoutError as exc:
        raise TimeoutError(f"Timed out during myiq {label} after {timeout}s") from exc


def redact(text: str, secrets: Iterable[Optional[str]]) -> str:
    for s in secrets:
        if s:
            text = text.replace(s, "***")
    return text


def describe_raw_shape(raw: Any, now: float) -> dict:
    """Evidence about the real response shape (field names/types only, no credentials)."""
    shape: dict = {"python_type": type(raw).__name__}
    try:
        shape["count"] = len(raw)
        first, last = record_mapping(raw[0]), record_mapping(raw[-1])
        shape["record_type"] = type(raw[0]).__name__
        shape["fields"] = {k: type(v).__name__ for k, v in first.items()}
        shape["has_from_time"] = "from_time" in first
        shape["has_id_field"] = "id" in first
        for key in OPEN_TIME_FIELDS:
            if key in last and last[key] is not None:
                ts = epoch_seconds(last[key])
                shape["last_open_field_used"] = key
                shape["last_open_utc"] = iso_utc(ts)
                shape["last_open_age_s"] = round(now - ts, 1)
                shape["last_raw_candle_still_forming"] = ts + TIMEFRAME_SECONDS > now
                for end_key in END_TIME_FIELDS:
                    if end_key in last and last[end_key] is not None:
                        shape["last_end_minus_open_s"] = round(epoch_seconds(last[end_key]) - ts, 1)
                        break
                break
    except Exception as exc:
        shape["describe_error"] = f"{type(exc).__name__}: {exc}"
    return shape


# --------------------------------------------------------------------------
# API inspection (no login, no network)
# --------------------------------------------------------------------------
def inspect_api() -> dict:
    report: dict = {"python": sys.version.split()[0], "program_version": VERSION}
    try:
        import importlib.metadata as md
        report["myiq_distribution_version"] = md.version("myiq")
    except Exception as exc:
        report["myiq_distribution_version"] = f"unavailable: {type(exc).__name__}"
    try:
        import myiq  # type: ignore
    except Exception as exc:
        report["import_error"] = f"{type(exc).__name__}: {exc}"
        return report
    cls = getattr(myiq, "IQOption", None)
    report["IQOption_present"] = cls is not None
    if cls is not None:
        sigs = {}
        for name in ("__init__", "start", "close", "fetch_candles", "get_actives", "check_active"):
            fn = getattr(cls, name, None)
            if fn is None:
                sigs[name] = "MISSING"
                continue
            try:
                sigs[name] = {"signature": str(inspect.signature(fn)),
                              "is_coroutine_function": inspect.iscoroutinefunction(fn)}
            except (TypeError, ValueError) as exc:
                sigs[name] = f"signature unavailable: {exc}"
        report["IQOption_signatures"] = sigs
        report["IQOption_public_method_names"] = sorted(
            n for n in dir(cls) if not n.startswith("_") and callable(getattr(cls, n, None)))
        all_sigs = {}
        for n in report["IQOption_public_method_names"]:
            fn = getattr(cls, n, None)
            try:
                all_sigs[n] = {"signature": str(inspect.signature(fn)),
                               "is_coroutine_function": inspect.iscoroutinefunction(fn)}
            except (TypeError, ValueError) as exc:
                all_sigs[n] = f"signature unavailable: {exc}"
        report["IQOption_all_public_signatures"] = all_sigs
    helper = getattr(myiq, "get_all_actives_status", None)
    if helper is not None:
        try:
            report["get_all_actives_status"] = {"signature": str(inspect.signature(helper)),
                                                "is_coroutine_function": inspect.iscoroutinefunction(helper)}
        except (TypeError, ValueError) as exc:
            report["get_all_actives_status"] = f"signature unavailable: {exc}"
    else:
        report["get_all_actives_status"] = "MISSING"
    balance_cls = None
    for modname in ("myiq", "myiq.models", "myiq.models.base"):
        try:
            import importlib
            balance_cls = getattr(importlib.import_module(modname), "Balance", None)
        except Exception:
            balance_cls = None
        if balance_cls is not None:
            break
    if balance_cls is not None:
        bf = getattr(balance_cls, "model_fields", None)
        report["Balance_fields"] = ({k: str(getattr(v, "annotation", "?")) for k, v in bf.items()} if bf
                                    else sorted(getattr(balance_cls, "__annotations__", {})))
    else:
        report["Balance_fields"] = "Balance class not found"
    candle = getattr(myiq, "Candle", None)
    if candle is not None:
        fields = getattr(candle, "model_fields", None)
        report["Candle_fields"] = (
            {k: str(getattr(v, "annotation", "?")) for k, v in fields.items()} if fields else
            sorted(getattr(candle, "__annotations__", {})))
    else:
        report["Candle_fields"] = "Candle class MISSING"
    return report


# --------------------------------------------------------------------------
# Live polling (read-only)
# --------------------------------------------------------------------------
def seconds_until_next_poll(now: float, offset: float) -> float:
    target = math.floor(now / TIMEFRAME_SECONDS) * TIMEFRAME_SECONDS + offset
    if target <= now:
        target += TIMEFRAME_SECONDS
    return target - now


def default_client_factory(email: str, password: str) -> Callable[[], ReadOnlyIQ]:
    def factory() -> ReadOnlyIQ:
        from myiq import IQOption  # type: ignore
        return ReadOnlyIQ(IQOption(email, password))
    return factory


async def run_poll(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                   clock: Callable[[], float] = time.time,
                   sleeper: Callable[[float], Any] = asyncio.sleep) -> int:
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    secrets = (email, password)
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for poll mode")
        client_factory = default_client_factory(email, password)

    out_dir: Path = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: dict = {"program_version": VERSION, "pair": args.pair, "catalogue": args.catalogue,
                     "order_count": 0, "cycles_requested": args.cycles, "cycles_ok": 0,
                     "cycles_failed": 0, "failures_by_category": {}, "signals": 0,
                     "duplicates_suppressed": 0, "active_blocks": 0, "reconnects": 0,
                     "forming_last_candle_cycles": 0, "closed_last_candle_cycles": 0,
                     "aborted": None}
    signal_rows: list = []
    state = PairState()
    started = clock()
    client = None
    instrument: dict = {}

    def fail(category: str, exc: BaseException) -> None:
        summary["cycles_failed"] += 1
        summary["failures_by_category"][category] = summary["failures_by_category"].get(category, 0) + 1
        LOG.error("%s detail=%s: %s", category, type(exc).__name__, redact(str(exc), secrets))

    async def connect() -> None:
        nonlocal client, instrument
        client = client_factory()
        try:
            await client.start()
        except Exception as exc:
            client = None
            raise ConnectionError(f"AUTH_OR_CONNECT_FAIL {type(exc).__name__}: {redact(str(exc), secrets)}") from exc
        LOG.info("CONNECTED websocket/auth ok (credentials not logged)")
        catalogue = await client.catalogue(args.catalogue)
        LOG.info("CATALOGUE_SHAPE type=%s size=%s", type(catalogue).__name__,
                 len(catalogue) if hasattr(catalogue, "__len__") else "n/a")
        try:
            instrument = resolve_otc_instrument(catalogue, args.pair)
        except CatalogueError:
            diag = describe_otc_catalogue(catalogue, args.pair)
            summary["catalogue_diagnostics"] = diag
            LOG.error("CATALOGUE_DIAGNOSTICS %s", json.dumps(diag, default=str))
            raise
        LOG.info("RESOLVED pair=%s active_id=%s open_status=%s entry_keys=%s", args.pair,
                 instrument["active_id"], instrument["open_status"], instrument["entry_keys"])
        expected = HISTORICAL_OTC_IDS.get(args.pair)
        if expected is not None and expected != instrument["active_id"]:
            LOG.warning("ID_DIFFERS_FROM_HISTORY resolved=%s historical=%s (catalogue wins)",
                        instrument["active_id"], expected)
        summary["instrument"] = instrument

    async def disconnect() -> None:
        nonlocal client
        if client is not None:
            try:
                await client.close()
                LOG.info("CLIENT_CLOSED")
            except Exception as exc:
                LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
            client = None

    exit_code = 1
    try:
        try:
            await connect()
        except ConnectionError as exc:
            LOG.error("%s", exc)
            summary["aborted"] = "AUTH_OR_CONNECT_FAIL"
            return 1
        except Exception as exc:  # noqa: BLE001  (catalogue/timeout/any: fail closed)
            LOG.error("CATALOGUE_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
            summary["aborted"] = "CATALOGUE_FAIL"
            return 1

        consecutive = 0
        for cycle in range(1, args.cycles + 1):
            if clock() - started > args.max_runtime:
                LOG.error("WORKFLOW_RUNTIME_LIMIT reached after %d cycles; stopping safely", cycle - 1)
                summary["aborted"] = "RUNTIME_LIMIT"
                break
            try:
                raw = await client.fetch_candles(instrument["active_id"], args.limit)
                now = clock()
                shape = describe_raw_shape(raw, now)
                if "raw_shape" not in summary:
                    summary["raw_shape"] = shape
                    LOG.info("RAW_SHAPE %s", json.dumps(shape, default=str))
                if "last_raw_candle_still_forming" in shape:
                    key = "forming_last_candle_cycles" if shape["last_raw_candle_still_forming"] \
                        else "closed_last_candle_cycles"
                    summary[key] += 1
                result = process_cycle(raw, now, args.pair, state)
            except DataError as exc:
                fail(exc.category, exc)
                consecutive += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # transport/timeouts/unknown
                fail("TRANSPORT_FAIL", exc)
                consecutive += 1
            else:
                consecutive = 0
                summary["cycles_ok"] += 1
                if result.status == "SIGNAL":
                    summary["signals"] += 1
                    sig = result.signal
                    LOG.info("DRY_SIGNAL pair=%s direction=%s candle=%s NO_ORDER_PLACED",
                             sig.pair, sig.direction, sig.candle_open_utc)
                    signal_rows.append(asdict(sig))
                elif result.status == "DUPLICATE_SUPPRESSED":
                    summary["duplicates_suppressed"] += 1
                    LOG.info("DUPLICATE_SUPPRESSED reason=%s info=%s", result.reason, result.info)
                elif result.status == "ACTIVE_SIGNAL_BLOCK":
                    summary["active_blocks"] += 1
                    LOG.info("ACTIVE_SIGNAL_BLOCK info=%s", result.info)
                else:
                    LOG.info("NO_SIGNAL reason=%s info=%s", result.reason, result.info)

            if consecutive >= RECONNECT_AFTER_FAILURES and cycle < args.cycles:
                if summary["reconnects"] >= MAX_RECONNECTS:
                    LOG.error("RECONNECT_LIMIT reached; aborting safely")
                    summary["aborted"] = "RECONNECT_LIMIT"
                    break
                summary["reconnects"] += 1
                LOG.warning("RECONNECT attempt=%d after %d consecutive failures",
                            summary["reconnects"], consecutive)
                await disconnect()
                try:
                    await connect()
                    consecutive = 0
                except Exception as exc:  # noqa: BLE001
                    LOG.error("RECONNECT_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
                    summary["aborted"] = "RECONNECT_FAIL"
                    break
            if cycle < args.cycles:
                await sleeper(seconds_until_next_poll(clock(), args.poll_offset))
        exit_code = 0 if (summary["cycles_ok"] >= 1 and summary["aborted"] is None) else 1
        return exit_code
    finally:
        await disconnect()
        if signal_rows:
            write_csv(out_dir / "trend_rider_dry_signals.csv", signal_rows)
        summary["exit_code"] = exit_code
        (out_dir / "poll_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        LOG.info("SUMMARY %s", json.dumps(summary, default=str))
        LOG.info("DRY POLL COMPLETE order_count=0")


# --------------------------------------------------------------------------
# Multi-pair scan (read-only, DRY signals only)
# --------------------------------------------------------------------------
async def run_account(args: Any, client_factory: Optional[Callable[[], Any]] = None) -> int:
    """Log in (read-only) and record the SHAPE of the account: balance types and library fields.
    No amounts, no ids, no switching of balance, no orders."""
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    secrets = (email, password)
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for account mode")
        client_factory = default_client_factory(email, password)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    client = client_factory()
    report: dict = {"program_version": VERSION, "mode": "account", "order_count": 0}
    code = 1
    try:
        try:
            await client.start()
            report["overview"] = await client.account_overview()
            code = 0
        except Exception as exc:  # noqa: BLE001
            report["error"] = f"{type(exc).__name__}: {redact(str(exc), secrets)}"
            LOG.error("ACCOUNT_CHECK_FAIL %s", report["error"])
        else:
            LOG.info("ACCOUNT_OVERVIEW %s", json.dumps(report["overview"], default=str))
        return code
    finally:
        try:
            await client.close()
        except Exception as exc:
            LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
        report["exit_code"] = code
        (args.output_dir / "account_overview.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        LOG.info("ACCOUNT CHECK COMPLETE order_count=0")


async def run_live(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                   clock: Callable[[], float] = time.time,
                   sleeper: Callable[[float], Any] = asyncio.sleep,
                   after_connect: Optional[Callable[[Any], Any]] = None,
                   on_signal: Optional[Callable[..., Any]] = None,
                   on_finish: Optional[Callable[[Any], Any]] = None) -> int:
    """Faster entries: decide on the NEARLY finished candle, act at the open of the next one.

    Each minute: (A) a few seconds before the close, fetch every pair at once and evaluate the forming
    candle as if it had closed (PROVISIONAL); a signal is handed to on_signal so it can act at the open.
    (B) a few seconds after the close, fetch again and re-evaluate the really closed candle: each
    provisional signal is marked CONFIRMED or CHANGED, so the price of the speed is measured.
    Read-only unless on_signal (supplied only by demo-trade) places demo orders.
    """
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    secrets = (email, password)
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for live modes")
        client_factory = default_client_factory(email, password)
    out_dir: Path = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    conc = vars(args).get("concurrency", DEFAULT_CONCURRENCY)
    lead = vars(args).get("lead", PRECLOSE_LEAD_SECONDS)
    summary: dict = {"program_version": VERSION, "mode": "live-preclose", "order_count": 0,
                     "cycles_requested": args.cycles, "cycles_ok": 0, "cycles_failed": 0, "aborted": None,
                     "concurrency": conc, "lead_seconds": lead, "reconnects": 0, "failures_by_category": {},
                     "skipped_pairs": {}, "signals": 0,
                     "provisional": {"signals": 0, "confirmed": 0, "changed": 0, "unchecked": 0,
                                     "final_only_not_traded": 0},
                     "pass_seconds_preclose": []}
    pre_states: dict = {}
    states: dict = {}
    pending: list = []
    ledger: list = []
    signal_rows: list = []
    provisional_rows: list = []
    pairs: list = []
    client = None
    started = clock()

    def count_failure(category: str) -> None:
        summary["failures_by_category"][category] = summary["failures_by_category"].get(category, 0) + 1

    async def refresh() -> None:
        nonlocal pairs
        found, skipped = discover_otc_forex(await client.catalogue(args.catalogue))
        summary["skipped_pairs"] = skipped
        if not found:
            raise CatalogueError("No open OTC forex pairs found in the catalogue")
        pairs = found
        LOG.info("LIVE_PAIRS open=%d skipped=%d", len(found), len(skipped))

    async def connect() -> None:
        nonlocal client
        client = client_factory()
        try:
            await client.start()
        except Exception as exc:
            client = None
            raise ConnectionError(f"AUTH_OR_CONNECT_FAIL {type(exc).__name__}: {redact(str(exc), secrets)}") from exc
        LOG.info("CONNECTED websocket/auth ok (credentials not logged)")
        if after_connect is not None:
            await after_connect(client)
        await refresh()

    async def disconnect() -> None:
        nonlocal client
        if client is not None:
            try:
                await client.close()
                LOG.info("CLIENT_CLOSED")
            except Exception as exc:
                LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
            client = None

    exit_code = 1
    try:
        try:
            await connect()
        except ConnectionError as exc:
            LOG.error("%s", exc)
            summary["aborted"] = "AUTH_OR_CONNECT_FAIL"
            return 1
        except DemoGuardError as exc:
            LOG.error("DEMO_GUARD_FAIL %s", exc)
            summary["aborted"] = "DEMO_GUARD_FAIL"
            return 1
        except Exception as exc:  # noqa: BLE001
            LOG.error("CATALOGUE_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
            summary["aborted"] = "CATALOGUE_FAIL"
            return 1

        consecutive = 0
        for cycle in range(1, args.cycles + 1):
            if clock() - started > args.max_runtime:
                LOG.error("WORKFLOW_RUNTIME_LIMIT reached after %d cycles; stopping safely", cycle - 1)
                summary["aborted"] = "RUNTIME_LIMIT"
                break
            boundary = (math.floor(clock() / TIMEFRAME_SECONDS) + 1) * TIMEFRAME_SECONDS
            if boundary - clock() < lead:
                boundary += TIMEFRAME_SECONDS          # too late for this candle
            await sleeper(max(0.0, boundary - lead - clock()))

            # ---- A: pre-close pass
            t0 = clock()
            raws = await fetch_pairs(client, list(pairs), args.limit, conc, PRECLOSE_FETCH_TIMEOUT)
            summary["pass_seconds_preclose"].append(round(clock() - t0, 2))
            virtual_now = boundary + CLOSE_MARGIN_SECONDS + 0.5   # evaluate the forming candle as closed
            provisional: dict = {}
            ok = late = 0
            for item in list(pairs):
                pair, active_id = item["pair"], item["active_id"]
                raw = raws.get(pair)
                if isinstance(raw, BaseException) or raw is None:
                    count_failure("TRANSPORT_FAIL")
                    continue
                try:
                    candles = normalize_candles(raw)
                    if candles[-1].ts != boundary - TIMEFRAME_SECONDS:
                        count_failure("NOT_CURRENT")    # the forming candle is missing: never act on old data
                        continue
                    if clock() >= boundary:
                        late += 1
                        continue                        # the open has passed: no late entries
                    result = process_cycle(raw, virtual_now, pair, pre_states.setdefault(pair, PairState()))
                except DataError as exc:
                    count_failure(exc.category)
                    continue
                ok += 1
                if result.status == "SIGNAL":
                    sig = result.signal
                    provisional[pair] = sig
                    summary["provisional"]["signals"] += 1
                    LOG.info("PROVISIONAL_SIGNAL pair=%s direction=%s pattern=%s entry_at=%s seconds_left=%.1f",
                             pair, sig.direction, sig.pattern, iso_utc(boundary), boundary - clock())
                    if on_signal is not None:
                        try:
                            await on_signal(client, sig, active_id, boundary)
                        except Exception as exc:  # noqa: BLE001
                            LOG.error("DEMO_ORDER_FAIL pair=%s detail=%s: %s", pair, type(exc).__name__,
                                      redact(str(exc), secrets))
            await asyncio.sleep(0)          # let any order task start its own countdown to the open
            if late:
                count_failure("LATE_AFTER_OPEN")
                LOG.warning("LATE_AFTER_OPEN pairs=%d skipped (pass too slow for the lead time)", late)

            # ---- B: after the close, confirm on the real closed candle
            await sleeper(max(0.0, boundary + FINAL_CHECK_DELAY_SECONDS - clock()))
            finals = await fetch_pairs(client, list(pairs), args.limit, conc)
            final_dirs: dict = {}
            for item in list(pairs):
                pair = item["pair"]
                raw = finals.get(pair)
                if isinstance(raw, BaseException) or raw is None:
                    count_failure("TRANSPORT_FAIL")
                    continue
                try:
                    now = clock()
                    result = process_cycle(raw, now, pair, states.setdefault(pair, PairState()))
                except DataError as exc:
                    count_failure(exc.category)
                    continue
                _settle_pending(pending, ledger, pair, raw, now)
                closed_is_ours = result.info.get("last_closed_open_utc") == iso_utc(boundary - TIMEFRAME_SECONDS)
                if closed_is_ours:
                    final_dirs[pair] = result.signal.direction if result.status == "SIGNAL" else None
                if result.status == "SIGNAL":
                    sig = result.signal
                    summary["signals"] += 1
                    signal_rows.append(asdict(sig))
                    pending.append({"pair": pair, "ts": int(epoch_seconds(sig.candle_open_utc)),
                                    "direction": sig.direction, "price": sig.price_at_signal,
                                    "delay": sig.signal_delay_s})
                    if pair not in provisional:
                        summary["provisional"]["final_only_not_traded"] += 1
                        LOG.info("FINAL_ONLY pair=%s direction=%s (not traded: not seen before the close)",
                                 pair, sig.direction)
            for pair, sig in provisional.items():
                if pair not in final_dirs:
                    status = "UNCHECKED"
                    summary["provisional"]["unchecked"] += 1
                elif final_dirs[pair] == sig.direction:
                    status = "CONFIRMED"
                    summary["provisional"]["confirmed"] += 1
                else:
                    status = "CHANGED"
                    summary["provisional"]["changed"] += 1
                LOG.info("PROVISIONAL_CHECK pair=%s provisional=%s final=%s status=%s", pair, sig.direction,
                         final_dirs.get(pair), status)
                provisional_rows.append(dict(asdict(sig), entry_boundary_utc=iso_utc(boundary), final_check=status))

            LOG.info("LIVE_CYCLE n=%d pairs_ok=%d provisional=%d pass_s=%.1f", cycle, ok, len(provisional),
                     summary["pass_seconds_preclose"][-1])
            if ok > 0:
                consecutive = 0
                summary["cycles_ok"] += 1
            else:
                consecutive += 1
                summary["cycles_failed"] += 1
                LOG.error("LIVE_CYCLE_FAILED n=%d no pair produced usable data before the close", cycle)
            if consecutive >= RECONNECT_AFTER_FAILURES and cycle < args.cycles:
                if summary["reconnects"] >= MAX_RECONNECTS:
                    LOG.error("RECONNECT_LIMIT reached; aborting safely")
                    summary["aborted"] = "RECONNECT_LIMIT"
                    break
                summary["reconnects"] += 1
                await disconnect()
                try:
                    await connect()
                    consecutive = 0
                except Exception as exc:  # noqa: BLE001
                    LOG.error("RECONNECT_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
                    summary["aborted"] = "RECONNECT_FAIL"
                    break
            elif cycle % SCAN_CATALOGUE_REFRESH_EVERY == 0 and cycle < args.cycles:
                try:
                    await refresh()
                except Exception as exc:  # noqa: BLE001
                    LOG.error("CATALOGUE_REFRESH_FAIL detail=%s: %s (keeping previous pair list)",
                              type(exc).__name__, redact(str(exc), secrets))
        if on_finish is not None and client is not None:
            try:
                await on_finish(client)
            except Exception as exc:  # noqa: BLE001
                LOG.error("ON_FINISH_FAIL %s: %s", type(exc).__name__, redact(str(exc), secrets))
        exit_code = 0 if (summary["cycles_ok"] >= 1 and summary["aborted"] is None) else 1
        return exit_code
    finally:
        await disconnect()
        if signal_rows:
            write_csv(out_dir / "trend_rider_dry_signals.csv", signal_rows)
        if provisional_rows:
            write_csv(out_dir / "provisional_signals.csv", provisional_rows)
        summary["forward_test"] = summarize_records(ledger)
        write_csv(out_dir / "scan_forward_ledger.csv", ledger, None if ledger else FORWARD_LEDGER_FIELDS)
        summary["exit_code"] = exit_code
        (out_dir / "live_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        LOG.info("LIVE_SUMMARY %s", json.dumps({k: v for k, v in summary.items() if k != "pass_seconds_preclose"}))


DEMO_TEST_PREFERRED = ("EURUSD_OTC", "GBPUSD_OTC", "AUDUSD_OTC", "USDCHF_OTC", "NZDUSD_OTC", "USDCAD_OTC")


def pick_open_forex_pair(catalogue: Any, exclude: str = "") -> Optional[dict]:
    """First open OTC forex pair, majors first. Used only so a plumbing test is not wasted on a closed pair."""
    open_pairs, _ = discover_otc_forex(catalogue)
    open_pairs = [p for p in open_pairs if p["pair"] != exclude]
    for name in DEMO_TEST_PREFERRED:
        for p in open_pairs:
            if p["pair"] == name:
                return p
    return open_pairs[0] if open_pairs else None


def demo_client_factory(email: str, password: str, max_orders: int) -> Callable[[], DemoGateway]:
    def factory() -> DemoGateway:
        from myiq import IQOption  # type: ignore
        return DemoGateway(IQOption(email, password), max_orders)
    return factory


def _demo_credentials(client_factory: Optional[Callable[[], Any]], max_orders: int) -> tuple:
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for demo modes")
        client_factory = demo_client_factory(email, password, max_orders)
    return client_factory, (email, password)


def _write_demo_files(out_dir: Path, summary: dict, gateway: Optional[Any], orders: list) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    if gateway is not None:
        (out_dir / "demo_events.json").write_text(json.dumps(gateway.events, indent=2, default=str), encoding="utf-8")
    (out_dir / "demo_orders.json").write_text(json.dumps(orders, indent=2, default=str), encoding="utf-8")
    (out_dir / "demo_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")


async def run_demo_check(args: Any, client_factory: Optional[Callable[[], Any]] = None) -> int:
    """Switch to the practice balance and prove it. Places NO order."""
    client_factory, secrets = _demo_credentials(client_factory, 0)
    summary: dict = {"program_version": VERSION, "mode": "demo-check", "order_count": 0, "guard": None}
    gateway = client_factory()
    code = 1
    try:
        try:
            await gateway.start()
            summary["guard"] = await gateway.select_practice()
            LOG.info("DEMO_GUARD_OK %s", json.dumps(summary["guard"]))
            code = 0
        except Exception as exc:  # noqa: BLE001
            summary["error"] = f"{type(exc).__name__}: {redact(str(exc), secrets)}"
            LOG.error("DEMO_GUARD_FAIL %s", summary["error"])
        return code
    finally:
        try:
            await gateway.close()
        except Exception as exc:
            LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
        summary["exit_code"] = code
        _write_demo_files(args.output_dir, summary, None, [])
        LOG.info("DEMO CHECK COMPLETE order_count=0")


async def run_demo_test(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                        sleeper: Callable[[float], Any] = asyncio.sleep) -> int:
    """Send ONE $1 demo test order on args.pair to learn how the broker reports orders."""
    client_factory, secrets = _demo_credentials(client_factory, 1)
    summary: dict = {"program_version": VERSION, "mode": "demo-test", "pair": args.pair, "order_count": 0,
                     "guard": None, "order": None}
    orders: list = []
    gateway = client_factory()
    code = 1
    try:
        try:
            await gateway.start()
            summary["guard"] = await gateway.select_practice()
            LOG.info("DEMO_GUARD_OK %s", json.dumps(summary["guard"]))
            summary["events_attached"] = gateway.attach_event_capture()
            catalogue = await gateway.catalogue(args.catalogue)
            try:
                info = resolve_otc_instrument(catalogue, args.pair)
            except CatalogueError as exc:
                alt = pick_open_forex_pair(catalogue, exclude=args.pair)
                if alt is None:
                    raise
                LOG.warning("DEMO_TEST_FALLBACK requested=%s unavailable (%s); using %s", args.pair, exc, alt["pair"])
                info = {"pair": alt["pair"], "active_id": alt["active_id"]}
            summary["pair"] = info["pair"]
            result = await gateway.place_demo_order(info["active_id"], "CALL", STAKE, DEMO_DURATION_SECONDS)
            orders.append({"pair": info["pair"], "direction": "CALL", "kind": "plumbing test, not a strategy signal",
                           "result": result})
            LOG.info("DEMO_ORDER_RESULT pair=%s direction=CALL stake=%s duration=%ss result=%s", info["pair"],
                     STAKE, DEMO_DURATION_SECONDS, json.dumps(result.get("result"), default=str)[:1500])
            summary["demo_results"] = summarize_demo_orders([result.get("result")])
            await sleeper(DEMO_EVENT_GRACE_SECONDS)
            summary["events_captured"] = len(gateway.events)
            inner = result.get("result")
            if isinstance(inner, Mapping):
                orders[-1]["facts"] = order_facts_from_events(gateway.events, inner.get("order_id"))
                summary["order_facts"] = orders[-1]["facts"]
            LOG.info("DEMO_EVENTS captured=%d", len(gateway.events))
            code = 0
        except Exception as exc:  # noqa: BLE001
            summary["error"] = f"{type(exc).__name__}: {redact(str(exc), secrets)}"
            LOG.error("DEMO_TEST_FAIL %s", summary["error"])
            if gateway.orders_sent:
                LOG.error("An order WAS sent before this failure; its result is unknown (check the broker's demo history)")
        return code
    finally:
        try:
            await gateway.close()
        except Exception as exc:
            LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
        summary["order_count"] = gateway.orders_sent
        summary["halted"] = gateway.halted
        summary["exit_code"] = code
        _write_demo_files(args.output_dir, summary, gateway, orders)
        LOG.info("DEMO TEST COMPLETE order_count=%s", summary["order_count"])


async def run_demo_trade(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                         clock: Callable[[], float] = time.time,
                         sleeper: Callable[[float], Any] = asyncio.sleep,
                         order_sleeper: Callable[[float], Any] = asyncio.sleep) -> int:
    """Scan every open OTC forex pair exactly like `scan`, and send a $1 DEMO order for each signal,
    up to args.max_orders per run. Each order runs in the background (the library's order call waits
    for the result, about a minute) so the scan never stalls."""
    client_factory, secrets = _demo_credentials(client_factory, args.max_orders)
    orders: list = []
    tasks: list = []
    last_by_pair: dict = {}
    holder: dict = {}

    async def after_connect(gw: Any) -> None:
        await gw.select_practice()
        gw.attach_event_capture()
        holder["gw"] = gw
        LOG.info("DEMO_GUARD_OK practice balance verified active")

    preclose = vars(args).get("timing", "preclose") != "closed"
    gap = (args.cycles * TIMEFRAME_SECONDS // max(args.max_orders, 1)) if vars(args).get("pace", True) else 0
    last_sent: dict = {}

    async def _demo_order_task(gw: Any, record: dict, active_id: int, boundary: Optional[float]) -> None:
        try:
            if boundary is not None:
                wait = boundary - ENTRY_SEND_LEAD_SECONDS - clock()
                if wait > 0:
                    await order_sleeper(wait)          # send just before the next candle opens
            record["sent_at_epoch"] = clock()
            res = await gw.place_demo_order(active_id, record["direction"], STAKE, DEMO_DURATION_SECONDS)
            record["status"] = "RESULT_RECEIVED"
            record["result"] = res.get("result")
            record["classified"] = classify_demo_result(record["result"])
            LOG.info("DEMO_ORDER_RESULT pair=%s direction=%s result=%s", record["pair"], record["direction"],
                     json.dumps(record["result"], default=str)[:1500])
        except Exception as exc:  # noqa: BLE001
            record["status"] = "FAILED"
            record["error"] = f"{type(exc).__name__}: {redact(str(exc), secrets)}"
            LOG.error("DEMO_ORDER_FAIL pair=%s detail=%s", record["pair"], record["error"])

    async def _demo_signal_hook(gw: Any, sig: Signal, active_id: int, boundary: Optional[float] = None) -> None:
        now = clock()
        last = last_by_pair.get(sig.pair)
        if len(orders) >= args.max_orders:
            LOG.info("DEMO_ORDER_SKIPPED pair=%s reason=order cap for this run reached", sig.pair)
            return
        previous = last_sent.get("any")
        if gap and previous is not None and now - previous < gap:
            LOG.info("DEMO_ORDER_SKIPPED pair=%s reason=pacing (one order per %ds to spread them over the run)",
                     sig.pair, gap)
            return
        if sum(1 for r in orders if r["status"] == "SENDING") >= DEMO_MAX_OPEN_ORDERS:
            LOG.info("DEMO_ORDER_SKIPPED pair=%s reason=too many orders waiting for a result", sig.pair)
            return
        if last is not None and now - last < DEMO_DURATION_SECONDS - 5:     # previous option still running
            LOG.info("DEMO_ORDER_SKIPPED pair=%s reason=previous order still open", sig.pair)
            return
        last_by_pair[sig.pair] = now
        last_sent["any"] = now
        record = {"pair": sig.pair, "direction": sig.direction, "signal_candle_open_utc": sig.candle_open_utc,
                  "pattern": sig.pattern, "signal_delay_s": sig.signal_delay_s, "entry_boundary_epoch": boundary,
                  "sent_at_epoch": None, "status": "SENDING"}
        orders.append(record)
        tasks.append(asyncio.ensure_future(_demo_order_task(gw, record, active_id, boundary)))
        LOG.info("DEMO_ORDER_STARTED pair=%s direction=%s stake=%s duration=%ss signal_candle=%s", sig.pair,
                 sig.direction, STAKE, DEMO_DURATION_SECONDS, sig.candle_open_utc)

    async def on_finish(gw: Any) -> None:
        if tasks:
            LOG.info("DEMO_WAITING_FOR_RESULTS up to %ss", DEMO_RESULT_TIMEOUT + 10)
            await asyncio.wait(tasks, timeout=DEMO_RESULT_TIMEOUT + 10)
            await sleeper(DEMO_EVENT_GRACE_SECONDS)

    try:
        runner = run_live if preclose else run_scan
        return await runner(args, client_factory=client_factory, clock=clock, sleeper=sleeper,
                            after_connect=after_connect, on_signal=_demo_signal_hook, on_finish=on_finish)
    finally:
        gw = holder.get("gw")
        for t in tasks:
            if not t.done():
                t.cancel()
        if gw is not None:
            for rec in orders:
                inner = rec.get("result")
                if isinstance(inner, Mapping):
                    rec["facts"] = order_facts_from_events(gw.events, inner.get("order_id"))
                    opened = rec["facts"].get("open_time_ms")
                    if isinstance(opened, (int, float)) and rec.get("entry_boundary_epoch"):
                        rec["entry_delay_after_open_s"] = round(opened / 1000.0 - rec["entry_boundary_epoch"], 2)
        _write_demo_files(args.output_dir, {"program_version": VERSION, "mode": "demo-trade",
                                            "order_count": gw.orders_sent if gw is not None else 0,
                                            "orders_attempted": len(orders), "max_orders": args.max_orders,
                                            "halted": gw.halted if gw is not None else None,
                                            "demo_results": summarize_demo_orders(
                                                [o.get("result") for o in orders
                                                 if o.get("status") == "RESULT_RECEIVED"])},
                          gw, orders)
        LOG.info("DEMO TRADE COMPLETE demo_orders_sent=%d", gw.orders_sent if gw is not None else 0)


async def run_history(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                      clock: Callable[[], float] = time.time) -> int:
    """Download recent M1 candles for every open OTC forex pair (read-only), save them, and replay the rules."""
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    secrets = (email, password)
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for history mode")
        client_factory = default_client_factory(email, password)
    out_dir: Path = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: dict = {"program_version": VERSION, "mode": "history", "order_count": 0,
                     "requested_candles_per_pair": args.limit, "fetched": {}, "failed": {},
                     "too_short": {}, "aborted": None}
    client = None
    exit_code = 1
    try:
        client = client_factory()
        try:
            await client.start()
        except Exception as exc:
            LOG.error("AUTH_OR_CONNECT_FAIL %s: %s", type(exc).__name__, redact(str(exc), secrets))
            summary["aborted"] = "AUTH_OR_CONNECT_FAIL"
            return 1
        LOG.info("CONNECTED websocket/auth ok (credentials not logged)")
        try:
            pairs, skipped = discover_otc_forex(await client.catalogue(args.catalogue))
            if not pairs:
                raise CatalogueError("No open OTC forex pairs found in the catalogue")
        except Exception as exc:  # noqa: BLE001
            LOG.error("CATALOGUE_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
            summary["aborted"] = "CATALOGUE_FAIL"
            return 1
        summary["skipped_pairs"] = skipped
        LOG.info("HISTORY_PAIRS open=%d skipped=%d", len(pairs), len(skipped))
        started = clock()
        by_pair: dict = {}
        for item in pairs:
            pair = item["pair"]
            if clock() - started > args.max_runtime:
                LOG.error("WORKFLOW_RUNTIME_LIMIT reached; stopping history download safely")
                summary["aborted"] = "RUNTIME_LIMIT"
                break
            try:
                t0 = clock()
                raw = await client.fetch_candles(item["active_id"], args.limit)
                now = clock()
                candles = closed_candles(normalize_candles(raw), now)
            except DataError as exc:
                summary["failed"][pair] = f"{exc.category}: {exc}"
                LOG.error("%s pair=%s detail=%s", exc.category, pair, redact(str(exc), secrets))
                continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                summary["failed"][pair] = f"TRANSPORT_FAIL: {type(exc).__name__}"
                LOG.error("TRANSPORT_FAIL pair=%s detail=%s: %s", pair, type(exc).__name__,
                          redact(str(exc), secrets))
                continue
            by_pair[pair] = candles
            summary["fetched"][pair] = {"candles": len(candles), "first_utc": iso_utc(candles[0].ts),
                                        "last_utc": iso_utc(candles[-1].ts), "seconds": round(now - t0, 2)}
            LOG.info("HISTORY pair=%s candles=%d first=%s last=%s", pair, len(candles),
                     iso_utc(candles[0].ts), iso_utc(candles[-1].ts))
        if not by_pair:
            summary["aborted"] = summary["aborted"] or "NO_DATA"
            return 1
        write_candle_csv(out_dir / "candles_history.csv", by_pair)
        result = replay_pairs(by_pair)
        records = result.pop("_records")
        write_csv(out_dir / "history_ledger.csv", records, FORWARD_LEDGER_FIELDS)
        summary["replay"] = result
        LOG.info("REPLAY_SUMMARY %s", json.dumps({k: v for k, v in result.items() if k != "per_pair"}, default=str))
        exit_code = 0 if summary["aborted"] is None else 1
        return exit_code
    finally:
        if client is not None:
            try:
                await client.close()
                LOG.info("CLIENT_CLOSED")
            except Exception as exc:
                LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
        summary["exit_code"] = exit_code
        (out_dir / "history_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        LOG.info("DRY HISTORY COMPLETE order_count=0")


FORWARD_LEDGER_FIELDS = (
    ["pair", "signal_candle_open_utc", "direction", "entry_proxy_open", "entry_price_at_signal",
     "signal_delay_s", "stake_usd", "payout_rate", "outcome_proxy", "net_pnl_proxy_usd", "settlement_type"]
    + [f"exit_close_{h}m" for h in SETTLE_HORIZONS]
    + [f"outcome_proxy_{h}m" for h in SETTLE_HORIZONS]
    + [f"outcome_at_signal_price_{h}m" for h in SETTLE_HORIZONS])
UNSETTLED_AFTER_SECONDS = 600


def forward_record(pair: str, signal_ts: int, direction: str, future: list,
                   price_at_signal: Optional[float], delay_s: Optional[float]) -> dict:
    """One ledger row: primary expiry plus every horizon in SETTLE_HORIZONS, scored from the
    next candle's open (proxy) and from the price seen when the signal was detected."""
    primary = settle_proxy(signal_ts, direction, future)
    rec = {"pair": pair, "signal_candle_open_utc": primary["signal_candle_open_utc"],
           "direction": direction, "entry_proxy_open": primary["entry_proxy_open"],
           "entry_price_at_signal": price_at_signal, "signal_delay_s": delay_s,
           "stake_usd": STAKE, "payout_rate": PAYOUT, "outcome_proxy": primary["outcome_proxy"],
           "net_pnl_proxy_usd": primary["net_pnl_proxy_usd"],
           "settlement_type": primary["settlement_type"]}
    for h in SETTLE_HORIZONS:
        r = settle_proxy(signal_ts, direction, future, h)
        rec[f"exit_close_{h}m"] = r["expiry_proxy_close"]
        rec[f"outcome_proxy_{h}m"] = r["outcome_proxy"]
        rec[f"outcome_at_signal_price_{h}m"] = (
            _outcome(direction, price_at_signal, r["expiry_proxy_close"]) if price_at_signal is not None else "")
    return rec


def horizon_summary(ledger: list) -> dict:
    """Wins/losses per expiry horizon, scored two ways (next-open proxy vs price at signal time)."""
    out: dict = {}
    for h in SETTLE_HORIZONS:
        for label, key in (("next_open", f"outcome_proxy_{h}m"), ("signal_price", f"outcome_at_signal_price_{h}m")):
            vals = [r[key] for r in ledger if r.get(key)]
            wins, losses = vals.count("WIN"), vals.count("LOSS")
            lo, hi = wilson_interval(wins, wins + losses)
            out[f"{h}m_{label}"] = {"n": len(vals), "wins": wins, "losses": losses, "ties": vals.count("TIE"),
                                    "win_rate_ex_ties": (wins / (wins + losses)) if wins + losses else None,
                                    "wilson95": [round(lo, 3), round(hi, 3)]}
    return out


def _settle_pending(pending: list, ledger: list, pair: str, raw: Any, now: float) -> None:
    """Score DRY signals of `pair` once all settlement candles are closed in the fresh data.

    Read-only bookkeeping: nothing is sent anywhere.
    """
    mine = [q for q in pending if q["pair"] == pair]
    if not mine:
        return
    try:
        by_ts = {c.ts: c for c in closed_candles(normalize_candles(raw), now)}
    except DataError:
        return
    need = max(max(SETTLE_HORIZONS), EXPIRY_CANDLES)
    for q in mine:
        future = [by_ts.get(q["ts"] + TIMEFRAME_SECONDS * (k + 1)) for k in range(need)]
        if all(c is not None for c in future):
            try:
                rec = forward_record(pair, q["ts"], q["direction"], future, q.get("price"), q.get("delay"))
            except DataError:
                pending.remove(q)
                continue
            ledger.append(rec)
            pending.remove(q)
            LOG.info("DRY_SETTLED pair=%s direction=%s outcome_proxy=%s signal_candle=%s", pair,
                     q["direction"], rec["outcome_proxy"], rec["signal_candle_open_utc"])
        elif now - (q["ts"] + (need + 1) * TIMEFRAME_SECONDS) > UNSETTLED_AFTER_SECONDS:
            pending.remove(q)
            LOG.warning("DRY_UNSETTLED pair=%s signal_candle=%s settlement candles never appeared",
                        pair, iso_utc(q["ts"]))


async def fetch_pairs(client: Any, pairs: list, limit: int, concurrency: int,
                      timeout: Optional[float] = None) -> dict:
    """Fetch candles for many pairs at once. Returns {pair: raw response or the Exception raised}."""
    gate = asyncio.Semaphore(max(1, int(concurrency)))

    async def one(item: dict) -> tuple:
        async with gate:
            try:
                call = client.fetch_candles(item["active_id"], limit)
                raw = await (asyncio.wait_for(call, timeout) if timeout else call)
                return item["pair"], raw
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001  (one pair never stops the others)
                return item["pair"], exc

    return dict(await asyncio.gather(*(one(p) for p in pairs)))


async def run_scan(args: Any, client_factory: Optional[Callable[[], Any]] = None,
                   clock: Callable[[], float] = time.time,
                   sleeper: Callable[[float], Any] = asyncio.sleep,
                   after_connect: Optional[Callable[[Any], Any]] = None,
                   on_signal: Optional[Callable[..., Any]] = None,
                   on_finish: Optional[Callable[[Any], Any]] = None) -> int:
    """Scan every open OTC forex pair each minute. One pair failing never stops the others."""
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    secrets = (email, password)
    if client_factory is None:
        if not email or not password:
            raise RuntimeError("IQ_EMAIL and IQ_PASS secrets are required for scan mode")
        client_factory = default_client_factory(email, password)
    out_dir: Path = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: dict = {"program_version": VERSION, "mode": "scan", "catalogue": args.catalogue,
                     "order_count": 0, "cycles_requested": args.cycles, "cycles_ok": 0,
                     "cycles_failed": 0, "signals": 0, "reconnects": 0, "aborted": None,
                     "skipped_pairs": {}, "per_pair": {}}
    states: dict = {}
    signal_rows: list = []
    pending: list = []          # DRY signals waiting for their two settlement candles
    ledger: list = []           # forward-test results (candle-proxy, NOT broker settlement)
    started = clock()
    client = None
    pairs: list = []

    def stats(pair: str, active_id: int) -> dict:
        return summary["per_pair"].setdefault(pair, {
            "active_id": active_id, "cycles_ok": 0, "failures": {}, "signals": 0,
            "duplicates": 0, "active_blocks": 0, "no_signal_reasons": {}})

    async def refresh() -> None:
        nonlocal pairs
        catalogue = await client.catalogue(args.catalogue)
        found, skipped = discover_otc_forex(catalogue)
        summary["skipped_pairs"] = skipped
        if not found:
            raise CatalogueError("No open OTC forex pairs found in the catalogue")
        pairs = found
        LOG.info("SCAN_PAIRS open=%d skipped=%d pairs=%s skipped_detail=%s", len(found), len(skipped),
                 [p["pair"] for p in found], json.dumps(skipped))

    async def connect() -> None:
        nonlocal client
        client = client_factory()
        try:
            await client.start()
        except Exception as exc:
            client = None
            raise ConnectionError(f"AUTH_OR_CONNECT_FAIL {type(exc).__name__}: {redact(str(exc), secrets)}") from exc
        LOG.info("CONNECTED websocket/auth ok (credentials not logged)")
        if after_connect is not None:
            await after_connect(client)
        await refresh()

    async def disconnect() -> None:
        nonlocal client
        if client is not None:
            try:
                await client.close()
                LOG.info("CLIENT_CLOSED")
            except Exception as exc:
                LOG.warning("CLIENT_CLOSE_FAIL %s", type(exc).__name__)
            client = None

    exit_code = 1
    try:
        try:
            await connect()
        except ConnectionError as exc:
            LOG.error("%s", exc)
            summary["aborted"] = "AUTH_OR_CONNECT_FAIL"
            return 1
        except DemoGuardError as exc:
            LOG.error("DEMO_GUARD_FAIL %s", exc)
            summary["aborted"] = "DEMO_GUARD_FAIL"
            return 1
        except Exception as exc:  # noqa: BLE001
            LOG.error("CATALOGUE_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
            summary["aborted"] = "CATALOGUE_FAIL"
            return 1

        consecutive = 0
        for cycle in range(1, args.cycles + 1):
            if clock() - started > args.max_runtime:
                LOG.error("WORKFLOW_RUNTIME_LIMIT reached after %d cycles; stopping safely", cycle - 1)
                summary["aborted"] = "RUNTIME_LIMIT"
                break
            cycle_start = clock()
            ok_pairs = failed_pairs = cycle_signals = 0
            reasons: dict = {}
            if cycle > 1 and (cycle - 1) % SCAN_CATALOGUE_REFRESH_EVERY == 0:
                try:
                    await refresh()
                except Exception as exc:  # noqa: BLE001
                    LOG.error("CATALOGUE_REFRESH_FAIL detail=%s: %s (keeping previous pair list)",
                              type(exc).__name__, redact(str(exc), secrets))
            conc = vars(args).get("concurrency", 1)
            prefetched = await fetch_pairs(client, list(pairs), args.limit, conc) if conc > 1 else {}
            for item in list(pairs):
                pair, active_id = item["pair"], item["active_id"]
                st = stats(pair, active_id)
                if clock() - cycle_start > SCAN_CYCLE_BUDGET_SECONDS:
                    LOG.warning("CYCLE_BUDGET_EXCEEDED cycle=%d: remaining pairs skipped this minute", cycle)
                    break
                state = states.setdefault(pair, PairState())
                try:
                    if pair in prefetched:
                        raw = prefetched[pair]
                        if isinstance(raw, BaseException):
                            raise raw
                    else:
                        raw = await client.fetch_candles(active_id, args.limit)
                    now = clock()
                    if "raw_shape" not in summary:
                        summary["raw_shape"] = describe_raw_shape(raw, now)
                        LOG.info("RAW_SHAPE pair=%s %s", pair, json.dumps(summary["raw_shape"], default=str))
                    result = process_cycle(raw, now, pair, state)
                except DataError as exc:
                    category = exc.category
                    st["failures"][category] = st["failures"].get(category, 0) + 1
                    failed_pairs += 1
                    LOG.error("%s pair=%s detail=%s: %s", category, pair, type(exc).__name__,
                              redact(str(exc), secrets))
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    st["failures"]["TRANSPORT_FAIL"] = st["failures"].get("TRANSPORT_FAIL", 0) + 1
                    failed_pairs += 1
                    LOG.error("TRANSPORT_FAIL pair=%s detail=%s: %s", pair, type(exc).__name__,
                              redact(str(exc), secrets))
                    continue
                ok_pairs += 1
                st["cycles_ok"] += 1
                _settle_pending(pending, ledger, pair, raw, now)
                if result.status == "SIGNAL":
                    st["signals"] += 1
                    cycle_signals += 1
                    summary["signals"] += 1
                    sig = result.signal
                    pending.append({"pair": pair, "ts": int(epoch_seconds(sig.candle_open_utc)),
                                    "direction": sig.direction, "price": sig.price_at_signal,
                                    "delay": sig.signal_delay_s})
                    LOG.info("DRY_SIGNAL pair=%s direction=%s candle=%s NO_ORDER_PLACED",
                             sig.pair, sig.direction, sig.candle_open_utc)
                    signal_rows.append(asdict(sig))
                    if on_signal is not None:
                        try:
                            await on_signal(client, sig, active_id)
                        except Exception as exc:  # noqa: BLE001  (an order problem never stops the scan)
                            LOG.error("DEMO_ORDER_FAIL pair=%s detail=%s: %s", pair, type(exc).__name__,
                                      redact(str(exc), secrets))
                elif result.status == "DUPLICATE_SUPPRESSED":
                    st["duplicates"] += 1
                elif result.status == "ACTIVE_SIGNAL_BLOCK":
                    st["active_blocks"] += 1
                    LOG.info("ACTIVE_SIGNAL_BLOCK pair=%s", pair)
                else:
                    st["no_signal_reasons"][result.reason] = st["no_signal_reasons"].get(result.reason, 0) + 1
                    reasons[result.reason] = reasons.get(result.reason, 0) + 1
            LOG.info("SCAN_CYCLE n=%d pairs_ok=%d pairs_failed=%d signals=%d no_signal_reasons=%s",
                     cycle, ok_pairs, failed_pairs, cycle_signals, json.dumps(reasons, sort_keys=True))
            if ok_pairs > 0:
                consecutive = 0
                summary["cycles_ok"] += 1
            else:
                consecutive += 1
                summary["cycles_failed"] += 1
                LOG.error("SCAN_CYCLE_FAILED n=%d no pair produced valid data", cycle)
            if consecutive >= RECONNECT_AFTER_FAILURES and cycle < args.cycles:
                if summary["reconnects"] >= MAX_RECONNECTS:
                    LOG.error("RECONNECT_LIMIT reached; aborting safely")
                    summary["aborted"] = "RECONNECT_LIMIT"
                    break
                summary["reconnects"] += 1
                LOG.warning("RECONNECT attempt=%d after %d consecutive failed cycles",
                            summary["reconnects"], consecutive)
                await disconnect()
                try:
                    await connect()
                    consecutive = 0
                except Exception as exc:  # noqa: BLE001
                    LOG.error("RECONNECT_FAIL detail=%s: %s", type(exc).__name__, redact(str(exc), secrets))
                    summary["aborted"] = "RECONNECT_FAIL"
                    break
            if cycle < args.cycles:
                await sleeper(seconds_until_next_poll(clock(), args.poll_offset))
        if on_finish is not None and client is not None:
            try:
                await on_finish(client)
            except Exception as exc:  # noqa: BLE001
                LOG.error("ON_FINISH_FAIL %s: %s", type(exc).__name__, redact(str(exc), secrets))
        exit_code = 0 if (summary["cycles_ok"] >= 1 and summary["aborted"] is None) else 1
        return exit_code
    finally:
        await disconnect()
        if signal_rows:
            write_csv(out_dir / "trend_rider_dry_signals.csv", signal_rows)
        summary["forward_test_by_horizon"] = horizon_summary(ledger)
        summary["forward_test"] = dict(summarize_records(ledger), unsettled_pending=len(pending),
                                       note="Candle-proxy outcomes of DRY signals; not broker settlement; "
                                            "small samples prove nothing about profitability.")
        write_csv(out_dir / "scan_forward_ledger.csv", ledger, None if ledger else FORWARD_LEDGER_FIELDS)
        if ledger:
            LOG.info("FORWARD_TEST %s", json.dumps(summary["forward_test"]))
        summary["exit_code"] = exit_code
        (out_dir / "scan_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        LOG.info("SUMMARY %s", json.dumps(summary, default=str))
        LOG.info("DRY SCAN COMPLETE order_count=0")


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="IQ OTC Trend Rider read-only DRY runner")
    p.add_argument("--mode", choices=("inspect", "offline", "poll", "scan", "history", "account") + DEMO_MODES, default="offline")
    p.add_argument("--pair", choices=ALLOWED_PAIRS, default=os.getenv("IQ_OTC_PAIR") or "EURUSD_OTC")
    p.add_argument("--csv", type=Path, default=Path("data/candles.csv"))
    p.add_argument("--output-dir", type=Path, default=Path("logs"))
    p.add_argument("--catalogue", default="turbo",
                   help="instrument type for the catalogue lookup (documented myiq example uses 'turbo')")
    p.add_argument("--cycles", type=int, default=3)
    p.add_argument("--limit", type=int, default=None,
                   help="candles per fetch (history default 1000; poll/scan use at most 150)")
    p.add_argument("--poll-offset", type=float, default=5.0,
                   help="seconds after each minute boundary at which to poll")
    p.add_argument("--timing", choices=("auto", "closed", "preclose"), default="auto",
                   help="preclose = decide just before the close and enter at the next open (demo-trade default)")
    p.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY,
                   help="candle requests in flight at once (1 = one pair after another)")
    p.add_argument("--lead", type=float, default=PRECLOSE_LEAD_SECONDS,
                   help="preclose: seconds before the candle close at which fetching starts")
    p.add_argument("--no-pacing", dest="pace", action="store_false",
                   help="demo-trade: do not spread orders over the run")
    p.add_argument("--confirm-demo-only", default="",
                   help=f"demo modes only: must equal {DEMO_CONFIRM_PHRASE}")
    p.add_argument("--max-orders", type=int, default=1, help="demo-trade: demo orders per run (1..60)")
    p.add_argument("--max-runtime", type=float, default=None,
                   help="seconds before a safe stop; default = cycles x 60 + 900")
    return p


def main(argv: Optional[list] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not 1 <= args.cycles <= MAX_CYCLES:
        parser.error(f"--cycles must be 1..{MAX_CYCLES}")
    if args.mode in DEMO_MODES:
        if args.confirm_demo_only != DEMO_CONFIRM_PHRASE:
            parser.error(f"demo modes need --confirm-demo-only {DEMO_CONFIRM_PHRASE} (nothing was started)")
        if not 1 <= args.max_orders <= DEMO_HARD_CAP_ORDERS:
            parser.error(f"--max-orders must be 1..{DEMO_HARD_CAP_ORDERS}")
    if not 1 <= args.concurrency <= 20:
        parser.error("--concurrency must be 1..20")
    if not 2.0 <= args.lead <= 20.0:
        parser.error("--lead must be 2..20 seconds")
    if args.timing == "auto":
        args.timing = "preclose" if args.mode == "demo-trade" else "closed"
    if args.max_runtime is None:
        args.max_runtime = args.cycles * TIMEFRAME_SECONDS + 900.0
    if args.max_runtime <= 0:
        parser.error("--max-runtime must be positive")
    if args.limit is None:
        args.limit = 1000 if args.mode == "history" else 150
    if not MIN_CONTIGUOUS_CANDLES <= args.limit <= 1000:
        parser.error(f"--limit must be {MIN_CONTIGUOUS_CANDLES}..1000")
    if args.mode in ("poll", "scan", "demo-trade") and args.limit > 150:
        args.limit = 150      # live modes never need more; keeps each pass fast
    if not 1 <= args.poll_offset <= 30:
        parser.error("--poll-offset must be 1..30")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    handlers = [logging.StreamHandler(sys.stdout),
                logging.FileHandler(args.output_dir / "trend_rider.log", encoding="utf-8")]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=handlers, force=True)
    LOG.info("START version=%s mode=%s %s", VERSION, args.mode,
             "DEMO_ORDERS_PRACTICE_ACCOUNT_ONLY" if args.mode in DEMO_MODES else "READ_ONLY_DRY")

    if args.mode == "inspect":
        report = inspect_api()
        (args.output_dir / "api_inspection.json").write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
        LOG.info("API_INSPECTION %s", json.dumps(report, default=str))
        return 0

    if args.mode == "offline":
        if not args.csv.exists():
            LOG.warning("OFFLINE_SKIPPED: %s not found", args.csv)
            return 0
        by_pair, skipped = group_candle_rows(read_candle_csv(args.csv), args.pair)
        for pair, why in skipped.items():
            LOG.error("OFFLINE_PAIR_SKIPPED pair=%s %s", pair, why)
        if not by_pair:
            LOG.error("MALFORMED no usable candle data in %s", args.csv)
            return 1
        result = replay_pairs(by_pair)
        records = result.pop("_records")
        write_csv(args.output_dir / "trend_rider_simulated_ledger.csv", records, FORWARD_LEDGER_FIELDS)
        result["skipped_pairs"] = skipped
        (args.output_dir / "offline_summary.json").write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
        LOG.warning("Offline ledger holds candle-proxy outcomes, not broker trades")
        LOG.info("OFFLINE_SUMMARY %s", json.dumps({k: v for k, v in result.items() if k != "per_pair"}, default=str))
        return 0

    try:
        if args.mode == "scan":
            return asyncio.run(run_live(args) if args.timing == "preclose" else run_scan(args))
        if args.mode == "history":
            return asyncio.run(run_history(args))
        if args.mode == "account":
            return asyncio.run(run_account(args))
        if args.mode == "demo-check":
            return asyncio.run(run_demo_check(args))
        if args.mode == "demo-test":
            return asyncio.run(run_demo_test(args))
        if args.mode == "demo-trade":
            return asyncio.run(run_demo_trade(args))
        return asyncio.run(run_poll(args))
    except RuntimeError as exc:
        LOG.error("CONFIG_FAIL %s", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
