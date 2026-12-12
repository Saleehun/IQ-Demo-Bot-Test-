#!/usr/bin/env python3
"""IQ Option DEMO trader v2.1 — spikefade_v1. DEMO ONLY.

Strategy is intentionally unchanged:
- Use the last CLOSED candle in the latest contiguous 1-minute run.
- Calculate Wilder-style EMA ATR(14) from true range.
- Compare that candle's high-low range with 3 * ATR(14) from BEFORE that candle.
- Strictly greater than 3x: red candle => CALL, green candle => PUT, doji => no trade.

Safety-first implementation. Uncertain broker outcomes are persisted as unresolved and
block future entries. No automatic order-history reconciliation is claimed.
"""
from __future__ import annotations

import asyncio
import base64
import csv
import glob
import hashlib
import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

STRATEGY = "spikefade_v1"
MYIQ_VERSION = "0.1.3"
MYIQ_SHA256 = "bf107f2adf4cb8d903d8d5f183ef3ed2b857ac7410be7dc3378b3f4d1e8708fc"
# Exact internal Blitz OTC names. IDs are resolved from the live IQ catalog on every run;
# numeric IDs are deliberately NOT hard-coded because the broker can change them.
TARGET_ASSETS = ("USDZAR", "USDSGD", "USDHKD", "USDIDR", "USDPHP",
                 "EURUSD", "USDCHF", "NZDUSD", "GBPUSD", "USDJPY")
BLITZ_CATALOG_PREFIX = "front."
BLITZ_CATALOG_SUFFIX = "-op"
DEMO_TYPE = 4
STAKE = 1.0
ALLOWED_DURATIONS = (60, 120, 180)
MIN_PAYOUT, MAX_PAYOUT = 80.0, 100.0
MAX_OPEN_TRADES = 1                 # serialized execution; no concurrent orders
COOLDOWN_S = 300
MAX_TRADES_PER_DAY = 80
MAX_DAILY_LOSS = 10.0
MAX_RUN_LOSS = 15.0
MAX_CONSEC_LOSSES = 8
MAX_ERRORS_30MIN = 5
HIST, MIN_CONTIG = 150, 61
MAX_SIGNAL_DELAY_S = 8.0
MAX_PRICE_DRIFT_RATIO = 0.50       # reject if forming candle moved > half ATR from open
STATE_PATH = "bot_state/iq_demo_state.json"
RESULT_MAP = {"win": "WIN", "loose": "LOSS", "lose": "LOSS", "loss": "LOSS", "equal": "DRAW", "draw": "DRAW"}
FIELDS = ["run_id", "strategy", "signal_id", "signal_utc", "pair", "asset_id", "direction", "duration_s", "payout_pct", "candle_T", "c_open", "c_high", "c_low", "c_close", "atr14_prev", "range_over_atr", "forming_open", "price_at_fetch", "order_sent_utc", "delay_s", "balance_id", "account_type", "currency", "status", "result_raw", "pnl", "pnl_raw", "seconds_to_result", "order_id", "candle_count", "asset_name", "server_ts", "local_ts", "candle_age_server_s", "candle_age_local_s", "clock_skew_s", "clock_source", "note"]

CI = os.environ.get("GITHUB_ACTIONS") == "true"
BASE = Path(os.environ.get("TR_DIR") or (Path.cwd() if CI else Path(".")))
OUT_DIR = BASE / ("logs" if CI else "output")
OUT_DIR.mkdir(parents=True, exist_ok=True)
RUN_ID = os.environ.get("GITHUB_RUN_ID") or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
LOG = OUT_DIR / f"demo_trades_v2_1_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}.csv"
STOP = threading.Event()
_SECRETS: set[str] = set()

class DataError(Exception): pass
class SafetyStop(Exception): pass


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def register_secret(value: Any) -> None:
    if value and len(str(value)) >= 4:
        _SECRETS.add(str(value))


def scrub(value: Any) -> str:
    out = str(value)
    for secret in _SECRETS:
        out = out.replace(secret, "***")
    return out


def say(*items: Any) -> None:
    print(scrub(" ".join(map(str, items))), flush=True)


def finite_number(value: Any) -> bool:
    try:
        return not isinstance(value, bool) and math.isfinite(float(value))
    except (TypeError, ValueError, OverflowError):
        return False


def initialize_log() -> None:
    """Create the CSV and header before connecting, so every run uploads a log."""
    if LOG.exists():
        return
    with LOG.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="ignore", restval="")
        writer.writeheader()
        handle.flush()
        os.fsync(handle.fileno())


def log_row(**row: Any) -> None:
    initialize_log()
    exists = LOG.exists()
    safe = {k: scrub(v) for k, v in row.items()}
    with LOG.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="ignore", restval="")
        if not exists:
            writer.writeheader()
        writer.writerow(safe)
        handle.flush()
        os.fsync(handle.fileno())


def as_dict(obj: Any) -> dict:
    if isinstance(obj, dict):
        return obj
    for method in ("model_dump", "dict"):
        fn = getattr(obj, method, None)
        if callable(fn):
            try:
                result = fn()
                if isinstance(result, dict):
                    return result
            except Exception:
                pass
    result = {}
    for key in ("id", "type", "amount", "name", "from", "from_time", "open", "close", "max", "min"):
        try:
            value = getattr(obj, key)
            if not callable(value):
                result[key] = value
        except Exception:
            continue
    return result


def candles_to_df(candles: Any) -> pd.DataFrame:
    rows = [as_dict(c) for c in candles]
    if not rows:
        raise DataError("empty candle response")
    aliases = {
        "T": ("from_time", "from", "from_", "time", "t"),
        "Open": ("open",), "Close": ("close",),
        "High": ("max", "high"), "Low": ("min", "low"),
    }
    columns = {}
    for target, choices in aliases.items():
        key = next((candidate for candidate in choices if all(candidate in r for r in rows)), None)
        if key is None:
            raise DataError(f"missing consistent candle field for {target}")
        columns[target] = [r[key] for r in rows]
    try:
        d = pd.DataFrame(columns)
        d["T"] = pd.to_numeric(d["T"], errors="raise")
        if not np.equal(d["T"], np.floor(d["T"])).all():
            raise DataError("fractional candle timestamp")
        d["T"] = d["T"].astype("int64")
        for col in ("Open", "High", "Low", "Close"):
            d[col] = pd.to_numeric(d[col], errors="raise").astype(float)
    except (TypeError, ValueError, OverflowError) as exc:
        raise DataError(f"invalid candle values: {type(exc).__name__}") from exc
    if not np.isfinite(d[["Open", "High", "Low", "Close"]].to_numpy()).all():
        raise DataError("non-finite OHLC values")
    if ((d["T"] < 1_500_000_000) | (d["T"] > 3_000_000_000)).any() or (d["T"] % 60 != 0).any():
        raise DataError("timestamps must be Unix seconds aligned to a minute")
    if d.duplicated("T", keep=False).any():
        duplicated = d[d.duplicated("T", keep=False)]
        if (duplicated.groupby("T")[["Open", "High", "Low", "Close"]].nunique().max(axis=1) > 1).any():
            raise DataError("conflicting duplicate candle timestamps")
        d = d.drop_duplicates("T")
    d = d.sort_values("T").reset_index(drop=True)
    invalid = ((d.High < d[["Open", "Close"]].max(axis=1) - 1e-9) |
               (d.Low > d[["Open", "Close"]].min(axis=1) + 1e-9) |
               (d.High < d.Low) | (d.Low <= 0) | (d.Open <= 0) | (d.Close <= 0))
    if invalid.any():
        raise DataError(f"{int(invalid.sum())} impossible OHLC candle(s)")
    return d


def contiguous_suffix(data: pd.DataFrame) -> pd.DataFrame:
    gaps = np.where(np.diff(data["T"].to_numpy()) != 60)[0]
    return data.iloc[(int(gaps[-1]) + 1 if len(gaps) else 0):].reset_index(drop=True)


def spike_signal(data: pd.DataFrame):
    """Unchanged backtest rule; ATR reference is the value before the spike candle."""
    d = contiguous_suffix(data)
    if len(d) < MIN_CONTIG:
        return None, f"only {len(d)} gap-free candles", {}
    h, low, close, op = d.High, d.Low, d.Close, d.Open
    tr = pd.concat([h - low, (h - close.shift()).abs(), (low - close.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    candle_range = float(h.iloc[-1] - low.iloc[-1])
    ref = float(atr.iloc[-2])
    if not finite_number(ref) or ref <= 0:
        return None, "ATR unavailable", {}
    info = {"candle_T": int(d["T"].iloc[-1]), "c_open": float(op.iloc[-1]), "c_high": float(h.iloc[-1]),
            "c_low": float(low.iloc[-1]), "c_close": float(close.iloc[-1]), "atr14_prev": ref,
            "range_over_atr": candle_range / ref}
    if not candle_range > 3.0 * ref:
        return None, f"range {candle_range / ref:.2f}x ATR", info
    if close.iloc[-1] < op.iloc[-1]:
        return "call", f"spike {candle_range / ref:.2f}x ATR; red -> CALL", info
    if close.iloc[-1] > op.iloc[-1]:
        return "put", f"spike {candle_range / ref:.2f}x ATR; green -> PUT", info
    return None, "doji", info


class GitHubStateStore:
    """Small JSON state committed to this repo; fail closed if persistence is unavailable."""
    def __init__(self):
        self.token = os.environ.get("GITHUB_TOKEN")
        self.repo = os.environ.get("GITHUB_REPOSITORY")
        self.branch = os.environ.get("GITHUB_REF_NAME") or "main"
        self.path = os.environ.get("TR_STATE_PATH", STATE_PATH)
        self.sha = None
        self.api = f"https://api.github.com/repos/{self.repo}/contents/{self.path}" if self.repo else None
        self.data = {"schema": 1, "day": utc_now().date().isoformat(), "day_trades": 0,
                     "day_pnl": 0.0, "consecutive_losses": 0, "halt_day": False,
                     "unresolved": [], "seen": [], "last_order_by_pair": {}, "updated_utc": None}

    def _request(self, method: str, **kwargs):
        import requests
        if not self.token or not self.api:
            raise SafetyStop("persistent GitHub state unavailable; set GITHUB_TOKEN and repository context")
        headers = {"Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        response = requests.request(method, self.api, headers=headers, timeout=20, **kwargs)
        if response.status_code not in (200, 201):
            raise SafetyStop(f"GitHub state {method} failed: HTTP {response.status_code}")
        return response.json()

    def load(self):
        if not self.token or not self.api:
            raise SafetyStop("persistent state credentials/repository context missing")
        import requests
        headers = {"Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json"}
        response = requests.get(self.api, headers=headers, params={"ref": self.branch}, timeout=20)
        if response.status_code == 404:
            self.sha = None
            return self.data
        if response.status_code != 200:
            raise SafetyStop(f"cannot load persistent risk state: HTTP {response.status_code}")
        payload = response.json()
        self.sha = payload.get("sha")
        try:
            loaded = json.loads(base64.b64decode(payload["content"]).decode("utf-8"))
        except Exception as exc:
            raise SafetyStop("persistent risk state is unreadable; refusing to trade") from exc
        if loaded.get("schema") != 1:
            raise SafetyStop("persistent risk state schema mismatch")
        self.data = loaded
        today = utc_now().date().isoformat()
        if self.data.get("day") != today:
            self.data.update(day=today, day_trades=0, day_pnl=0.0, consecutive_losses=0, halt_day=False)
        return self.data

    def save(self):
        self.data["updated_utc"] = utc_now().isoformat()
        raw = json.dumps(self.data, sort_keys=True, separators=(",", ":")).encode()
        body = {"message": f"Persist IQ demo risk state ({utc_now().isoformat()})",
                "content": base64.b64encode(raw).decode(), "branch": self.branch}
        if self.sha:
            body["sha"] = self.sha
        result = self._request("PUT", json=body)
        self.sha = result["content"]["sha"]


class State:
    def __init__(self, store: GitHubStateStore):
        self.store = store
        self.persistent = store.data
        self.run_pnl = 0.0
        self.run_trades = 0
        self.wins = self.losses = self.draws = self.unresolved_count = 0
        self.last_order_by_pair = {}
        self.error_times = []
        self.last_verify = 0.0
        self.demo_start = None
        self.stop_reason = ""

    def persist(self):
        self.store.save()


def resolve_ids(items):
    """Resolve only exact live Blitz catalog names; never fall back to Forex or OTC aliases."""
    catalog = {}
    iterable = items.items() if isinstance(items, dict) else items
    for item in iterable:
        try:
            aid, detail = item
            name = str(as_dict(detail).get("name", "")).strip().lower()
            if name:
                catalog[name] = int(aid)
        except Exception:
            continue
    result = {}
    for pair in TARGET_ASSETS:
        catalog_name = f"{BLITZ_CATALOG_PREFIX}{pair.lower()}{BLITZ_CATALOG_SUFFIX}"
        found = catalog.get(catalog_name)
        candidates = [(name, aid) for name, aid in catalog.items() if pair.lower() in name]
        for candidate_name, candidate_id in candidates:
            detail_note = "candidate from live turbo catalog; not substituted automatically"
            say("BLITZ CATALOG CANDIDATE", pair, candidate_name, "asset_id=", candidate_id)
            log_row(run_id=RUN_ID, strategy=STRATEGY, pair=pair, asset_id=candidate_id,
                    asset_name=candidate_name, status="ASSET_CATALOG_CANDIDATE", note=detail_note)
        if found is None:
            say("BLITZ OTC ASSET NOT FOUND", pair, "expected exact catalog name", catalog_name)
            log_row(run_id=RUN_ID, strategy=STRATEGY, pair=pair, asset_name=catalog_name,
                    status="ASSET_NOT_FOUND", note="Exact Blitz catalog name absent; inspect candidate rows; no alias fallback")
        else:
            say("BLITZ OTC ASSET CONFIRMED", pair, "catalog_name=", catalog_name, "asset_id=", found)
            result[pair] = found
    return result


async def verify_accounts(iq, ctx, state):
    balances = [as_dict(x) for x in await asyncio.wait_for(iq.get_balances(), 20)]
    demo = [b for b in balances if b.get("id") == ctx["demo_id"]]
    if len(demo) != 1 or demo[0].get("type") != DEMO_TYPE or not finite_number(demo[0].get("amount")):
        raise SafetyStop("selected balance is not a uniquely verified practice balance")
    current_real_ids = {b.get("id") for b in balances if b.get("type") != DEMO_TYPE}
    if current_real_ids != set(ctx["baseline"]):
        raise SafetyStop("real-account set changed; cannot safely compare balances")
    for b in balances:
        if b.get("type") != DEMO_TYPE:
            before = ctx["baseline"].get(b.get("id"))
            if not finite_number(b.get("amount")) or abs(float(b["amount"]) - before) > 1e-6:
                raise SafetyStop("real balance changed or became unreadable")
    state.last_verify = time.monotonic()
    return float(demo[0]["amount"])


def epoch_seconds(value):
    """Normalize broker timestamps expressed in Unix seconds or milliseconds."""
    if not finite_number(value):
        raise DataError("broker server timestamp is missing or non-numeric")
    stamp = int(float(value))
    if stamp > 10_000_000_000:
        stamp //= 1000
    if not 1_500_000_000 <= stamp <= 3_000_000_000:
        raise DataError(f"broker server timestamp outside Unix-seconds range: {stamp}")
    return stamp


def get_server_epoch(iq):
    raw = iq.get_server_timestamp()
    if raw is None:
        return int(time.time()), "runner_utc_fallback"
    return epoch_seconds(raw), "iq_server"


async def check_candle_clock(iq, ctx):
    """Diagnose every selected asset; stale assets are isolated, not used to abort all scans."""
    local = int(time.time())
    server, clock_source = get_server_epoch(iq)
    skew = server - local
    if abs(skew) > 120:
        log_row(run_id=RUN_ID, strategy=STRATEGY, status="CLOCK_SOURCE_ERROR",
                server_ts=server, local_ts=local, clock_skew_s=skew, clock_source=clock_source,
                note="Broker server clock differs from runner UTC clock by more than 120s")
        raise DataError(f"broker/server clock mismatch: server-local={skew}s")
    say("CLOCK SOURCE", clock_source, "server_ts=", server, "local_ts=", local, "server_minus_local=", skew, "s")

    fresh = 0
    for pair, aid in ctx["ids"].items():
        catalog_name = f"{BLITZ_CATALOG_PREFIX}{pair.lower()}{BLITZ_CATALOG_SUFFIX}"
        try:
            candles = candles_to_df(await asyncio.wait_for(iq.get_candles(aid, 60, 10), 20))
            candle_ts = int(candles["T"].iloc[-1])
            lag_server = server - candle_ts
            lag_local = local - candle_ts
            if lag_server < 0:
                status = "ASSET_FUTURE_CANDLE"
            elif lag_server >= 120:
                status = "ASSET_STALE"
            else:
                status = "ASSET_CLOCK_OK"
                fresh += 1
            note = (f"server_minus_candle={lag_server}s; local_minus_candle={lag_local}s; "
                    f"last_candle_utc={datetime.fromtimestamp(candle_ts, timezone.utc).isoformat()}")
            say(status, pair, note)
            log_row(run_id=RUN_ID, strategy=STRATEGY, pair=pair, asset_id=aid,
                    asset_name=catalog_name, candle_count=len(candles), candle_T=candle_ts,
                    server_ts=server, local_ts=local, candle_age_server_s=lag_server,
                    candle_age_local_s=lag_local, clock_skew_s=skew, clock_source=clock_source,
                    status=status, note=note)
        except Exception as exc:
            say("ASSET_CLOCK_FETCH_ERROR", pair, type(exc).__name__, str(exc)[:120])
            log_row(run_id=RUN_ID, strategy=STRATEGY, pair=pair, asset_id=aid,
                    asset_name=catalog_name, server_ts=server, local_ts=local,
                    clock_skew_s=skew, clock_source=clock_source, status="ASSET_CLOCK_FETCH_ERROR",
                    note=f"{type(exc).__name__}: {str(exc)[:160]}")
    ctx["initial_fresh_assets"] = fresh
    say("INITIAL FEED CHECK", f"fresh={fresh}/{len(ctx['ids'])}",
        "stale or unavailable assets will be skipped individually; no stale candle can signal")
    return fresh


def current_risk_blocks(state: State, pair: str, mode: str, payout: float, server: int):
    p = state.persistent
    reasons = []
    if mode == "dry": reasons.append("dry mode")
    if STOP.is_set(): reasons.append("stop requested")
    if p.get("unresolved"): reasons.append("unresolved broker order(s) exist")
    if p.get("halt_day"): reasons.append("daily risk halt")
    if p.get("day_trades", 0) >= MAX_TRADES_PER_DAY: reasons.append("daily trade cap")
    if p.get("day_pnl", 0.0) <= -MAX_DAILY_LOSS: reasons.append("daily loss cap")
    if p.get("consecutive_losses", 0) >= MAX_CONSEC_LOSSES: reasons.append("consecutive-loss cap")
    if state.run_pnl <= -MAX_RUN_LOSS: reasons.append("run loss cap")
    if server - state.last_order_by_pair.get(pair, 0) < COOLDOWN_S: reasons.append("pair cooldown")
    if not finite_number(payout) or not MIN_PAYOUT <= float(payout) <= MAX_PAYOUT: reasons.append("payout outside allowed range")
    return reasons


async def execute_signal(iq, state: State, ctx, pair, direction, payout, duration, signal, notify):
    info = signal["info"]
    record = {"run_id": RUN_ID, "strategy": STRATEGY, "signal_id": signal["signal_id"],
              "signal_utc": signal["signal_utc"], "pair": pair, "asset_id": ctx["ids"][pair],
              "direction": direction, "duration_s": duration, "payout_pct": payout,
              **info, "balance_id": ctx["demo_id"], "account_type": DEMO_TYPE, "currency": ctx["currency"],
              "status": "NOT_SENT"}
    now_server, _clock_source = get_server_epoch(iq)
    delay = time.time() - signal["cycle_wall"] + (signal["server"] - signal["minute_start"])
    record["delay_s"] = round(delay, 3)
    if delay < 0 or delay > MAX_SIGNAL_DELAY_S:
        record.update(status="SKIPPED", note=f"signal delay {delay:.2f}s exceeds {MAX_SIGNAL_DELAY_S}s")
        log_row(**record); return
    forming_open = signal.get("forming_open")
    price_now = signal.get("price_now")
    if not finite_number(forming_open) or not finite_number(price_now) or abs(float(price_now)-float(forming_open)) > 0.5 * float(info["atr14_prev"]):
        record.update(status="SKIPPED", note="forming-candle price drift gate failed")
        log_row(**record); return
    reasons = current_risk_blocks(state, pair, "run", payout, now_server)
    if reasons:
        record.update(status="SKIPPED", note="; ".join(reasons)); log_row(**record); return
    meta = as_dict(await asyncio.wait_for(iq.check_active(ctx["ids"][pair]), 10) or {})
    if meta.get("suspended") is True or meta.get("market_open") is False or meta.get("enabled") is False:
        record.update(status="SKIPPED", note="asset unavailable or suspended"); log_row(**record); return
    if iq.active_balance_id != ctx["demo_id"]:
        raise SafetyStop("active balance changed away from practice account")
    if time.monotonic() - state.last_verify > 60:
        await verify_accounts(iq, ctx, state)
    # Persist the daily attempt reservation BEFORE contacting the broker.
    p = state.persistent
    p["day_trades"] = int(p.get("day_trades", 0)) + 1
    p["seen"] = (list(p.get("seen", [])) + [signal["signal_id"]])[-5000:]
    pending_intent = {"signal_id": signal["signal_id"], "pair": pair, "order_id": "", "reason": "submission intent persisted; awaiting broker-confirmed settlement"}
    p.setdefault("unresolved", []).append(pending_intent)
    p.setdefault("last_order_by_pair", {})[pair] = now_server
    state.persist()
    record["order_sent_utc"] = utc_now().isoformat()
    record["status"] = "UNRESOLVED"
    state.last_order_by_pair[pair] = now_server
    started = time.monotonic()
    try:
        result = await asyncio.wait_for(iq.buy_blitz(ctx["ids"][pair], direction, STAKE, duration), timeout=duration + 180)
        record["seconds_to_result"] = round(time.monotonic() - started, 2)
        if not isinstance(result, dict):
            raise RuntimeError("broker returned non-dictionary order response")
        raw = str(result.get("result", "")).strip().lower()
        record["result_raw"] = raw
        record["order_id"] = result.get("order_id", "")
        status = RESULT_MAP.get(raw)
        pnl_raw = result.get("pnl")
        record["pnl_raw"] = pnl_raw
        if status is None or not finite_number(pnl_raw):
            raise RuntimeError("result label or finite broker P&L missing; outcome cannot be confirmed")
        pnl = float(pnl_raw)
        expected = {"WIN": STAKE * payout / 100.0, "LOSS": -STAKE, "DRAW": 0.0}[status]
        if abs(pnl - expected) > 0.10:
            raise RuntimeError(f"broker P&L {pnl} inconsistent with {status} expectation {expected}")
        record.update(status=status, pnl=round(pnl, 4), note="")
        p["unresolved"] = [x for x in p.get("unresolved", []) if x.get("signal_id") != signal["signal_id"]]
        p["day_pnl"] = round(float(p.get("day_pnl", 0.0)) + pnl, 4)
        if status == "WIN":
            p["consecutive_losses"] = 0; state.wins += 1
        elif status == "LOSS":
            p["consecutive_losses"] = int(p.get("consecutive_losses", 0)) + 1; state.losses += 1
        else:
            state.draws += 1
        state.run_pnl = round(state.run_pnl + pnl, 4); state.run_trades += 1
        if p["day_pnl"] <= -MAX_DAILY_LOSS or p["consecutive_losses"] >= MAX_CONSEC_LOSSES:
            p["halt_day"] = True
        state.persist()
        notify(f"{pair} {direction.upper()} -> {status} {pnl:+.2f} {ctx['currency']}")
    except asyncio.CancelledError:
        for item in p.setdefault("unresolved", []):
            if item.get("signal_id") == signal["signal_id"]:
                item.update(order_id=record.get("order_id", ""), reason="task cancelled during order")
        state.unresolved_count += 1
        state.persist()
        record.update(status="UNRESOLVED", note="cancelled; broker outcome unknown")
        raise
    except Exception as exc:
        # No exception class or message is accepted as proof of rejection.
        for item in p.setdefault("unresolved", []):
            if item.get("signal_id") == signal["signal_id"]:
                item.update(order_id=record.get("order_id", ""), reason=type(exc).__name__)
        state.unresolved_count += 1
        state.persist()
        record.update(status="UNRESOLVED", note=f"{type(exc).__name__}: {str(exc)[:120]}")
        notify(f"SAFETY HALT: {pair} order outcome unresolved; all new orders blocked")
    finally:
        log_row(**record)


def load_seen_local():
    seen = set()
    for path in glob.glob(str(OUT_DIR / "demo_trades_v2_1_*.csv")):
        try:
            with open(path, newline="", encoding="utf-8") as f:
                seen.update(row.get("signal_id", "") for row in csv.DictReader(f))
        except Exception:
            continue
    return seen


def install_myiq_verified():
    with tempfile.TemporaryDirectory() as temp:
        proc = subprocess.run([sys.executable, "-m", "pip", "download", f"myiq=={MYIQ_VERSION}", "--no-deps", "-d", temp, "-q"], capture_output=True, text=True)
        wheels = list(Path(temp).glob("*.whl"))
        if proc.returncode or len(wheels) != 1:
            say("Could not download pinned myiq wheel:", proc.stderr[-500:]); return False
        digest = hashlib.sha256(wheels[0].read_bytes()).hexdigest()
        if digest != MYIQ_SHA256:
            say("myiq wheel SHA-256 mismatch; refusing installation"); return False
        install = subprocess.run([sys.executable, "-m", "pip", "install", "--no-deps", str(wheels[0])])
        return install.returncode == 0


def notify_factory(token, chat):
    def send(message):
        say(message)
        if not token or not chat:
            return
        try:
            import requests
            response = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", data={"chat_id": chat, "text": scrub(message)[:3500]}, timeout=15)
            if response.status_code != 200:
                say("Telegram notification failed; HTTP", response.status_code)
        except Exception as exc:
            say("Telegram notification error:", type(exc).__name__)
    return send


async def run(email, password, mode, duration, minutes, notify):
    if mode != "dry":
        raise SafetyStop("this Blitz OTC feed-validation build is dry-only; order submission is disabled")
    from myiq import IQOption
    iq = IQOption(email, password)
    store = GitHubStateStore()
    state = None
    try:
        await asyncio.wait_for(iq.start(), 60)
        balances = [as_dict(x) for x in await asyncio.wait_for(iq.get_balances(), 20)]
        demos = [b for b in balances if b.get("type") == DEMO_TYPE and finite_number(b.get("amount"))]
        if not demos:
            raise SafetyStop("no verified practice balance found")
        # If multiple practice balances exist, do not guess which one is intended.
        if len(demos) != 1:
            raise SafetyStop("multiple practice balances found; refusing to guess account")
        ctx = {"demo_id": demos[0].get("id"), "currency": demos[0].get("currency", "account currency"),
               "baseline": {b.get("id"): float(b["amount"]) for b in balances if b.get("type") != DEMO_TYPE}, "ids": {}, "payouts": {}}
        await iq.change_balance(ctx["demo_id"])
        if iq.active_balance_id != ctx["demo_id"]:
            raise SafetyStop("failed to select the verified practice balance")
        store.load()
        state = State(store)
        if state.persistent.get("unresolved"):
            raise SafetyStop("persistent unresolved order exists; manual broker reconciliation required before restart")
        state.demo_start = await verify_accounts(iq, ctx, state)
        if state.demo_start < 10 * STAKE:
            raise SafetyStop("practice balance below 10 fixed stakes")
        # IQ Option's Blitz list is exposed by this library under the turbo catalog.
        # Only exact front.<PAIR>-op names are accepted as the requested Blitz OTC assets.
        assets = await asyncio.wait_for(iq.get_actives("turbo"), 30)
        ctx["ids"] = resolve_ids(assets)
        if not ctx["ids"]:
            raise SafetyStop("none of the ten requested Blitz OTC assets were found in the live turbo catalog")
        for pair, aid in ctx["ids"].items():
            try:
                value = iq.get_profit_percent(aid)
                ctx["payouts"][pair] = float(value) if finite_number(value) else 0.0
            except Exception as exc:
                ctx["payouts"][pair] = 0.0
                log_row(run_id=RUN_ID, strategy=STRATEGY, pair=pair, asset_id=aid,
                        status="ASSET_PAYOUT_ERROR", note=f"{type(exc).__name__}: {str(exc)[:120]}")
            say("LIVE BLITZ PAYOUT", pair, ctx["payouts"][pair])
        await check_candle_clock(iq, ctx)
        notify(f"DEMO trader v2.1 started in {mode}; stake={STAKE}; duration={duration}s; pairs={list(ctx['ids'])}")
        if mode == "test":
            raise SafetyStop("test mode intentionally disabled in v2.1 until order-history semantics are independently verified")
        # Even dry mode verifies that the persistent risk-state store is writable.
        # This prevents discovering a broken state store only after enabling orders.
        state.persist()
        trading = (mode == "run")
        seen = set(state.persistent.get("seen", [])) | load_seen_local()
        end_at = time.monotonic() + minutes * 60
        last_cycle_minute = None
        while not STOP.is_set() and time.monotonic() < end_at:
            server, clock_source = get_server_epoch(iq)
            local_now = int(time.time())
            if abs(server - local_now) > 120:
                raise DataError(f"broker/server clock mismatch during scan: server-local={server - local_now}s")
            minute_start = server - server % 60
            if last_cycle_minute == minute_start:
                await asyncio.sleep(0.25); continue
            last_cycle_minute = minute_start
            cycle_wall = time.time()
            active_pairs = list(ctx["ids"].items())
            results = await asyncio.gather(*(iq.get_candles(aid, 60, HIST) for _, aid in active_pairs), return_exceptions=True)
            for (pair, aid), candles in zip(active_pairs, results):
                scan_time = utc_now().isoformat()
                if isinstance(candles, BaseException):
                    state.error_times.append(time.monotonic())
                    log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                            asset_id=aid, status="SCAN_FETCH_ERROR", note=type(candles).__name__)
                    continue
                try:
                    data = candles_to_df(candles)
                    candle_count = len(data)
                    closed = data[data["T"] < minute_start].reset_index(drop=True)
                    if closed.empty:
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                                asset_id=aid, candle_count=candle_count, status="SCAN_NO_CLOSED_CANDLE",
                                note="No candle timestamp earlier than current minute")
                        continue
                    last_closed = int(closed["T"].iloc[-1])
                    if last_closed != minute_start - 60:
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                                asset_id=aid, candle_count=candle_count, candle_T=last_closed,
                                status="SCAN_STALE_OR_GAPPED", note=f"Expected closed candle {minute_start - 60}; received {last_closed}")
                        continue
                    direction, why, info = spike_signal(closed)
                    if direction is None:
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                                asset_id=aid, candle_count=candle_count, status="SCAN_NO_SIGNAL", note=why, **info)
                        continue
                    sig_id = f"{STRATEGY}|{pair}|{info['candle_T']}"
                    if sig_id in seen:
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_id=sig_id, signal_utc=scan_time,
                                pair=pair, asset_id=aid, candle_count=candle_count,
                                status="SCAN_DUPLICATE_SIGNAL", note="Signal already observed in this run or persistent history", **info)
                        continue
                    seen.add(sig_id)
                    payout = ctx["payouts"].get(pair, 0.0)
                    forming = data[data["T"] == minute_start]
                    if forming.empty:
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_id=sig_id, signal_utc=scan_time,
                                pair=pair, asset_id=aid, candle_count=candle_count,
                                status="SCAN_NO_FORMING_CANDLE", note="Spike found but current forming candle unavailable", **info)
                        continue
                    signal_data = {"signal_id": sig_id, "signal_utc": scan_time, "info": info,
                                   "cycle_wall": cycle_wall, "server": server, "minute_start": minute_start,
                                   "forming_open": float(forming.Open.iloc[0]), "price_now": float(forming.Close.iloc[0])}
                    if not trading:
                        say("DRY SIGNAL", pair, direction, why, "payout", payout)
                        log_row(run_id=RUN_ID, strategy=STRATEGY, signal_id=sig_id, signal_utc=scan_time,
                                pair=pair, asset_id=aid, direction=direction, duration_s=duration,
                                payout_pct=payout, candle_count=candle_count, status="DRY_SIGNAL", note=why, **info)
                        continue
                    await execute_signal(iq, state, ctx, pair, direction, payout, duration, signal_data, notify)
                    if state.persistent.get("unresolved") or state.persistent.get("halt_day") or state.run_pnl <= -MAX_RUN_LOSS:
                        STOP.set(); break
                except (DataError, SafetyStop) as exc:
                    log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                            asset_id=aid, status="SCAN_DATA_ERROR", note=type(exc).__name__)
                    raise
                except Exception as exc:
                    state.error_times.append(time.monotonic())
                    say(pair, "cycle processing error", type(exc).__name__, str(exc)[:100])
                    log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=scan_time, pair=pair,
                            asset_id=aid, status="SCAN_PROCESSING_ERROR", note=f"{type(exc).__name__}: {str(exc)[:120]}")
            recent_errors = [t for t in state.error_times if time.monotonic() - t < 1800]
            if len(recent_errors) >= MAX_ERRORS_30MIN:
                raise SafetyStop("five or more errors in 30 minutes")
            if not STOP.is_set():
                await asyncio.sleep(max(0.1, 60 - (time.time() % 60) + 1.0))
        end_balance = await verify_accounts(iq, ctx, state)
        delta = end_balance - state.demo_start
        # Any discrepancy is a hard failure; no unresolved outcome can be waved through.
        if state.persistent.get("unresolved") or abs(delta - state.run_pnl) > 0.05 + 0.005 * state.run_trades:
            notify(f"RECONCILIATION FAILURE: balance delta {delta:+.2f}, verified P&L {state.run_pnl:+.2f}")
            return "fail"
        notify(f"Run ended. Trades={state.run_trades}, wins={state.wins}, losses={state.losses}, draws={state.draws}, net={state.run_pnl:+.2f}")
        return "ok"
    finally:
        STOP.set()
        try:
            await iq.close()
        except Exception:
            pass


def main():
    mode = (os.environ.get("TR_MODE") or "dry").strip().lower()
    if mode != "dry":
        raise SystemExit("This feed-validation build is DRY ONLY. Set TR_MODE=dry; order modes are disabled.")
    try:
        duration = int(os.environ.get("TR_DURATION", "120"))
        minutes = int(os.environ.get("TR_MINUTES", "10"))
    except ValueError:
        raise SystemExit("TR_DURATION and TR_MINUTES must be integers")
    if duration not in ALLOWED_DURATIONS or not 1 <= minutes <= 345:
        raise SystemExit("duration must be 60/120/180 seconds and minutes 1-345")
    email, password = os.environ.get("IQ_EMAIL"), os.environ.get("IQ_PASS")
    if not email or not password:
        raise SystemExit("IQ_EMAIL and IQ_PASS environment secrets are required")
    for secret in (email, password, os.environ.get("TG_TOKEN"), os.environ.get("GITHUB_TOKEN")):
        register_secret(secret)
    if not CI and os.environ.get("SKIP_PIP") != "1" and not install_myiq_verified():
        raise SystemExit("pinned myiq install failed")
    if CI:
        signal.signal(signal.SIGTERM, lambda *_: STOP.set())
        signal.signal(signal.SIGINT, lambda *_: STOP.set())
    chat = os.environ.get("TG_CHAT")
    if chat and chat.isdigit() and chat.startswith("100") and len(chat) >= 12:
        chat = "-" + chat
    notify = notify_factory(os.environ.get("TG_TOKEN"), chat)
    initialize_log()
    log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=utc_now().isoformat(),
            status="RUN_START", note=f"mode={mode}; duration={duration}s; minutes={minutes}")
    try:
        status = asyncio.run(run(email, password, mode, duration, minutes, notify))
    except SafetyStop as exc:
        say("SAFETY STOP:", exc); status = "fail"
    except Exception as exc:
        say("FATAL:", type(exc).__name__, str(exc)[:200]); status = "fail"
    log_row(run_id=RUN_ID, strategy=STRATEGY, signal_utc=utc_now().isoformat(),
            status="RUN_END" if status == "ok" else "RUN_FAILED", note=f"exit_status={status}")
    say("Log:", LOG, "exists=", LOG.exists(), "bytes=", LOG.stat().st_size if LOG.exists() else 0)
    if status != "ok":
        raise SystemExit(1)

if __name__ == "__main__":
    main()
