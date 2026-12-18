#!/usr/bin/env python3
"""
IQ OTC Trend Rider DRY V1
Read-only market-data polling and simulated candle-proxy research ledger.

SAFETY:
- This program contains no order-placement, buy, sell, or account-switching calls.
- It never submits trades. All outcomes are simulated from subsequent candles.
- The simulated ledger is NOT broker execution or broker settlement.
"""
from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

import numpy as np
import pandas as pd

LOG = logging.getLogger("trend_rider_dry_v1")
PAYOUT = 0.84
STAKE = 1.00
EXPIRY_CANDLES = 2
TIMEFRAME_SECONDS = 60
REQUIRED_COLUMNS = ("timestamp", "open", "high", "low", "close")


@dataclass(frozen=True)
class Signal:
    timestamp: str
    direction: str
    entry_proxy: float
    ema20: float
    ema50: float
    rsi14: float
    adx14: float
    plus_di: float
    minus_di: float
    reason: str


def _as_epoch(value: Any) -> float:
    if isinstance(value, (int, float, np.integer, np.floating)):
        x = float(value)
        # IQ APIs may return milliseconds.
        return x / 1000.0 if x > 10_000_000_000 else x
    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return ts.timestamp()


def normalize_candles(raw: Any) -> pd.DataFrame:
    """Normalize common IQ candle dict/list responses to UTC OHLC rows."""
    if isinstance(raw, pd.DataFrame):
        frame = raw.copy()
    elif isinstance(raw, dict):
        if all(k in raw for k in ("open", "high", "low", "close")):
            frame = pd.DataFrame([raw])
        else:
            frame = pd.DataFrame(raw)
    else:
        frame = pd.DataFrame(list(raw or []))
    if frame.empty:
        raise ValueError("No candles returned by the market-data source.")

    aliases = {
        "from": "timestamp", "at": "timestamp", "time": "timestamp",
        "min": "low", "max": "high", "volume": "volume",
    }
    frame = frame.rename(columns={k: v for k, v in aliases.items() if k in frame.columns and v not in frame.columns})
    if "timestamp" not in frame.columns:
        if "id" in frame.columns:
            frame = frame.rename(columns={"id": "timestamp"})
        else:
            raise ValueError("Candle response has no timestamp/from/id field.")
    missing = [c for c in ("open", "high", "low", "close") if c not in frame.columns]
    if missing:
        raise ValueError(f"Candle response missing OHLC columns: {missing}")

    frame["timestamp"] = frame["timestamp"].map(_as_epoch)
    for col in ("open", "high", "low", "close"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    frame = frame.dropna(subset=["timestamp", "open", "high", "low", "close"])
    frame = frame.sort_values("timestamp").drop_duplicates("timestamp", keep="last").reset_index(drop=True)
    frame["timestamp_utc"] = pd.to_datetime(frame["timestamp"], unit="s", utc=True)
    if len(frame) < 60:
        raise ValueError(f"Need at least 60 candles for warm-up; received {len(frame)}.")
    return frame


def add_indicators(frame: pd.DataFrame) -> pd.DataFrame:
    d = frame.copy()
    close, high, low = d["close"], d["high"], d["low"]
    d["ema20"] = close.ewm(span=20, adjust=False).mean()
    d["ema50"] = close.ewm(span=50, adjust=False).mean()

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    rs = gain / loss.replace(0, np.nan)
    d["rsi14"] = 100 - (100 / (1 + rs))
    d.loc[(loss == 0) & (gain > 0), "rsi14"] = 100
    d.loc[(loss == 0) & (gain == 0), "rsi14"] = 50

    up = high.diff()
    down = -low.diff()
    plus_dm = pd.Series(np.where((up > down) & (up > 0), up, 0.0), index=d.index)
    minus_dm = pd.Series(np.where((down > up) & (down > 0), down, 0.0), index=d.index)
    tr = pd.concat([(high-low), (high-close.shift()).abs(), (low-close.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    plus_di = 100 * plus_dm.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / atr.replace(0, np.nan)
    minus_di = 100 * minus_dm.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / atr.replace(0, np.nan)
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    d["plus_di"] = plus_di
    d["minus_di"] = minus_di
    d["adx14"] = dx.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    return d


def rejection_candle(row: pd.Series, direction: str) -> bool:
    body = abs(float(row["close"]) - float(row["open"]))
    candle_range = float(row["high"]) - float(row["low"])
    if candle_range <= 0:
        return False
    lower_wick = min(row["open"], row["close"]) - row["low"]
    upper_wick = row["high"] - max(row["open"], row["close"])
    # Full-back rejection: rejection wick must dominate body and opposite wick.
    if direction == "CALL":
        return lower_wick >= max(body * 1.5, candle_range * 0.35) and row["close"] > row["open"]
    return upper_wick >= max(body * 1.5, candle_range * 0.35) and row["close"] < row["open"]


def generate_signal(indicators: pd.DataFrame, index: int) -> Optional[Signal]:
    """Evaluate a fully closed candle at index; no future candle is read."""
    if index < 55 or index >= len(indicators):
        return None
    r = indicators.iloc[index]
    # ADX must be >=20 and rise in at least two of the last three comparisons.
    adx_window = indicators["adx14"].iloc[index-3:index+1].dropna().to_numpy()
    if len(adx_window) < 4:
        return None
    rising_comparisons = int(np.sum(np.diff(adx_window) > 0))
    if not (r["adx14"] >= 20 and rising_comparisons >= 2):
        return None
    if not rejection_candle(r, "CALL") and (
        r["ema20"] > r["ema50"] and r["rsi14"] >= 50 and r["rsi14"] <= 70
        and r["plus_di"] > r["minus_di"]
    ):
        # Rejection is checked again below; this branch only avoids accidental
        # acceptance of a non-rejection candle.
        return None

    if (r["ema20"] > r["ema50"] and 50 <= r["rsi14"] <= 70
            and r["plus_di"] > r["minus_di"] and rejection_candle(r, "CALL")):
        direction = "CALL"
    elif (r["ema20"] < r["ema50"] and 30 <= r["rsi14"] <= 50
          and r["minus_di"] > r["plus_di"] and rejection_candle(r, "PUT")):
        direction = "PUT"
    else:
        return None

    return Signal(
        timestamp=r["timestamp_utc"].isoformat(),
        direction=direction,
        entry_proxy=float(r["close"]),
        ema20=float(r["ema20"]), ema50=float(r["ema50"]),
        rsi14=float(r["rsi14"]), adx14=float(r["adx14"]),
        plus_di=float(r["plus_di"]), minus_di=float(r["minus_di"]),
        reason="EMA20/50 + RSI14 + ADX14 rising + DI direction + rejection candle",
    )


def settle_proxy(signal: Signal, future: pd.DataFrame) -> dict[str, Any]:
    """Settle a simulated proxy after two complete candles, never a broker result."""
    if len(future) < EXPIRY_CANDLES:
        raise ValueError("Insufficient future candles for two-candle proxy expiry.")
    entry = float(future.iloc[0]["open"])
    expiry_close = float(future.iloc[EXPIRY_CANDLES - 1]["close"])
    if expiry_close == entry:
        outcome, pnl = "TIE", 0.0
    else:
        won = expiry_close > entry if signal.direction == "CALL" else expiry_close < entry
        outcome, pnl = ("WIN", STAKE * PAYOUT) if won else ("LOSS", -STAKE)
    return {
        "signal_timestamp_utc": signal.timestamp,
        "direction": signal.direction,
        "entry_proxy_open": entry,
        "expiry_proxy_close": expiry_close,
        "expiry_candles": EXPIRY_CANDLES,
        "stake_usd": STAKE,
        "payout_rate": PAYOUT,
        "outcome_proxy": outcome,
        "net_pnl_proxy_usd": round(pnl, 2),
        "settlement_type": "SIMULATED_CANDLE_PROXY_NOT_BROKER_SETTLEMENT",
    }


def run_backtest(frame: pd.DataFrame) -> list[dict[str, Any]]:
    d = add_indicators(frame)
    records = []
    i = 55
    while i < len(d) - EXPIRY_CANDLES:
        signal = generate_signal(d, i)
        if signal:
            records.append(settle_proxy(signal, d.iloc[i+1:i+1+EXPIRY_CANDLES]))
            i += EXPIRY_CANDLES
        else:
            i += 1
    return records


def write_csv(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(records[0]) if records else [
        "signal_timestamp_utc", "direction", "entry_proxy_open",
        "expiry_proxy_close", "expiry_candles", "stake_usd",
        "payout_rate", "outcome_proxy", "net_pnl_proxy_usd", "settlement_type"
    ]
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)


def connect_read_only():
    """Create the IQ client without invoking any trade/order method."""
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    if not email or not password:
        raise RuntimeError("Set IQ_EMAIL and IQ_PASS as GitHub Actions secrets.")
    try:
        from myiq import IQOption
    except Exception as exc:
        raise RuntimeError("Could not import IQOption from installed myiq package.") from exc
    # Constructor signature is deliberately isolated here because myiq releases
    # may differ. No order method is called anywhere in this program.
    try:
        client = IQOption(email, password)
    except TypeError:
        client = IQOption()
        if hasattr(client, "connect"):
            client.connect(email, password)
    return client


def poll_once(client: Any, active_id: int, limit: int = 150) -> pd.DataFrame:
    """Use the verified read-only polling call: get_candles(active_id, 60, limit)."""
    raw = client.get_candles(active_id, TIMEFRAME_SECONDS, limit)
    return normalize_candles(raw)


def main() -> int:
    parser = argparse.ArgumentParser(description="IQ OTC Trend Rider DRY V1 (no orders)")
    parser.add_argument("--mode", choices=("offline", "poll"), default="offline")
    parser.add_argument("--csv", type=Path, default=Path("data/candles.csv"),
                        help="Offline OHLC CSV with timestamp,open,high,low,close.")
    parser.add_argument("--active-id", type=int, default=int(os.getenv("IQ_ACTIVE_ID", "1861")))
    parser.add_argument("--output-dir", type=Path, default=Path("logs"))
    parser.add_argument("--poll-seconds", type=int, default=60)
    parser.add_argument("--cycles", type=int, default=1, help="Number of read-only polls.")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.mode == "offline":
        raw = pd.read_csv(args.csv)
        frame = normalize_candles(raw)
        records = run_backtest(frame)
        target = args.output_dir / "trend_rider_dry_v1_simulated_ledger.csv"
        write_csv(target, records)
        LOG.info("Completed offline candle-proxy analysis: %d simulated records -> %s", len(records), target)
        LOG.warning("These are simulated candle-proxy outcomes, not broker trades or settlements.")
        return 0

    client = connect_read_only()
    all_records: list[dict[str, Any]] = []
    for cycle in range(max(1, args.cycles)):
        frame = poll_once(client, args.active_id)
        LOG.info("Read-only poll %d: %d normalized candles; latest closed candle UTC=%s",
                 cycle + 1, len(frame), frame.iloc[-1]["timestamp_utc"].isoformat())
        # Exclude the newest candle because it may still be forming.
        closed = frame.iloc[:-1].reset_index(drop=True)
        d = add_indicators(closed)
        signal = generate_signal(d, len(d) - 1) if len(d) else None
        if signal:
            LOG.info("DRY SIGNAL ONLY: %s at %s; no order submitted.", signal.direction, signal.timestamp)
            all_records.append({
                "signal_timestamp_utc": signal.timestamp,
                "direction": signal.direction,
                "entry_proxy_open": "",
                "expiry_proxy_close": "",
                "expiry_candles": EXPIRY_CANDLES,
                "stake_usd": STAKE,
                "payout_rate": PAYOUT,
                "outcome_proxy": "PENDING_NOT_SETTLED",
                "net_pnl_proxy_usd": "",
                "settlement_type": "DRY_SIGNAL_ONLY_NO_ORDER",
            })
        else:
            LOG.info("No qualifying signal. No order submitted.")
        if cycle + 1 < args.cycles:
            time.sleep(max(5, args.poll_seconds))
    if all_records:
        write_csv(args.output_dir / "trend_rider_dry_v1_signals.csv", all_records)
    LOG.info("DRY run finished. Order count: 0.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
