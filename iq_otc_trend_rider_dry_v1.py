#!/usr/bin/env python3
"""
IQ OTC Trend Rider DRY V1 — corrected myiq 0.1.3 integration.

READ-ONLY SAFETY:
- Uses IQOption.start() for asynchronous authentication/connection.
- Uses IQOption.fetch_candles() for historical candle retrieval.
- Does not call buy_blitz, buy, sell, place_order, or any order API.
- Does not switch account balances.
- Signals and outcomes are research proxies, never broker executions.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import inspect
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

LOG = logging.getLogger("trend_rider_dry_v1")

PAYOUT = 0.84
STAKE = 1.00
EXPIRY_CANDLES = 2
TIMEFRAME_SECONDS = 60
MIN_CANDLES = 60
CONNECT_TIMEOUT_SECONDS = 45
CANDLE_TIMEOUT_SECONDS = 45
CLOSE_TIMEOUT_SECONDS = 10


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
        return x / 1000.0 if x > 10_000_000_000 else x

    ts = pd.Timestamp(value)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return ts.timestamp()


def _candle_to_mapping(item: Any) -> Any:
    """Convert supported model objects to plain dictionaries."""
    if isinstance(item, dict):
        return item
    if hasattr(item, "model_dump"):
        return item.model_dump()
    if hasattr(item, "dict"):
        return item.dict()
    return item


def normalize_candles(raw: Any) -> pd.DataFrame:
    """Normalize myiq Candle objects/dicts and common IQ OHLC responses."""
    if inspect.isawaitable(raw):
        raise TypeError(
            "normalize_candles received an un-awaited awaitable; "
            "await fetch_candles() first."
        )

    if isinstance(raw, pd.DataFrame):
        frame = raw.copy()
    elif isinstance(raw, dict):
        if all(k in raw for k in ("open", "high", "low", "close")):
            frame = pd.DataFrame([raw])
        else:
            frame = pd.DataFrame(raw)
    else:
        rows = [_candle_to_mapping(x) for x in (raw or [])]
        frame = pd.DataFrame(rows)

    if frame.empty:
        raise ValueError("IQ Option returned an empty candle response.")

    aliases = {
        "from": "timestamp",
        "at": "timestamp",
        "time": "timestamp",
        "min": "low",
        "max": "high",
        "volume": "volume",
    }
    frame = frame.rename(
        columns={
            old: new
            for old, new in aliases.items()
            if old in frame.columns and new not in frame.columns
        }
    )

    if "timestamp" not in frame.columns:
        if "id" in frame.columns:
            frame = frame.rename(columns={"id": "timestamp"})
        else:
            raise ValueError(
                "Candle response has no timestamp/from/id field."
            )

    missing = [
        name for name in ("open", "high", "low", "close")
        if name not in frame.columns
    ]
    if missing:
        raise ValueError(f"Candle response missing OHLC columns: {missing}")

    frame["timestamp"] = frame["timestamp"].map(_as_epoch)
    for name in ("open", "high", "low", "close"):
        frame[name] = pd.to_numeric(frame[name], errors="coerce")

    frame = frame.dropna(
        subset=["timestamp", "open", "high", "low", "close"]
    )
    frame = (
        frame.sort_values("timestamp")
        .drop_duplicates("timestamp", keep="last")
        .reset_index(drop=True)
    )
    frame["timestamp_utc"] = pd.to_datetime(
        frame["timestamp"], unit="s", utc=True
    )

    if len(frame) < MIN_CANDLES:
        raise ValueError(
            f"Need at least {MIN_CANDLES} candles for warm-up; "
            f"IQ Option returned {len(frame)}."
        )
    return frame


def add_indicators(frame: pd.DataFrame) -> pd.DataFrame:
    d = frame.copy()
    close, high, low = d["close"], d["high"], d["low"]

    d["ema20"] = close.ewm(span=20, adjust=False).mean()
    d["ema50"] = close.ewm(span=50, adjust=False).mean()

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(
        alpha=1 / 14, adjust=False, min_periods=14
    ).mean()
    loss = (-delta.clip(upper=0)).ewm(
        alpha=1 / 14, adjust=False, min_periods=14
    ).mean()
    rs = gain / loss.replace(0, np.nan)
    d["rsi14"] = 100 - (100 / (1 + rs))
    d.loc[(loss == 0) & (gain > 0), "rsi14"] = 100
    d.loc[(loss == 0) & (gain == 0), "rsi14"] = 50

    up, down = high.diff(), -low.diff()
    plus_dm = pd.Series(
        np.where((up > down) & (up > 0), up, 0.0), index=d.index
    )
    minus_dm = pd.Series(
        np.where((down > up) & (down > 0), down, 0.0), index=d.index
    )
    tr = pd.concat(
        [
            high - low,
            (high - close.shift()).abs(),
            (low - close.shift()).abs(),
        ],
        axis=1,
    ).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()

    plus_di = (
        100 * plus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
        / atr.replace(0, np.nan)
    )
    minus_di = (
        100 * minus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
        / atr.replace(0, np.nan)
    )
    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    d["plus_di"] = plus_di
    d["minus_di"] = minus_di
    d["adx14"] = dx.ewm(
        alpha=1 / 14, adjust=False, min_periods=14
    ).mean()
    return d


def rejection_candle(row: pd.Series, direction: str) -> bool:
    body = abs(float(row["close"]) - float(row["open"]))
    candle_range = float(row["high"]) - float(row["low"])
    if candle_range <= 0:
        return False

    lower_wick = min(row["open"], row["close"]) - row["low"]
    upper_wick = row["high"] - max(row["open"], row["close"])

    if direction == "CALL":
        return (
            lower_wick >= max(body * 1.5, candle_range * 0.35)
            and row["close"] > row["open"]
        )
    if direction == "PUT":
        return (
            upper_wick >= max(body * 1.5, candle_range * 0.35)
            and row["close"] < row["open"]
        )
    return False


def generate_signal(
    indicators: pd.DataFrame, index: int
) -> Optional[Signal]:
    if index < 55 or index >= len(indicators):
        return None

    r = indicators.iloc[index]
    adx_window = (
        indicators["adx14"].iloc[index - 3:index + 1].dropna().to_numpy()
    )
    if len(adx_window) < 4:
        return None

    rising_comparisons = int(np.sum(np.diff(adx_window) > 0))
    if not (r["adx14"] >= 20 and rising_comparisons >= 2):
        return None

    if (
        r["ema20"] > r["ema50"]
        and 50 <= r["rsi14"] <= 70
        and r["plus_di"] > r["minus_di"]
        and rejection_candle(r, "CALL")
    ):
        direction = "CALL"
    elif (
        r["ema20"] < r["ema50"]
        and 30 <= r["rsi14"] <= 50
        and r["minus_di"] > r["plus_di"]
        and rejection_candle(r, "PUT")
    ):
        direction = "PUT"
    else:
        return None

    return Signal(
        timestamp=r["timestamp_utc"].isoformat(),
        direction=direction,
        entry_proxy=float(r["close"]),
        ema20=float(r["ema20"]),
        ema50=float(r["ema50"]),
        rsi14=float(r["rsi14"]),
        adx14=float(r["adx14"]),
        plus_di=float(r["plus_di"]),
        minus_di=float(r["minus_di"]),
        reason=(
            "EMA20/50 + RSI14 + ADX14 rising + DI direction "
            "+ rejection candle"
        ),
    )


def settle_proxy(signal: Signal, future: pd.DataFrame) -> dict[str, Any]:
    if len(future) < EXPIRY_CANDLES:
        raise ValueError(
            "Insufficient future candles for two-candle proxy expiry."
        )

    entry = float(future.iloc[0]["open"])
    expiry_close = float(future.iloc[EXPIRY_CANDLES - 1]["close"])

    if expiry_close == entry:
        outcome, pnl = "TIE", 0.0
    else:
        won = (
            expiry_close > entry
            if signal.direction == "CALL"
            else expiry_close < entry
        )
        outcome, pnl = (
            ("WIN", STAKE * PAYOUT) if won else ("LOSS", -STAKE)
        )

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
    records: list[dict[str, Any]] = []
    i = 55
    while i < len(d) - EXPIRY_CANDLES:
        signal = generate_signal(d, i)
        if signal:
            records.append(
                settle_proxy(
                    signal, d.iloc[i + 1:i + 1 + EXPIRY_CANDLES]
                )
            )
            i += EXPIRY_CANDLES
        else:
            i += 1
    return records


def write_csv(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(records[0]) if records else [
        "signal_timestamp_utc", "direction", "entry_proxy_open",
        "expiry_proxy_close", "expiry_candles", "stake_usd",
        "payout_rate", "outcome_proxy", "net_pnl_proxy_usd",
        "settlement_type",
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(records)


def configure_logging(output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    log_path = output_dir / "trend_rider_dry_v1_run.log"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(log_path, encoding="utf-8"),
        ],
        force=True,
    )
    LOG.info("Diagnostic log initialized: %s", log_path)


def create_read_only_client():
    """Construct the documented async myiq client; no account switching."""
    email = os.getenv("IQ_EMAIL")
    password = os.getenv("IQ_PASS")
    if not email or not password:
        raise RuntimeError("IQ_EMAIL and IQ_PASS GitHub secrets are required.")

    try:
        from myiq import IQOption
    except Exception as exc:
        raise RuntimeError(
            "Unable to import IQOption from installed myiq package."
        ) from exc

    return IQOption(email, password)


async def _await_with_timeout(awaitable: Any, timeout: int, label: str) -> Any:
    if not inspect.isawaitable(awaitable):
        raise TypeError(
            f"myiq {label} returned a non-awaitable value; "
            "the installed API does not match the expected async interface."
        )
    try:
        return await asyncio.wait_for(awaitable, timeout=timeout)
    except asyncio.TimeoutError as exc:
        raise TimeoutError(
            f"Timed out after {timeout}s during myiq {label}."
        ) from exc


async def poll_once_async(
    client: Any,
    active_id: int,
    limit: int = 150,
    timeout_seconds: int = CANDLE_TIMEOUT_SECONDS,
) -> pd.DataFrame:
    """Fetch candles using myiq 0.1.3's documented async method."""
    fetch = getattr(client, "fetch_candles", None)
    if not callable(fetch):
        raise RuntimeError(
            "Installed myiq client has no fetch_candles() method. "
            "Expected myiq 0.1.3 API."
        )

    LOG.info(
        "Requesting candles: active_id=%s duration=%ss total=%s",
        active_id, TIMEFRAME_SECONDS, limit,
    )
    raw_awaitable = fetch(
        active_id=active_id,
        duration=TIMEFRAME_SECONDS,
        total=limit,
    )
    raw = await _await_with_timeout(
        raw_awaitable, timeout_seconds, "fetch_candles()"
    )
    LOG.info("Candle API returned %s rows.", len(raw) if raw is not None else 0)
    return normalize_candles(raw)


async def close_client_safely(client: Any) -> None:
    close = getattr(client, "close", None)
    if not callable(close):
        LOG.warning("Client exposes no close() method; shutdown skipped.")
        return
    try:
        result = close()
        if inspect.isawaitable(result):
            await asyncio.wait_for(result, timeout=CLOSE_TIMEOUT_SECONDS)
        LOG.info("IQ Option client closed cleanly.")
    except Exception as exc:
        LOG.warning("Client shutdown raised %s: %s", type(exc).__name__, exc)


async def run_poll_mode(args: argparse.Namespace) -> int:
    client = create_read_only_client()
    started = False
    records: list[dict[str, Any]] = []

    try:
        start = getattr(client, "start", None)
        if not callable(start):
            raise RuntimeError(
                "Installed myiq client has no start() method; "
                "expected async authentication lifecycle."
            )

        LOG.info("Starting IQ Option async authentication/WebSocket session.")
        await _await_with_timeout(
            start(), CONNECT_TIMEOUT_SECONDS, "start()"
        )
        started = True
        LOG.info("myiq start() completed; connection startup returned.")

        for cycle in range(max(1, args.cycles)):
            frame = await poll_once_async(
                client,
                args.active_id,
                limit=args.limit,
                timeout_seconds=args.candle_timeout,
            )

            LOG.info(
                "Poll %d complete: %d candles; latest UTC=%s",
                cycle + 1,
                len(frame),
                frame.iloc[-1]["timestamp_utc"].isoformat(),
            )

            # The newest row may still be forming; never signal on it.
            closed = frame.iloc[:-1].reset_index(drop=True)
            indicators = add_indicators(closed)
            signal = (
                generate_signal(indicators, len(indicators) - 1)
                if len(indicators) else None
            )

            if signal:
                LOG.info(
                    "DRY SIGNAL ONLY: direction=%s timestamp=%s; "
                    "NO ORDER SUBMITTED.",
                    signal.direction, signal.timestamp,
                )
                records.append({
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
                await asyncio.sleep(max(5, args.poll_seconds))

        if records:
            target = args.output_dir / "trend_rider_dry_v1_signals.csv"
            write_csv(target, records)
            LOG.info("Saved %d dry signal records to %s", len(records), target)

        LOG.info("DRY polling completed. Order count: 0.")
        return 0

    except Exception:
        LOG.exception(
            "DRY polling failed. started=%s; no order methods were called.",
            started,
        )
        raise
    finally:
        await close_client_safely(client)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="IQ OTC Trend Rider DRY V1 — read-only, no orders"
    )
    parser.add_argument(
        "--mode", choices=("offline", "poll"), default="offline"
    )
    parser.add_argument(
        "--csv", type=Path, default=Path("data/candles.csv")
    )
    parser.add_argument(
        "--active-id", type=int,
        default=int(os.getenv("IQ_ACTIVE_ID", "1861")),
    )
    parser.add_argument("--output-dir", type=Path, default=Path("logs"))
    parser.add_argument("--poll-seconds", type=int, default=60)
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--limit", type=int, default=150)
    parser.add_argument(
        "--candle-timeout", type=int,
        default=CANDLE_TIMEOUT_SECONDS,
    )
    return parser


def main() -> int:
    args = build_parser().parse_args()
    configure_logging(args.output_dir)

    if args.mode == "offline":
        try:
            raw = pd.read_csv(args.csv)
            frame = normalize_candles(raw)
            records = run_backtest(frame)
            target = (
                args.output_dir / "trend_rider_dry_v1_simulated_ledger.csv"
            )
            write_csv(target, records)
            LOG.info(
                "Offline candle-proxy analysis complete: "
                "%d simulated records -> %s",
                len(records), target,
            )
            LOG.warning(
                "These are simulated candle-proxy outcomes, "
                "not broker trades or settlements."
            )
            return 0
        except Exception:
            LOG.exception("Offline analysis failed.")
            raise

    return asyncio.run(run_poll_mode(args))


if __name__ == "__main__":
    raise SystemExit(main())
