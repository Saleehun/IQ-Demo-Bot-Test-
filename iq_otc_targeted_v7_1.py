
#!/usr/bin/env python3
"""
IQ OTC Targeted Forex Realtime Verification V7.1

READ-ONLY diagnostic:
- No buy/sell calls.
- No order placement.
- No balance changes.
- Dynamically resolves OTC active IDs.
- Polls one-minute candles for five Forex OTC pairs.
- Checks timestamp freshness, candle advancement and OHLC updates.
- Saves CSV observations and a JSON summary.

Important:
This is a polling/candle-feed diagnostic. It does not prove raw
WebSocket subscription acknowledgements or internal dispatcher events.
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import inspect
import json
import logging
import math
import os
import re
import sys
import time

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

TARGETS = {
    "EURUSD_OTC": {"eurusdotc"},
    "GBPUSD_OTC": {"gbpusdotc"},
    "USDJPY_OTC": {"usdjpyotc"},
    "AUDUSD_OTC": {"audusdotc"},
    "EURJPY_OTC": {"eurjpyotc"},
}

LOG_DIR = Path("logs")

POLL_SECONDS = int(os.getenv("V71_POLL_SECONDS", "10"))
OBSERVATION_MINUTES = int(os.getenv("V71_MINUTES", "5"))

CANDLE_SECONDS = 60
CANDLE_COUNT = 3

# A candle timestamp may be slightly ahead due to server/client
# clock differences. More than 120 seconds old is stale.
MAX_AGE_SECONDS = 120
MAX_FUTURE_SECONDS = 10

ALLOWED_MINUTES = {3, 5, 10}

CSV_FIELDS = [
    "observed_at_utc",
    "instrument",
    "active_id",
    "status",
    "latest_candle_timestamp",
    "candle_age_seconds",
    "fresh",
    "timestamp_advanced",
    "ohlc_updated",
    "candle_count",
    "error",
]


# ---------------------------------------------------------
# LOGGING
# ---------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger("iq_otc_targeted_v7_1")


# ---------------------------------------------------------
# GENERAL HELPERS
# ---------------------------------------------------------

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_name(value: Any) -> str:
    """Normalize an instrument name for exact alias matching."""
    return re.sub(r"[^a-z0-9]", "", str(value).lower())


def epoch_seconds(value: Any) -> int:
    """
    Normalize Unix timestamps.

    Accepts seconds or milliseconds.
    Rejects fractional, invalid and implausible timestamps.
    """
    if isinstance(value, bool):
        raise ValueError("Boolean is not a valid timestamp")

    number = float(value)

    if not math.isfinite(number):
        raise ValueError("Timestamp is not finite")

    if not number.is_integer():
        raise ValueError("Fractional timestamp rejected")

    number = int(number)

    # Milliseconds are currently around 13 digits.
    if number > 10_000_000_000:
        number //= 1000

    if number < 1_000_000_000:
        raise ValueError("Timestamp is outside supported range")

    return number


def finite_number(value: Any, field: str) -> float:
    number = float(value)

    if not math.isfinite(number):
        raise ValueError(f"{field} is not finite")

    return number


def get_first(mapping: dict, names: tuple[str, ...]) -> Any:
    for name in names:
        if name in mapping:
            return mapping[name]

    raise KeyError(f"Missing fields: {names}")


# ---------------------------------------------------------
# CATALOGUE RESOLUTION
# ---------------------------------------------------------

def extract_catalogue_entries(catalogue: Any) -> list[tuple[str, Any]]:
    """
    Extract (instrument_name, active_id) entries from common
    dictionary/list catalogue formats.

    The function deliberately avoids guessing IDs from pair names.
    """

    entries: list[tuple[str, Any]] = []

    if isinstance(catalogue, dict):
        # Format: {"EURUSD-OTC": 123}
        for key, value in catalogue.items():
            if isinstance(value, (int, str)):
                entries.append((str(key), value))
                continue

            if isinstance(value, dict):
                name = (
                    value.get("name")
                    or value.get("symbol")
                    or value.get("active")
                    or key
                )

                active_id = (
                    value.get("active_id")
                    or value.get("activeId")
                    or value.get("id")
                    or value.get("instrument_id")
                )

                if active_id is not None:
                    entries.append((str(name), active_id))

        return entries

    if isinstance(catalogue, (list, tuple)):
        for item in catalogue:
            if not isinstance(item, dict):
                continue

            name = (
                item.get("name")
                or item.get("symbol")
                or item.get("active")
            )

            active_id = (
                item.get("active_id")
                or item.get("activeId")
                or item.get("id")
                or item.get("instrument_id")
            )

            if name is not None and active_id is not None:
                entries.append((str(name), active_id))

    return entries


def resolve_targets(catalogue: Any) -> dict[str, Any]:
    """
    Resolve the five requested OTC pairs using exact normalized names.

    Missing and ambiguous matches are not silently accepted.
    """

    entries = extract_catalogue_entries(catalogue)
    resolved: dict[str, Any] = {}

    for target, aliases in TARGETS.items():
        matches = []

        for name, active_id in entries:
            normalized = normalize_name(name)

            if normalized in aliases:
                matches.append((name, active_id))

        if len(matches) > 1:
            raise ValueError(
                f"Ambiguous catalogue match for {target}: {matches}"
            )

        if len(matches) == 1:
            resolved[target] = matches[0][1]

    return resolved


# ---------------------------------------------------------
# CANDLE NORMALIZATION
# ---------------------------------------------------------

def normalize_candles(raw_candles: Any) -> list[dict]:
    """
    Normalize IQ candle records into sorted OHLC observations.

    Supported timestamp keys:
    from, from_time, from_, time, t

    Supported OHLC keys:
    open/o, close/c, min/low/l, max/high/h
    """

    if not isinstance(raw_candles, (list, tuple)):
        raise ValueError("Candle response must be a list or tuple")

    normalized = []

    for candle in raw_candles:
        if not isinstance(candle, dict):
            raise ValueError("Candle record must be a dictionary")

        timestamp = epoch_seconds(
            get_first(
                candle,
                ("from", "from_time", "from_", "time", "t"),
            )
        )

        open_price = finite_number(
            get_first(candle, ("open", "o")),
            "open",
        )

        close_price = finite_number(
            get_first(candle, ("close", "c")),
            "close",
        )

        low_price = finite_number(
            get_first(candle, ("min", "low", "l")),
            "low",
        )

        high_price = finite_number(
            get_first(candle, ("max", "high", "h")),
            "high",
        )

        if min(open_price, close_price, low_price, high_price) <= 0:
            raise ValueError("OHLC prices must be positive")

        if low_price > high_price:
            raise ValueError("Low is greater than high")

        if low_price > min(open_price, close_price):
            raise ValueError("Low is above open/close")

        if high_price < max(open_price, close_price):
            raise ValueError("High is below open/close")

        normalized.append({
            "timestamp": timestamp,
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
        })

    normalized.sort(key=lambda item: item["timestamp"])

    timestamps = [item["timestamp"] for item in normalized]

    if len(timestamps) != len(set(timestamps)):
        raise ValueError("Duplicate candle timestamps detected")

    return normalized


def candle_signature(candle: dict) -> str:
    """
    Create an in-memory fingerprint for detecting OHLC changes.

    Raw OHLC prices are not written to the diagnostic CSV.
    """

    payload = "|".join(
        str(candle[key])
        for key in ("open", "high", "low", "close")
    )

    return hashlib.sha256(payload.encode()).hexdigest()


# ---------------------------------------------------------
# FRESHNESS
# ---------------------------------------------------------

def candle_age(timestamp: int, now: int | None = None) -> int:
    if now is None:
        now = int(time.time())

    return now - timestamp


def is_fresh(timestamp: int, now: int | None = None) -> bool:
    age = candle_age(timestamp, now)

    return (
        -MAX_FUTURE_SECONDS
        <= age
        <= MAX_AGE_SECONDS
    )


# ---------------------------------------------------------
# ASYNC / SYNC CLIENT COMPATIBILITY
# ---------------------------------------------------------

async def call_client(method, *args):
    """
    Support both synchronous and asynchronous client methods.

    Synchronous calls run in a worker thread so they do not block
    the asyncio polling loop.
    """

    if inspect.iscoroutinefunction(method):
        return await method(*args)

    result = await asyncio.to_thread(method, *args)

    if inspect.isawaitable(result):
        return await result

    return result


# ---------------------------------------------------------
# CSV OUTPUT
# ---------------------------------------------------------

def append_csv(path: Path, row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    exists = path.exists()

    with path.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=CSV_FIELDS,
        )

        if not exists:
            writer.writeheader()

        writer.writerow(row)


# ---------------------------------------------------------
# DIAGNOSTIC RUN
# ---------------------------------------------------------

async def run() -> int:

    if OBSERVATION_MINUTES not in ALLOWED_MINUTES:
        raise ValueError(
            f"V71_MINUTES must be one of {sorted(ALLOWED_MINUTES)}"
        )

    if not 5 <= POLL_SECONDS <= 30:
        raise ValueError("V71_POLL_SECONDS must be between 5 and 30")

    if os.getenv("TR_MODE", "").lower() != "dry":
        raise RuntimeError(
            "Safety stop: TR_MODE must be set to dry"
        )

    email = os.getenv("IQ_EMAIL")
    password = os.getenv("IQ_PASS")

    if not email or not password:
        raise RuntimeError(
            "Missing IQ_EMAIL or IQ_PASS GitHub secrets"
        )

    try:
        from myiq import IQOption
    except ImportError as exc:
        raise RuntimeError(
            "Cannot import IQOption from myiq"
        ) from exc

    run_id = os.getenv("GITHUB_RUN_ID", str(int(time.time())))
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    csv_path = LOG_DIR / f"iq_otc_targeted_v7_1_{run_id}.csv"
    summary_path = (
        LOG_DIR / f"iq_otc_targeted_v7_1_summary_{run_id}.json"
    )

    summary = {
        "version": "V7.1",
        "mode": "READ_ONLY",
        "started_at_utc": utc_now(),
        "observation_minutes": OBSERVATION_MINUTES,
        "poll_seconds": POLL_SECONDS,
        "targets": {},
        "catalogue_missing": [],
        "errors": [],
        "overall_status": "FAIL",
        "limitations": [
            "Candle polling only",
            "Raw WebSocket subscription acknowledgement not verified",
            "Internal event dispatcher not verified",
            "No trading or order placement performed",
        ],
    }

    for target in TARGETS:
        summary["targets"][target] = {
            "active_id": None,
            "observations": 0,
            "fresh_observations": 0,
            "timestamp_advances": 0,
            "ohlc_updates": 0,
            "errors": 0,
            "last_timestamp": None,
            "last_signature": None,
        }

    iq = IQOption(email, password)
    connected = False

    try:
        logger.info("connecting_to_iq_option")

        await asyncio.wait_for(
            call_client(iq.start),
            timeout=75,
        )

        connected = True
        logger.info("client_start_completed")

        logger.info("fetching_binary_catalogue")

        catalogue = await asyncio.wait_for(
            call_client(iq.get_actives, "binary"),
            timeout=45,
        )

        resolved = resolve_targets(catalogue)

        for target in TARGETS:
            if target not in resolved:
                summary["catalogue_missing"].append(target)
                logger.warning("target_missing: %s", target)
            else:
                active_id = resolved[target]
                summary["targets"][target]["active_id"] = str(active_id)
                logger.info(
                    "target_resolved: %s active_id=%s",
                    target,
                    active_id,
                )

        if not resolved:
            raise RuntimeError(
                "None of the five requested OTC pairs were resolved"
            )

        end_time = time.monotonic() + OBSERVATION_MINUTES * 60

        logger.info(
            "observation_started minutes=%s poll_seconds=%s",
            OBSERVATION_MINUTES,
            POLL_SECONDS,
        )

        while time.monotonic() < end_time:

            for target, active_id in resolved.items():

                state = summary["targets"][target]

                row = {
                    "observed_at_utc": utc_now(),
                    "instrument": target,
                    "active_id": str(active_id),
                    "status": "ERROR",
                    "latest_candle_timestamp": "",
                    "candle_age_seconds": "",
                    "fresh": False,
                    "timestamp_advanced": False,
                    "ohlc_updated": False,
                    "candle_count": 0,
                    "error": "",
                }

                try:
                    raw = await asyncio.wait_for(
                        call_client(
                            iq.get_candles,
                            active_id,
                            CANDLE_SECONDS,
                            CANDLE_COUNT,
                        ),
                        timeout=20,
                    )

                    candles = normalize_candles(raw)

                    if not candles:
                        raise ValueError("Empty candle response")

                    latest = candles[-1]
                    timestamp = latest["timestamp"]
                    signature = candle_signature(latest)

                    age = candle_age(timestamp)
                    fresh = is_fresh(timestamp)

                    previous_timestamp = state["last_timestamp"]
                    previous_signature = state["last_signature"]

                    advanced = (
                        previous_timestamp is not None
                        and timestamp > previous_timestamp
                    )

                    updated = (
                        previous_timestamp == timestamp
                        and previous_signature is not None
                        and signature != previous_signature
                    )

                    state["observations"] += 1

                    if fresh:
                        state["fresh_observations"] += 1

                    if advanced:
                        state["timestamp_advances"] += 1

                    if updated:
                        state["ohlc_updates"] += 1

                    state["last_timestamp"] = timestamp
                    state["last_signature"] = signature

                    row.update({
                        "status": "OK",
                        "latest_candle_timestamp": timestamp,
                        "candle_age_seconds": age,
                        "fresh": fresh,
                        "timestamp_advanced": advanced,
                        "ohlc_updated": updated,
                        "candle_count": len(candles),
                    })

                    logger.info(
                        "candle_observation pair=%s fresh=%s "
                        "age=%s advanced=%s updated=%s",
                        target,
                        fresh,
                        age,
                        advanced,
                        updated,
                    )

                except Exception as exc:
                    state["errors"] += 1
                    state["last_error"] = str(exc)
                    row["error"] = str(exc)

                    logger.exception(
                        "candle_fetch_failed pair=%s",
                        target,
                    )

                append_csv(csv_path, row)

            remaining = end_time - time.monotonic()

            if remaining > 0:
                await asyncio.sleep(min(POLL_SECONDS, remaining))

        # A pair passes only if it had fresh data and demonstrated
        # timestamp advancement or an OHLC update during observation.
        passing_targets = []

        for target, state in summary["targets"].items():
            passed = (
                state["observations"] > 0
                and state["fresh_observations"] > 0
                and (
                    state["timestamp_advances"] > 0
                    or state["ohlc_updates"] > 0
                )
            )

            state["status"] = "PASS" if passed else "FAIL"

            if passed:
                passing_targets.append(target)

        summary["passing_targets"] = passing_targets

        # Overall PASS means at least one target demonstrated changing,
        # fresh candle data. It does not mean all five pairs passed.
        summary["overall_status"] = (
            "PASS" if passing_targets else "FAIL"
        )

    except Exception as exc:
        summary["errors"].append(str(exc))
        logger.exception("diagnostic_failed")

    finally:
        summary["finished_at_utc"] = utc_now()
        summary["csv_file"] = str(csv_path)

        if connected:
            try:
                await asyncio.wait_for(
                    call_client(iq.close),
                    timeout=20,
                )
                logger.info("client_closed")
            except Exception as exc:
                summary["errors"].append(
                    f"Client close error: {exc}"
                )
                logger.exception("client_close_failed")

        summary_path.write_text(
            json.dumps(summary, indent=2),
            encoding="utf-8",
        )

        logger.info(
            "diagnostic_finished status=%s",
            summary["overall_status"],
        )

        logger.info("summary_file=%s", summary_path)
        logger.info("csv_file=%s", csv_path)

    return 0 if summary["overall_status"] == "PASS" else 2


if __name__ == "__main__":
    try:
        exit_code = asyncio.run(run())
    except KeyboardInterrupt:
        logger.warning("interrupted")
        exit_code = 130
    except Exception:
        logger.exception("fatal_error")
        exit_code = 2

    sys.exit(exit_code)
