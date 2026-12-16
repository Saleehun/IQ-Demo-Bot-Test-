
#!/usr/bin/env python3
"""
IQ OTC Targeted Forex Realtime Verification V7.1
Catalogue Inspection Replacement

READ-ONLY:
- No buy/sell calls.
- No order placement.
- No balance changes.
- Recursively inspects the binary catalogue.
- Resolves five requested Forex OTC pairs.
- Polls one-minute candles.
- Checks freshness and candle updates.
- Saves CSV observations and a JSON summary.

IMPORTANT:
This verifies candle polling only.
It does not prove raw WebSocket subscription
acknowledgements or internal dispatcher events.
"""

from __future__ import annotations

import argparse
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

from datetime import datetime, timezone
from pathlib import Path
from typing import Any


# =========================================================
# CONFIGURATION
# =========================================================

TARGETS = {
    "EURUSD_OTC": {"eurusdotc"},
    "GBPUSD_OTC": {"gbpusdotc"},
    "USDJPY_OTC": {"usdjpyotc"},
    "AUDUSD_OTC": {"audusdotc"},
    "EURJPY_OTC": {"eurjpyotc"},
}

LOG_DIR = Path("logs")

POLL_SECONDS = int(
    os.getenv("V71_POLL_SECONDS", "10")
)

OBSERVATION_MINUTES = int(
    os.getenv("V71_MINUTES", "5")
)

CANDLE_SECONDS = 60
CANDLE_COUNT = 3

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


# =========================================================
# LOGGING
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(
    "iq_otc_targeted_v7_1"
)


# =========================================================
# GENERAL HELPERS
# =========================================================

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_name(value: Any) -> str:
    return re.sub(
        r"[^a-z0-9]",
        "",
        str(value).lower()
    )


def is_otc_symbol(value: Any) -> bool:

    normalized = normalize_name(value)

    return (
        normalized.endswith("otc")
        and len(normalized) >= 9
    )


def epoch_seconds(value: Any) -> int:

    if isinstance(value, bool):
        raise ValueError(
            "Boolean is not a valid timestamp"
        )

    number = float(value)

    if not math.isfinite(number):
        raise ValueError(
            "Timestamp is not finite"
        )

    if not number.is_integer():
        raise ValueError(
            "Fractional timestamp rejected"
        )

    number = int(number)

    if number > 10_000_000_000:
        number //= 1000

    if number < 1_000_000_000:
        raise ValueError(
            "Timestamp outside supported range"
        )

    return number


def finite_number(value: Any, field: str) -> float:

    number = float(value)

    if not math.isfinite(number):
        raise ValueError(
            f"{field} is not finite"
        )

    return number


def get_first(
    mapping: dict,
    names: tuple[str, ...]
) -> Any:

    for name in names:

        if (
            name in mapping
            and mapping[name] is not None
        ):
            return mapping[name]

    raise KeyError(
        f"Missing fields: {names}"
    )


# =========================================================
# CATALOGUE INSPECTION
# =========================================================

NAME_KEYS = (
    "name",
    "symbol",
    "active_name",
    "instrument_name",
    "ticker",
    "underlying",
)

ID_KEYS = (
    "active_id",
    "activeId",
    "instrument_id",
    "instrumentId",
    "id",
)


def inspect_catalogue_structure(
    obj: Any,
    path: str = "root",
    depth: int = 0,
    max_depth: int = 5,
) -> None:

    """
    Log bounded catalogue structure.

    Does not dump the entire catalogue or arbitrary
    string values that could contain sensitive data.
    """

    if depth > max_depth:
        return

    if isinstance(obj, dict):

        keys = [
            str(k)
            for k in list(obj.keys())[:30]
        ]

        logger.info(
            "CATALOGUE_STRUCTURE path=%s "
            "type=dict key_count=%d keys=%s",
            path,
            len(obj),
            keys,
        )

        for key, value in list(obj.items())[:15]:

            key_text = str(key)

            normalized_key = normalize_name(
                key_text
            )

            if isinstance(
                value,
                (dict, list, tuple)
            ):

                inspect_catalogue_structure(
                    value,
                    f"{path}.{key_text[:60]}",
                    depth + 1,
                    max_depth,
                )

            elif (
                normalized_key
                in {
                    normalize_name(k)
                    for k in NAME_KEYS
                }
                and isinstance(value, str)
            ):

                normalized_value = normalize_name(
                    value
                )

                known_aliases = {
                    alias
                    for aliases in TARGETS.values()
                    for alias in aliases
                }

                if (
                    is_otc_symbol(value)
                    or any(
                        normalized_value.endswith(alias)
                        for alias in known_aliases
                    )
                ):

                    logger.info(
                        "CATALOGUE_CANDIDATE_NAME "
                        "path=%s.%s value=%s",
                        path,
                        key_text[:60],
                        value[:80],
                    )

    elif isinstance(obj, (list, tuple)):

        logger.info(
            "CATALOGUE_STRUCTURE path=%s "
            "type=%s length=%d",
            path,
            type(obj).__name__,
            len(obj),
        )

        for index, value in enumerate(obj[:8]):

            if isinstance(
                value,
                (dict, list, tuple)
            ):

                inspect_catalogue_structure(
                    value,
                    f"{path}[{index}]",
                    depth + 1,
                    max_depth,
                )

    else:

        logger.info(
            "CATALOGUE_STRUCTURE path=%s type=%s",
            path,
            type(obj).__name__,
        )


# =========================================================
# RECURSIVE CATALOGUE PARSER
# =========================================================

def extract_catalogue_entries(
    catalogue: Any
) -> list[tuple[str, Any]]:

    """
    Extract instrument names and active IDs.

    Supported common formats:

    [
        {"name": "EURUSD-OTC", "id": 123}
    ]

    {
        "EURUSD-OTC": 123
    }

    {
        "123": {
            "name": "EURUSD-OTC"
        }
    }

    Nested dictionaries and lists are also inspected.
    """

    entries = []

    seen = set()

    name_key_norms = {
        normalize_name(key)
        for key in NAME_KEYS
    }

    id_key_norms = {
        normalize_name(key)
        for key in ID_KEYS
    }

    def add(name, active_id):

        if name is None or active_id is None:
            return

        if isinstance(active_id, bool):
            return

        if isinstance(
            active_id,
            (dict, list, tuple)
        ):
            return

        name_text = str(name).strip()

        id_text = str(active_id).strip()

        if not name_text or not id_text:
            return

        marker = (
            normalize_name(name_text),
            id_text,
        )

        if marker not in seen:

            entries.append(
                (name_text, active_id)
            )

            seen.add(marker)

    def walk(
        node,
        parent_key=None,
        depth=0,
    ):

        if depth > 12:
            return

        if isinstance(node, (list, tuple)):

            for item in node:

                walk(
                    item,
                    None,
                    depth + 1,
                )

            return

        if not isinstance(node, dict):
            return

        name = None
        active_id = None

        # Find an explicit instrument name.

        for key, value in node.items():

            key_norm = normalize_name(key)

            if (
                key_norm in name_key_norms
                and isinstance(value, str)
                and value.strip()
            ):

                name = value.strip()
                break

        # Find an explicit active ID.

        for key, value in node.items():

            key_norm = normalize_name(key)

            if (
                key_norm in id_key_norms
                and value is not None
                and not isinstance(
                    value,
                    (dict, list, tuple, bool)
                )
            ):

                active_id = value
                break

        # Support dictionaries keyed by symbol.

        if (
            name is None
            and parent_key is not None
            and is_otc_symbol(parent_key)
        ):

            name = str(parent_key)

        if name is not None and active_id is not None:

            add(
                name,
                active_id
            )

        # Support numeric dictionary keys as IDs.

        if (
            name is not None
            and active_id is None
            and parent_key is not None
            and str(parent_key).isdigit()
        ):

            add(
                name,
                parent_key
            )

        for key, value in node.items():

            # Format: {"EURUSD-OTC": 1861}

            if (
                is_otc_symbol(key)
                and isinstance(value, (int, str))
                and str(value).strip().isdigit()
            ):

                add(
                    key,
                    value
                )

            if isinstance(
                value,
                (dict, list, tuple)
            ):

                walk(
                    value,
                    key,
                    depth + 1,
                )

    walk(catalogue)

    # Support catalogue objects with to_dict().

    if (
        not entries
        and hasattr(catalogue, "to_dict")
    ):

        try:

            converted = catalogue.to_dict()

            if converted is not catalogue:

                return extract_catalogue_entries(
                    converted
                )

        except Exception:

            pass

    return entries


# =========================================================
# TARGET RESOLUTION
# =========================================================

def resolve_targets(
    catalogue: Any
) -> dict[str, Any]:

    entries = extract_catalogue_entries(
        catalogue
    )

    resolved = {}

    for target, aliases in TARGETS.items():

        matches = {}

        for name, active_id in entries:

            normalized = normalize_name(name)

            if any(
                normalized == alias
                or normalized.endswith(alias)
                for alias in aliases
            ):

                matches[str(active_id)] = (
                    name,
                    active_id,
                )

        if len(matches) > 1:

            raise ValueError(
                f"Ambiguous catalogue match "
                f"for {target}: "
                f"{list(matches.values())}"
            )

        if len(matches) == 1:

            resolved[target] = next(
                iter(matches.values())
            )[1]

    return resolved


# =========================================================
# CANDLE NORMALIZATION
# =========================================================

def normalize_candles(
    raw_candles: Any
) -> list[dict]:

    if not isinstance(
        raw_candles,
        (list, tuple)
    ):

        raise ValueError(
            "Candle response must be a list or tuple"
        )

    normalized = []

    for candle in raw_candles:

        if not isinstance(candle, dict):

            raise ValueError(
                "Candle record must be a dictionary"
            )

        timestamp = epoch_seconds(
            get_first(
                candle,
                (
                    "from",
                    "from_time",
                    "from_",
                    "time",
                    "t",
                ),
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

        if min(
            open_price,
            close_price,
            low_price,
            high_price,
        ) <= 0:

            raise ValueError(
                "OHLC prices must be positive"
            )

        if low_price > high_price:

            raise ValueError(
                "Low is greater than high"
            )

        if low_price > min(
            open_price,
            close_price,
        ):

            raise ValueError(
                "Low is above open/close"
            )

        if high_price < max(
            open_price,
            close_price,
        ):

            raise ValueError(
                "High is below open/close"
            )

        normalized.append({
            "timestamp": timestamp,
            "open": open_price,
            "high": high_price,
            "low": low_price,
            "close": close_price,
        })

    normalized.sort(
        key=lambda item: item["timestamp"]
    )

    timestamps = [
        item["timestamp"]
        for item in normalized
    ]

    if len(timestamps) != len(set(timestamps)):

        raise ValueError(
            "Duplicate candle timestamps detected"
        )

    return normalized


def candle_signature(candle: dict) -> str:

    payload = "|".join(
        str(candle[key])
        for key in (
            "open",
            "high",
            "low",
            "close",
        )
    )

    return hashlib.sha256(
        payload.encode()
    ).hexdigest()


# =========================================================
# FRESHNESS
# =========================================================

def candle_age(
    timestamp: int,
    now: int | None = None
) -> int:

    if now is None:
        now = int(time.time())

    return now - timestamp


def is_fresh(
    timestamp: int,
    now: int | None = None
) -> bool:

    age = candle_age(timestamp, now)

    return (
        -MAX_FUTURE_SECONDS
        <= age
        <= MAX_AGE_SECONDS
    )


# =========================================================
# ASYNC / SYNC CLIENT COMPATIBILITY
# =========================================================

async def call_client(method, *args):

    if inspect.iscoroutinefunction(method):

        return await method(*args)

    result = await asyncio.to_thread(
        method,
        *args,
    )

    if inspect.isawaitable(result):

        return await result

    return result


# =========================================================
# CSV OUTPUT
# =========================================================

def append_csv(
    path: Path,
    row: dict
) -> None:

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    exists = path.exists()

    with path.open(
        "a",
        newline="",
        encoding="utf-8",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=CSV_FIELDS,
        )

        if not exists:
            writer.writeheader()

        writer.writerow(row)


# =========================================================
# OFFLINE SELF-TESTS
# =========================================================

def run_self_tests() -> int:

    sample_catalogue = {
        "instruments": [
            {
                "name": "EUR/USD-OTC",
                "active_id": 1861,
            },
            {
                "symbol": "GBPUSD_OTC",
                "id": 1867,
            },
            {
                "id": 1865,
                "name": "USDJPY-OTC",
            },
            {
                "instrument_name": "AUDUSD-OTC",
                "instrument_id": 1870,
            },
            {
                "name": "EURJPY-OTC",
                "activeId": 1864,
            },
        ]
    }

    expected = {
        "EURUSD_OTC": 1861,
        "GBPUSD_OTC": 1867,
        "USDJPY_OTC": 1865,
        "AUDUSD_OTC": 1870,
        "EURJPY_OTC": 1864,
    }

    assert (
        resolve_targets(sample_catalogue)
        == expected
    )

    mapping_catalogue = {
        "EURUSD-OTC": 1861
    }

    assert (
        resolve_targets(mapping_catalogue)
        == {"EURUSD_OTC": 1861}
    )

    numeric_key_catalogue = {
        "instruments": {
            "1861": {
                "name": "EURUSD-OTC"
            }
        }
    }

    assert (
        resolve_targets(numeric_key_catalogue)
        == {"EURUSD_OTC": 1861}
    )

    candles = normalize_candles([
        {
            "from": 1797408000,
            "open": 1.1,
            "close": 1.2,
            "min": 1.0,
            "max": 1.3,
        }
    ])

    assert len(candles) == 1

    assert (
        candles[0]["timestamp"]
        == 1797408000
    )

    assert is_fresh(
        1800000000,
        now=1800000000,
    )

    print(
        "SELF_TEST_PASS: catalogue parser, "
        "numeric-key parser, candle normalization, "
        "freshness"
    )

    return 0


# =========================================================
# MAIN DIAGNOSTIC
# =========================================================

async def run() -> int:

    if OBSERVATION_MINUTES not in ALLOWED_MINUTES:

        raise ValueError(
            f"V71_MINUTES must be one of "
            f"{sorted(ALLOWED_MINUTES)}"
        )

    if not 5 <= POLL_SECONDS <= 30:

        raise ValueError(
            "V71_POLL_SECONDS must be between 5 and 30"
        )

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

    run_id = os.getenv(
        "GITHUB_RUN_ID",
        str(int(time.time())),
    )

    LOG_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    csv_path = (
        LOG_DIR
        / f"iq_otc_targeted_v7_1_{run_id}.csv"
    )

    summary_path = (
        LOG_DIR
        / f"iq_otc_targeted_v7_1_summary_{run_id}.json"
    )

    summary = {
        "version": "V7.1-catalogue-inspection",
        "mode": "READ_ONLY",
        "started_at_utc": utc_now(),
        "observation_minutes": OBSERVATION_MINUTES,
        "poll_seconds": POLL_SECONDS,
        "targets": {},
        "catalogue_missing": [],
        "catalogue_entry_count": 0,
        "catalogue_entry_sample": [],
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

    iq = IQOption(
        email,
        password,
    )

    connected = False

    try:

        logger.info(
            "connecting_to_iq_option"
        )

        await asyncio.wait_for(
            call_client(iq.start),
            timeout=75,
        )

        connected = True

        logger.info(
            "client_start_completed"
        )

        logger.info(
            "fetching_binary_catalogue"
        )

        catalogue = await asyncio.wait_for(
            call_client(
                iq.get_actives,
                "binary",
            ),
            timeout=45,
        )

        # Inspect actual catalogue structure.

        logger.info(
            "inspecting_binary_catalogue_structure"
        )

        inspect_catalogue_structure(
            catalogue
        )

        # Extract and record a limited sample.

        entries = extract_catalogue_entries(
            catalogue
        )

        summary["catalogue_entry_count"] = len(
            entries
        )

        summary["catalogue_entry_sample"] = [
            {
                "name": name,
                "active_id": str(active_id),
            }
            for name, active_id in entries[:30]
        ]

        logger.info(
            "catalogue_entries_extracted "
            "count=%d sample=%s",
            len(entries),
            summary["catalogue_entry_sample"],
        )

        # Resolve requested instruments.

        resolved = resolve_targets(
            catalogue
        )

        for target in TARGETS:

            if target not in resolved:

                summary["catalogue_missing"].append(
                    target
                )

                logger.warning(
                    "target_missing: %s",
                    target,
                )

            else:

                active_id = resolved[target]

                summary["targets"][target][
                    "active_id"
                ] = str(active_id)

                logger.info(
                    "target_resolved: %s active_id=%s",
                    target,
                    active_id,
                )

        if not resolved:

            raise RuntimeError(
                "None of the five requested OTC pairs "
                "were resolved. Catalogue inspection "
                "has been saved in the summary."
            )

        # Begin candle polling.

        end_time = (
            time.monotonic()
            + OBSERVATION_MINUTES * 60
        )

        logger.info(
            "observation_started minutes=%s "
            "poll_seconds=%s",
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

                    candles = normalize_candles(
                        raw
                    )

                    if not candles:

                        raise ValueError(
                            "Empty candle response"
                        )

                    latest = candles[-1]

                    timestamp = latest["timestamp"]

                    signature = candle_signature(
                        latest
                    )

                    age = candle_age(
                        timestamp
                    )

                    fresh = is_fresh(
                        timestamp
                    )

                    previous_timestamp = (
                        state["last_timestamp"]
                    )

                    previous_signature = (
                        state["last_signature"]
                    )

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
                        "candle_observation pair=%s "
                        "fresh=%s age=%s advanced=%s "
                        "updated=%s",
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

                append_csv(
                    csv_path,
                    row,
                )

            remaining = (
                end_time - time.monotonic()
            )

            if remaining > 0:

                await asyncio.sleep(
                    min(
                        POLL_SECONDS,
                        remaining,
                    )
                )

        # Evaluate each resolved pair.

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

            state["status"] = (
                "PASS" if passed else "FAIL"
            )

            if passed:

                passing_targets.append(
                    target
                )

        summary["passing_targets"] = (
            passing_targets
        )

        # Overall PASS means at least one pair
        # demonstrated fresh changing candle data.

        summary["overall_status"] = (
            "PASS" if passing_targets else "FAIL"
        )

    except Exception as exc:

        summary["errors"].append(
            str(exc)
        )

        logger.exception(
            "diagnostic_failed"
        )

    finally:

        summary["finished_at_utc"] = utc_now()

        summary["csv_file"] = str(
            csv_path
        )

        if connected:

            try:

                await asyncio.wait_for(
                    call_client(iq.close),
                    timeout=20,
                )

                logger.info(
                    "client_closed"
                )

            except Exception as exc:

                summary["errors"].append(
                    f"Client close error: {exc}"
                )

                logger.exception(
                    "client_close_failed"
                )

        summary_path.write_text(
            json.dumps(
                summary,
                indent=2,
            ),
            encoding="utf-8",
        )

        logger.info(
            "diagnostic_finished status=%s",
            summary["overall_status"],
        )

        logger.info(
            "summary_file=%s",
            summary_path,
        )

        logger.info(
            "csv_file=%s",
            csv_path,
        )

    return (
        0
        if summary["overall_status"] == "PASS"
        else 2
    )


# =========================================================
# ENTRY POINT
# =========================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--self-test",
        action="store_true",
        help=(
            "Run offline parser and candle tests "
            "without connecting to IQ Option"
        ),
    )

    args = parser.parse_args()

    if args.self_test:

        sys.exit(
            run_self_tests()
        )

    try:

        exit_code = asyncio.run(
            run()
        )

    except KeyboardInterrupt:

        logger.warning(
            "interrupted"
        )

        exit_code = 130

    except Exception:

        logger.exception(
            "fatal_error"
        )

        exit_code = 2

    sys.exit(exit_code)
