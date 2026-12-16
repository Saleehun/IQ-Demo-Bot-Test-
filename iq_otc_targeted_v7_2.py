#!/usr/bin/env python3
"""V7.2 read-only IQ OTC candle payload inspection and processing verification."""
from __future__ import annotations
import asyncio, csv, json, logging, os, sys, time
from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from pathlib import Path

from iq_otc_targeted_v7_1 import (
    TARGETS, call_client, candle_signature, epoch_seconds, finite_number,
    inspect_catalogue_structure, resolve_targets,
)

LOG_DIR = Path("logs")
MINUTES = int(os.getenv("V72_MINUTES", "3"))
POLL_SECONDS = int(os.getenv("V72_POLL_SECONDS", "10"))
ALLOWED_MINUTES = {3, 5, 10}
TIME_KEYS = ("from", "from_time", "from_", "time", "timestamp", "t")
OPEN_KEYS = ("open", "o")
HIGH_KEYS = ("max", "high", "h")
LOW_KEYS = ("min", "low", "l")
CLOSE_KEYS = ("close", "c")
ALL_KEYS = TIME_KEYS + OPEN_KEYS + HIGH_KEYS + LOW_KEYS + CLOSE_KEYS
CSV_FIELDS = ["observed_at_utc", "instrument", "active_id", "status",
              "latest_candle_timestamp", "candle_age_seconds", "fresh",
              "timestamp_advanced", "ohlc_updated", "candle_count", "error"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("iq_otc_v7_2")

def now_utc():
    return datetime.now(timezone.utc).isoformat()

def type_name(obj):
    cls = type(obj)
    return f"{cls.__module__}.{cls.__name__}"

def bounded_repr(obj, limit=600):
    try:
        return repr(obj)[:limit]
    except Exception as exc:
        return f"<repr failed: {type_name(exc)}>"

def record_fields(record):
    """Extract only known public candle fields; never dump arbitrary object state."""
    if isinstance(record, Mapping):
        source = dict(record)
    elif callable(getattr(record, "_asdict", None)):
        source = dict(record._asdict())
    elif is_dataclass(record) and not isinstance(record, type):
        source = asdict(record)
    else:
        source = {}
        for key in ALL_KEYS:
            try:
                value = getattr(record, key)
            except Exception:
                continue
            if value is not None:
                source[key] = value
        if not source:
            try:
                attrs = vars(record)
            except Exception:
                attrs = {}
            if isinstance(attrs, dict):
                source = {k: attrs[k] for k in ALL_KEYS if k in attrs and attrs[k] is not None}
    if not source:
        raise TypeError(
            f"Unsupported candle record {type_name(record)}; no recognized public OHLC/time fields"
        )
    return source

def first_value(fields, aliases):
    for key in aliases:
        if key in fields and fields[key] is not None:
            return fields[key]
    raise KeyError(f"Missing required candle field; accepted names={aliases}")

def normalize_record(record):
    f = record_fields(record)
    ts = epoch_seconds(first_value(f, TIME_KEYS))
    o = finite_number(first_value(f, OPEN_KEYS), "open")
    h = finite_number(first_value(f, HIGH_KEYS), "high")
    lo = finite_number(first_value(f, LOW_KEYS), "low")
    c = finite_number(first_value(f, CLOSE_KEYS), "close")
    if min(o, h, lo, c) <= 0: raise ValueError("OHLC prices must be positive")
    if lo > h: raise ValueError("Low is greater than high")
    if lo > min(o, c): raise ValueError("Low is above open/close")
    if h < max(o, c): raise ValueError("High is below open/close")
    return {"timestamp": ts, "open": o, "high": h, "low": lo, "close": c}

def normalize_candles(raw):
    if not isinstance(raw, (list, tuple)):
        raise TypeError(f"Candle response container must be list/tuple, got {type_name(raw)}")
    candles = [normalize_record(item) for item in raw]
    candles.sort(key=lambda x: x["timestamp"])
    timestamps = [x["timestamp"] for x in candles]
    if len(timestamps) != len(set(timestamps)):
        raise ValueError("Duplicate candle timestamps detected")
    return candles

def inspect_payload(raw, pair):
    info = {"outer_type": type_name(raw), "outer_length": None, "records": []}
    try: info["outer_length"] = len(raw)
    except Exception: pass
    log.info("V72_PAYLOAD pair=%s outer_type=%s length=%s",
             pair, info["outer_type"], info["outer_length"])
    if isinstance(raw, (list, tuple)):
        for i, item in enumerate(raw[:2]):
            rec = {"index": i, "type": type_name(item), "repr": bounded_repr(item)}
            info["records"].append(rec)
            log.info("V72_RECORD pair=%s index=%d type=%s sample=%s",
                     pair, i, rec["type"], rec["repr"])
    else:
        info["sample"] = bounded_repr(raw)
        log.info("V72_RESPONSE_SAMPLE pair=%s sample=%s", pair, info["sample"])
    return info

def append_csv(path, row):
    path.parent.mkdir(parents=True, exist_ok=True)
    exists = path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        if not exists: w.writeheader()
        w.writerow(row)

def self_test():
    from collections import namedtuple
    from dataclasses import dataclass
    ts = 1790000000
    sample = {"from": ts, "open": 1.1, "max": 1.102, "min": 1.099, "close": 1.101}
    assert normalize_candles([sample])[0]["timestamp"] == ts
    NT = namedtuple("Candle", ["from_", "open", "max", "min", "close"])
    assert normalize_candles([NT(ts, 1.1, 1.102, 1.099, 1.101)])[0]["close"] == 1.101
    @dataclass
    class Data:
        from_: int
        open: float
        max: float
        min: float
        close: float
    assert normalize_candles([Data(ts, 1.1, 1.102, 1.099, 1.101)])[0]["low"] == 1.099
    class Obj:
        def __init__(self):
            self.from_, self.open, self.max, self.min, self.close = ts, 1.1, 1.102, 1.099, 1.101
    assert normalize_candles([Obj()])[0]["high"] == 1.102
    try: normalize_candles([(ts, 1.1, 1.102, 1.099, 1.101)])
    except TypeError: pass
    else: raise AssertionError("Unknown positional tuple must not be guessed")
    bad = dict(sample); bad["min"] = 1.105
    try: normalize_candles([bad])
    except ValueError: pass
    else: raise AssertionError("Invalid OHLC accepted")
    print("SELF_TEST_PASS: mapping, namedtuple, dataclass, object attributes, tuple rejection, OHLC")
    return 0

async def run():
    if MINUTES not in ALLOWED_MINUTES: raise ValueError(f"V72_MINUTES must be {sorted(ALLOWED_MINUTES)}")
    if not 5 <= POLL_SECONDS <= 30: raise ValueError("V72_POLL_SECONDS must be 5..30")
    if os.getenv("TR_MODE", "").lower() != "dry": raise RuntimeError("Safety stop: TR_MODE must be dry")
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    if not email or not password: raise RuntimeError("Missing IQ_EMAIL or IQ_PASS")
    from myiq import IQOption

    run_id = os.getenv("GITHUB_RUN_ID", str(int(time.time())))
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = LOG_DIR / f"iq_otc_v7_2_observations_{run_id}.csv"
    json_path = LOG_DIR / f"iq_otc_v7_2_summary_{run_id}.json"
    summary = {
        "version": "V7.2-candle-payload-and-processing",
        "mode": "READ_ONLY", "started_at_utc": now_utc(),
        "observation_minutes": MINUTES, "poll_seconds": POLL_SECONDS,
        "resolved_targets": {}, "missing_targets": [], "payload_inspection": {},
        "targets": {}, "overall_status": "FAIL",
        "limitations": [
            "Verifies the myiq get_candles polling ingestion path used here.",
            "Does not verify a separate internal event dispatcher unless the bot uses this same path.",
            "No orders, trading, or balance changes."
        ]
    }
    for pair in TARGETS:
        summary["targets"][pair] = {
            "observations": 0, "valid_observations": 0, "fresh_observations": 0,
            "timestamp_advances": 0, "ohlc_updates": 0, "errors": 0,
            "last_timestamp": None, "last_signature": None, "status": "FAIL"
        }

    iq = IQOption(email, password)
    connected = False
    try:
        log.info("V72 connecting_to_iq_option")
        await asyncio.wait_for(call_client(iq.start), timeout=75)
        connected = True
        log.info("V72 client_start_completed")
        catalogue = await asyncio.wait_for(call_client(iq.get_actives, "binary"), timeout=45)
        inspect_catalogue_structure(catalogue)
        resolved = resolve_targets(catalogue)
        summary["resolved_targets"] = {k: str(v) for k, v in resolved.items()}
        summary["missing_targets"] = sorted(set(TARGETS) - set(resolved))
        if summary["missing_targets"]:
            raise RuntimeError(f"Required OTC pairs missing: {summary['missing_targets']}")
        for pair, active_id in resolved.items():
            log.info("V72 target_resolved pair=%s active_id=%s", pair, active_id)

        inspected = set()
        deadline = time.monotonic() + MINUTES * 60
        log.info("V72 observation_started minutes=%s poll_seconds=%s", MINUTES, POLL_SECONDS)
        while time.monotonic() < deadline:
            for pair, active_id in resolved.items():
                state = summary["targets"][pair]
                row = {
                    "observed_at_utc": now_utc(), "instrument": pair, "active_id": str(active_id),
                    "status": "ERROR", "latest_candle_timestamp": "", "candle_age_seconds": "",
                    "fresh": False, "timestamp_advanced": False, "ohlc_updated": False,
                    "candle_count": 0, "error": ""
                }
                try:
                    raw = await asyncio.wait_for(
                        call_client(iq.get_candles, active_id, 60, 3), timeout=20
                    )
                    if pair not in inspected:
                        summary["payload_inspection"][pair] = inspect_payload(raw, pair)
                        inspected.add(pair)
                    candles = normalize_candles(raw)
                    if not candles: raise ValueError("Empty candle response")
                    latest = candles[-1]
                    ts = latest["timestamp"]
                    age = int(time.time()) - ts
                    fresh = -10 <= age <= 120
                    signature = candle_signature(latest)
                    old_ts, old_sig = state["last_timestamp"], state["last_signature"]
                    advanced = old_ts is not None and ts > old_ts
                    updated = old_ts == ts and old_sig is not None and signature != old_sig
                    state["observations"] += 1
                    state["valid_observations"] += 1
                    if fresh: state["fresh_observations"] += 1
                    if advanced: state["timestamp_advances"] += 1
                    if updated: state["ohlc_updates"] += 1
                    state["last_timestamp"], state["last_signature"] = ts, signature
                    row.update({
                        "status": "OK", "latest_candle_timestamp": ts,
                        "candle_age_seconds": age, "fresh": fresh,
                        "timestamp_advanced": advanced, "ohlc_updated": updated,
                        "candle_count": len(candles)
                    })
                    log.info(
                        "V72_CANDLE_PROCESSED pair=%s count=%d timestamp=%d age=%d "
                        "fresh=%s advanced=%s ohlc_updated=%s O=%.8f H=%.8f L=%.8f C=%.8f",
                        pair, len(candles), ts, age, fresh, advanced, updated,
                        latest["open"], latest["high"], latest["low"], latest["close"]
                    )
                except Exception as exc:
                    state["errors"] += 1
                    row["error"] = f"{type_name(exc)}: {exc}"
                    log.exception("V72_CANDLE_PROCESSING_FAILED pair=%s", pair)
                append_csv(csv_path, row)
            remaining = deadline - time.monotonic()
            if remaining > 0: await asyncio.sleep(min(POLL_SECONDS, remaining))

        all_pass = True
        for pair, state in summary["targets"].items():
            total = state["observations"] + state["errors"]
            success_ratio = state["valid_observations"] / total if total else 0
            fresh_ratio = state["fresh_observations"] / state["valid_observations"] if state["valid_observations"] else 0
            changed = state["timestamp_advances"] > 0 or state["ohlc_updates"] > 0
            passed = state["valid_observations"] >= 3 and success_ratio >= .90 and fresh_ratio >= .90 and changed
            state.update({
                "success_ratio": round(success_ratio, 4),
                "fresh_ratio": round(fresh_ratio, 4),
                "data_changed": changed,
                "status": "PASS" if passed else "FAIL"
            })
            if not passed: all_pass = False
        summary["overall_status"] = "PASS" if all_pass else "FAIL"
    except Exception as exc:
        summary.setdefault("errors", []).append(f"{type_name(exc)}: {exc}")
        log.exception("V72_DIAGNOSTIC_FAILED")
    finally:
        summary["finished_at_utc"] = now_utc()
        summary["csv_file"] = str(csv_path)
        if connected:
            try:
                await asyncio.wait_for(call_client(iq.close), timeout=20)
                log.info("V72 client_closed")
            except Exception as exc:
                summary.setdefault("errors", []).append(f"Client close: {type_name(exc)}: {exc}")
                log.exception("V72_CLIENT_CLOSE_FAILED")
        json_path.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
        log.info("V72_FINISHED status=%s summary=%s csv=%s",
                 summary["overall_status"], json_path, csv_path)
    return 0 if summary["overall_status"] == "PASS" else 2

if __name__ == "__main__":
    if "--self-test" in sys.argv:
        sys.exit(self_test())
    try:
        sys.exit(asyncio.run(run()))
    except KeyboardInterrupt:
        log.warning("V72 interrupted")
        sys.exit(130)
    except Exception:
        log.exception("V72 fatal error")
        sys.exit(2)
