#!/usr/bin/env python3
"""IQ Option OTC feed diagnostic v2 — READ ONLY / DRY ONLY.

No strategy evaluation, no payout filtering, no order submission, and no trade methods.
Catalogues: turbo (the intended Blitz catalogue) and binary (cross-check only).
Historical candles: IQOption.get_candles(active_id, 60, 10) when available,
                    otherwise documented fetch_candles(active_id=..., duration=60, total=10).
Realtime: documented IQOption.start_candles_stream(active_id=..., duration=60,
                                                   callback=...).
"""
from __future__ import annotations
import asyncio
import csv
import inspect
import json
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TARGET_ASSETS = ("USDZAR", "USDSGD", "USDHKD", "USDIDR", "USDPHP",
                 "EURUSD", "USDCHF", "NZDUSD", "GBPUSD", "USDJPY")
CATALOG_TYPES = ("turbo", "binary")
PREFIX = "front."
OTC_SUFFIX = "-otc"
INTERVAL_S = 60
HIST_COUNT = 10
FRESH_MAX_AGE_S = 120
REQUIRED_ADVANCES = 3  # three consecutive +60s advances = four minute observations

RUN_ID = os.environ.get("GITHUB_RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
OUT_DIR = Path("logs")
OUT_DIR.mkdir(parents=True, exist_ok=True)
LOG_PATH = OUT_DIR / f"iq_feed_diagnostic_v2_{RUN_ID}.csv"
FIELDS = [
    "run_id", "observed_utc", "row_type", "catalog_type", "pair", "asset_id",
    "catalog_name", "is_exact_otc", "source", "request_started_utc",
    "request_completed_utc", "request_ms", "candle_timestamp", "candle_utc",
    "open", "high", "low", "close", "server_timestamp", "candle_age_s",
    "freshness_status", "history_advance_streak", "stream_advance_streak",
    "healthy", "stream_updates", "comparison_status", "open_diff", "high_diff",
    "low_diff", "close_diff", "note",
]

class DiagnosticError(Exception):
    pass


def utc_iso(ts: float | int | None = None) -> str:
    dt = datetime.fromtimestamp(ts, timezone.utc) if ts is not None else datetime.now(timezone.utc)
    return dt.isoformat()


def log_row(**row: Any) -> None:
    exists = LOG_PATH.exists()
    with LOG_PATH.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore", restval="")
        if not exists:
            w.writeheader()
        clean = {k: (json.dumps(v, sort_keys=True, default=str) if isinstance(v, (dict, list, tuple)) else v)
                 for k, v in row.items()}
        w.writerow(clean)
        f.flush()
        os.fsync(f.fileno())


def as_dict(obj: Any) -> dict:
    if isinstance(obj, dict):
        return obj
    for method in ("model_dump", "dict"):
        fn = getattr(obj, method, None)
        if callable(fn):
            try:
                value = fn()
                if isinstance(value, dict):
                    return value
            except Exception:
                pass
    result = {}
    for key in ("id", "active_id", "name", "ticker", "from_time", "from", "time", "timestamp",
                "open", "close", "max", "min", "high", "low"):
        try:
            value = getattr(obj, key)
            if not callable(value):
                result[key] = value
        except Exception:
            pass
    return result


def normalize_epoch(value: Any) -> int:
    if isinstance(value, bool) or not math.isfinite(float(value)):
        raise DiagnosticError("invalid candle timestamp")
    stamp = int(float(value))
    if stamp > 10_000_000_000:
        stamp //= 1000
    if stamp < 1_500_000_000 or stamp > 3_000_000_000:
        raise DiagnosticError(f"timestamp outside Unix-seconds range: {stamp}")
    return stamp


def parse_candle(obj: Any) -> dict:
    d = as_dict(obj)
    # Some callback payloads wrap the candle in a `candle` member.
    nested_value = d.get("candle")
    if nested_value is not None and nested_value is not obj:
        nested = as_dict(nested_value)
        if nested:
            d = nested
    def pick(*keys):
        for k in keys:
            if k in d and d[k] is not None:
                return d[k]
        raise DiagnosticError(f"missing candle field; tried {keys}; got keys={list(d)[:20]}")
    t = normalize_epoch(pick("T", "from_time", "from", "from_", "time", "t", "timestamp"))
    o = float(pick("Open", "open")); h = float(pick("High", "high", "max"))
    l = float(pick("Low", "low", "min")); c = float(pick("Close", "close"))
    if not all(math.isfinite(x) for x in (o, h, l, c)):
        raise DiagnosticError("non-finite OHLC")
    if min(o, h, l, c) <= 0 or h < max(o, c) or l > min(o, c) or h < l:
        raise DiagnosticError("impossible OHLC")
    return {"T": t, "Open": o, "High": h, "Low": l, "Close": c}


def parse_candle_list(items: Any) -> list[dict]:
    if not isinstance(items, (list, tuple)):
        raise DiagnosticError(f"historical response is not a list: {type(items).__name__}")
    parsed = [parse_candle(x) for x in items]
    return sorted(parsed, key=lambda x: x["T"])


def catalog_entries(items: Any) -> list[tuple[str, int]]:
    entries = []
    iterable = items.items() if isinstance(items, dict) else items
    for item in iterable:
        try:
            if isinstance(items, dict):
                raw_id, detail = item
                d = as_dict(detail)
                raw_name = d.get("name") or d.get("ticker")
            else:
                d = as_dict(item)
                raw_id = d.get("active_id", d.get("id"))
                raw_name = d.get("name") or d.get("ticker")
                if raw_name is None and isinstance(item, (tuple, list)) and len(item) == 2:
                    raw_id, detail = item
                    d = as_dict(detail)
                    raw_name = d.get("name") or d.get("ticker")
            if raw_name and raw_id is not None:
                entries.append((str(raw_name).strip().lower(), int(raw_id)))
        except Exception:
            continue
    # Deduplicate exact (name,id) pairs while preserving order.
    return list(dict.fromkeys(entries))


def exact_otc_name(pair: str) -> str:
    return f"{PREFIX}{pair.lower()}{OTC_SUFFIX}"


def resolve_turbo_otc(catalogs: dict[str, list[tuple[str, int]]]) -> dict[str, int]:
    """Only exact OTC names in turbo qualify for the requested Blitz feed."""
    turbo = catalogs.get("turbo", [])
    result = {}
    for pair in TARGET_ASSETS:
        wanted = exact_otc_name(pair)
        matches = [(name, aid) for name, aid in turbo if name == wanted]
        for cat_type, entries in catalogs.items():
            for name, aid in entries:
                if pair.lower() in name:
                    exact = name == wanted
                    log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CATALOG_CANDIDATE",
                            catalog_type=cat_type, pair=pair, asset_id=aid, catalog_name=name,
                            is_exact_otc=exact, freshness_status="NOT_APPLICABLE",
                            note="exact requested OTC symbol" if exact else "candidate only; never substituted")
        if len(matches) == 1:
            name, aid = matches[0]
            result[pair] = aid
            log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CATALOG_MATCH",
                    catalog_type="turbo", pair=pair, asset_id=aid, catalog_name=name,
                    is_exact_otc=True, freshness_status="NOT_TESTED", note="selected exact Blitz/turbo OTC match")
        else:
            status = "CATALOG_AMBIGUOUS" if len(matches) > 1 else "CATALOG_MISSING"
            log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type=status,
                    catalog_type="turbo", pair=pair, catalog_name=wanted,
                    is_exact_otc=False, freshness_status="NOT_TESTED",
                    note=f"exact match count={len(matches)}; no alias fallback")
        if pair == "USDJPY":
            for cat_type in CATALOG_TYPES:
                candidates = [(n, a) for n, a in catalogs.get(cat_type, []) if "usdjpy" in n]
                log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="USDJPY_CATALOG_DIAGNOSTIC",
                        catalog_type=cat_type, pair="USDJPY", catalog_name=exact_otc_name("USDJPY"),
                        is_exact_otc=any(n == exact_otc_name("USDJPY") for n, _ in candidates),
                        note=f"USDJPY candidates={candidates}; exact OTC matches="
                             f"{[(n,a) for n,a in candidates if n == exact_otc_name('USDJPY')]} ")
    return result


def server_epoch(iq) -> tuple[int, str]:
    raw = iq.get_server_timestamp() if callable(getattr(iq, "get_server_timestamp", None)) else None
    if raw is None:
        return int(time.time()), "runner_utc_fallback"
    return normalize_epoch(raw), "iq_server"


async def get_historical(iq, aid: int) -> list[dict]:
    # Existing pinned myiq client exposes get_candles in the previous working script.
    fn = getattr(iq, "get_candles", None)
    if callable(fn):
        result = await asyncio.wait_for(fn(aid, INTERVAL_S, HIST_COUNT), timeout=20)
    else:
        # myiq 0.1.3 documented alternative; keyword names are from its PyPI API guide.
        fn = getattr(iq, "fetch_candles", None)
        if not callable(fn):
            raise DiagnosticError("neither get_candles nor fetch_candles is available")
        result = await asyncio.wait_for(fn(active_id=aid, duration=INTERVAL_S, total=HIST_COUNT), timeout=20)
    return parse_candle_list(result)


async def main_async(minutes: int) -> int:
    from myiq import IQOption
    iq = IQOption(os.environ["IQ_EMAIL"], os.environ["IQ_PASS"])
    latest_stream: dict[str, dict] = {}
    stream_updates = {p: 0 for p in TARGET_ASSETS}
    stream_received_utc = {p: "" for p in TARGET_ASSETS}
    stream_subscribed_utc = {p: "" for p in TARGET_ASSETS}
    stream_errors = {p: "" for p in TARGET_ASSETS}
    stream_started = {p: False for p in TARGET_ASSETS}
    history_last: dict[str, int] = {}
    stream_last: dict[str, int] = {}
    history_streak = {p: 0 for p in TARGET_ASSETS}
    stream_streak = {p: 0 for p in TARGET_ASSETS}
    healthy_once = {p: False for p in TARGET_ASSETS}
    healthy_current = {p: False for p in TARGET_ASSETS}
    comparison_last = {p: "NOT_COMPARED" for p in TARGET_ASSETS}
    selected: dict[str, int] = {}
    try:
        await asyncio.wait_for(iq.start(), timeout=60)
        capability = {}
        for method_name in ("get_actives", "get_candles", "fetch_candles", "start_candles_stream", "get_server_timestamp"):
            method = getattr(iq, method_name, None)
            if callable(method):
                try:
                    capability[method_name] = str(inspect.signature(method))
                except Exception:
                    capability[method_name] = "callable; signature unavailable"
        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="API_CAPABILITIES",
                freshness_status="NOT_APPLICABLE", note=capability)
        # Verify that a practice balance exists; no account switching and no trading.
        balances = await asyncio.wait_for(iq.get_balances(), timeout=20)
        demos = [as_dict(x) for x in balances if as_dict(x).get("type") == 4]
        if not demos:
            raise DiagnosticError("no practice/demo balance (type=4) found; diagnostic stopped")
        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="LOGIN_OK",
                freshness_status="NOT_APPLICABLE", note=f"practice balance count={len(demos)}; no balance change performed")

        catalogs = {}
        for cat_type in CATALOG_TYPES:
            try:
                raw = await asyncio.wait_for(iq.get_actives(cat_type), timeout=30)
                catalogs[cat_type] = catalog_entries(raw)
                log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CATALOG_READ_OK",
                        catalog_type=cat_type, freshness_status="NOT_APPLICABLE",
                        note=f"entries={len(catalogs[cat_type])}")
            except Exception as exc:
                catalogs[cat_type] = []
                log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CATALOG_READ_ERROR",
                        catalog_type=cat_type, freshness_status="NOT_APPLICABLE",
                        note=f"{type(exc).__name__}: {str(exc)[:180]}")
        selected = resolve_turbo_otc(catalogs)
        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="SELECTION_SUMMARY",
                freshness_status="NOT_TESTED", note=f"exact turbo OTC matches={selected}; count={len(selected)}/10")

        start_stream = getattr(iq, "start_candles_stream", None)
        if not callable(start_stream):
            log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="STREAM_API_UNAVAILABLE",
                    freshness_status="UNAVAILABLE", note="myiq client has no start_candles_stream method")
        for pair, aid in selected.items():
            def make_callback(asset_pair):
                def on_candle(payload):
                    try:
                        candle = parse_candle(payload)
                        latest_stream[asset_pair] = candle
                        stream_received_utc[asset_pair] = utc_iso()
                        stream_updates[asset_pair] += 1
                    except Exception as exc:
                        stream_errors[asset_pair] = f"{type(exc).__name__}: {str(exc)[:120]}"
                return on_candle
            if callable(start_stream):
                try:
                    stream_subscribed_utc[pair] = utc_iso()
                    result = start_stream(active_id=aid, duration=INTERVAL_S, callback=make_callback(pair))
                    if inspect.isawaitable(result):
                        await asyncio.wait_for(result, timeout=25)
                    stream_started[pair] = True
                    log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="STREAM_SUBSCRIBE_OK",
                            catalog_type="turbo", pair=pair, asset_id=aid,
                            catalog_name=exact_otc_name(pair), source="realtime_stream",
                            freshness_status="WAITING_FOR_FIRST_UPDATE", note="subscription call completed")
                except Exception as exc:
                    stream_errors[pair] = f"{type(exc).__name__}: {str(exc)[:150]}"
                    log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="STREAM_SUBSCRIBE_ERROR",
                            catalog_type="turbo", pair=pair, asset_id=aid,
                            catalog_name=exact_otc_name(pair), source="realtime_stream",
                            freshness_status="UNAVAILABLE", note=stream_errors[pair])

        # Observe immediately, then once per server minute. A feed is healthy only after
        # three consecutive exact +60-second timestamp advances on BOTH sources.
        end_at = time.monotonic() + minutes * 60
        last_sample_minute = None
        while time.monotonic() < end_at:
            server, clock_source = server_epoch(iq)
            skew = server - int(time.time())
            if abs(skew) > 120:
                raise DiagnosticError(f"broker/runner clock skew exceeds 120s: {skew}s")
            minute_start = server - server % 60
            if last_sample_minute != minute_start:
                last_sample_minute = minute_start
                for pair, aid in selected.items():
                    hist_fresh_this_sample = False
                    hist_timestamp_this_sample = None
                    req_start = utc_iso()
                    t0 = time.monotonic()
                    try:
                        hist = await get_historical(iq, aid)
                        req_end = utc_iso()
                        elapsed = round((time.monotonic() - t0) * 1000, 2)
                        closed = [c for c in hist if c["T"] < minute_start]
                        if not closed:
                            raise DiagnosticError("historical response contains no closed candle")
                        candle = closed[-1]
                        age = server - candle["T"]
                        fresh = (0 <= age < FRESH_MAX_AGE_S and candle["T"] == minute_start - 60)
                        hist_fresh_this_sample = fresh
                        hist_timestamp_this_sample = candle["T"]
                        prev = history_last.get(pair)
                        if prev is not None and candle["T"] == prev + 60:
                            history_streak[pair] += 1
                        elif prev is not None:
                            history_streak[pair] = 0
                        history_last[pair] = candle["T"]
                        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CANDLE_SAMPLE",
                                catalog_type="turbo", pair=pair, asset_id=aid,
                                catalog_name=exact_otc_name(pair), is_exact_otc=True, source="historical",
                                request_started_utc=req_start, request_completed_utc=req_end,
                                request_ms=elapsed, candle_timestamp=candle["T"], candle_utc=utc_iso(candle["T"]),
                                open=candle["Open"], high=candle["High"], low=candle["Low"], close=candle["Close"],
                                server_timestamp=server, candle_age_s=age,
                                freshness_status="HIST_FRESH" if fresh else "HIST_STALE_OR_LATE",
                                history_advance_streak=history_streak[pair], stream_updates=stream_updates[pair],
                                note=f"clock_source={clock_source}; required_closed_T={minute_start-60}")
                    except Exception as exc:
                        req_end = utc_iso()
                        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="HISTORICAL_FETCH_ERROR",
                                catalog_type="turbo", pair=pair, asset_id=aid,
                                catalog_name=exact_otc_name(pair), source="historical",
                                request_started_utc=req_start, request_completed_utc=req_end,
                                request_ms=round((time.monotonic()-t0)*1000, 2),
                                freshness_status="ERROR", note=f"{type(exc).__name__}: {str(exc)[:180]}")

                    live = latest_stream.get(pair)
                    if live is None:
                        live_status = "STREAM_NO_UPDATE" if stream_started[pair] else "STREAM_NOT_STARTED"
                        live_age = ""
                        stream_streak[pair] = 0
                    else:
                        live_age = server - live["T"]
                        live_fresh = 0 <= live_age < FRESH_MAX_AGE_S and live["T"] >= minute_start - 60
                        prev_live = stream_last.get(pair)
                        if prev_live is not None and live["T"] == prev_live + 60:
                            stream_streak[pair] += 1
                        elif prev_live is not None and live["T"] != prev_live:
                            stream_streak[pair] = 0
                        stream_last[pair] = live["T"]
                        live_status = "STREAM_FRESH" if live_fresh else "STREAM_STALE_OR_LATE"
                    stream_hist_aligned = (live is not None and hist_timestamp_this_sample is not None and
                                           live["T"] in (hist_timestamp_this_sample, hist_timestamp_this_sample + 60))
                    comparison_status = "NO_COMPARABLE_CANDLES"
                    diffs = {"Open": "", "High": "", "Low": "", "Close": ""}
                    if live is not None and hist_timestamp_this_sample is not None:
                        if live["T"] == hist_timestamp_this_sample:
                            for field in ("Open", "High", "Low", "Close"):
                                diffs[field] = round(live[field] - candle[field], 12)
                            tolerance = max(1e-8, abs(candle["Close"]) * 1e-8)
                            comparison_status = ("SAME_CANDLE_OHLC_WITHIN_TOLERANCE"
                                                 if max(abs(x) for x in diffs.values()) <= tolerance
                                                 else "SAME_CANDLE_OHLC_DIFFERENCE")
                        elif live["T"] == hist_timestamp_this_sample + 60:
                            comparison_status = "STREAM_ONE_MINUTE_AHEAD_EXPECTED"
                        else:
                            comparison_status = "TIMESTAMP_MISMATCH"
                    comparison_last[pair] = comparison_status
                    healthy = (hist_fresh_this_sample and stream_hist_aligned and
                               history_streak[pair] >= REQUIRED_ADVANCES and
                               stream_streak[pair] >= REQUIRED_ADVANCES and
                               live is not None and live_status == "STREAM_FRESH")
                    healthy_current[pair] = healthy
                    if healthy:
                        healthy_once[pair] = True
                    log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="CANDLE_SAMPLE",
                            catalog_type="turbo", pair=pair, asset_id=aid,
                            catalog_name=exact_otc_name(pair), is_exact_otc=True, source="realtime_stream",
                            candle_timestamp=live["T"] if live else "",
                            candle_utc=utc_iso(live["T"]) if live else "",
                            open=live["Open"] if live else "", high=live["High"] if live else "",
                            low=live["Low"] if live else "", close=live["Close"] if live else "",
                            request_started_utc=stream_subscribed_utc[pair],
                            request_completed_utc=stream_received_utc[pair],
                            server_timestamp=server, candle_age_s=live_age,
                            freshness_status=("STREAM_FRESH_ALIGNED" if live_status == "STREAM_FRESH" and stream_hist_aligned else live_status), history_advance_streak=history_streak[pair],
                            stream_advance_streak=stream_streak[pair], healthy=healthy,
                            stream_updates=stream_updates[pair], comparison_status=comparison_status,
                            open_diff=diffs["Open"], high_diff=diffs["High"],
                            low_diff=diffs["Low"], close_diff=diffs["Close"],
                            note=(stream_errors[pair] or f"history_stream_aligned={stream_hist_aligned}; clock_source={clock_source}"))
            # short sleep so stream callbacks can be processed; sampling remains minute-aligned
            await asyncio.sleep(min(1.0, max(0.1, 60 - (time.time() % 60) + 0.2)))

        for pair in TARGET_ASSETS:
            log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="FINAL_ASSET_STATUS",
                    catalog_type="turbo", pair=pair, asset_id=selected.get(pair, ""),
                    catalog_name=exact_otc_name(pair), is_exact_otc=pair in selected,
                    freshness_status=("HEALTHY_AT_END" if healthy_current[pair] else
                                      "PREVIOUSLY_HEALTHY_NOW_UNHEALTHY" if healthy_once[pair] else "NOT_PROVEN_HEALTHY"),
                    history_advance_streak=history_streak[pair], stream_advance_streak=stream_streak[pair],
                    healthy=healthy_current[pair], stream_updates=stream_updates[pair],
                    comparison_status=comparison_last[pair],
                    note="healthy requires >=3 consecutive +60s advances in both sources, fresh timestamps and aligned candle times")
        summary = {p: {"asset_id": selected.get(p), "healthy_at_end": healthy_current[p],
                       "healthy_ever": healthy_once[p], "history_streak": history_streak[p],
                       "stream_streak": stream_streak[p], "stream_updates": stream_updates[p],
                       "comparison": comparison_last[p], "stream_error": stream_errors[p]}
                   for p in TARGET_ASSETS}
        log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="RUN_END",
                freshness_status="COMPLETE", note=json.dumps(summary, sort_keys=True))
        print("DIAGNOSTIC COMPLETE", json.dumps(summary, sort_keys=True), flush=True)
        return 0
    finally:
        # Closing the authenticated websocket ends subscriptions. No order method is called.
        try:
            await iq.close()
        except Exception:
            pass


def main() -> None:
    if os.environ.get("TR_MODE", "dry").strip().lower() != "dry":
        raise SystemExit("READ-ONLY DIAGNOSTIC: only TR_MODE=dry is accepted")
    if not os.environ.get("IQ_EMAIL") or not os.environ.get("IQ_PASS"):
        raise SystemExit("IQ_EMAIL and IQ_PASS secrets are required")
    try:
        minutes = int(os.environ.get("TR_MINUTES", "10"))
    except ValueError:
        raise SystemExit("TR_MINUTES must be an integer")
    if not 5 <= minutes <= 15:
        raise SystemExit("TR_MINUTES must be between 5 and 15 for multi-minute advancement validation")
    log_row(run_id=RUN_ID, observed_utc=utc_iso(), row_type="RUN_START",
            freshness_status="NOT_TESTED", note=f"read_only=true; minutes={minutes}; no_order_path=true")
    code = asyncio.run(main_async(minutes))
    print(f"CSV: {LOG_PATH} ({LOG_PATH.stat().st_size} bytes)", flush=True)
    raise SystemExit(code)

if __name__ == "__main__":
    main()
