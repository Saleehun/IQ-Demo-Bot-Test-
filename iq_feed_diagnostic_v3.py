#!/usr/bin/env python3
"""IQ Option OTC feed diagnostic v3 — READ ONLY / DRY ONLY.

Purpose: inspect the installed myiq implementation and independently observe
three realtime delivery paths: async candle callback, documented dispatcher
listener, and documented raw WebSocket message hook. No order methods are used.

This is a controlled probe of EURUSD OTC (asset 76) only. It does not assume
that the current GitHub README exactly matches the pinned PyPI wheel; it records
runtime source/signatures from the installed wheel before subscribing.
"""
from __future__ import annotations
import asyncio
import csv
import inspect
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PAIR = "EURUSD"
ASSET_ID = 76
CATALOG_NAME = "front.eurusd-otc"
DURATION = 60
RUN_ID = os.environ.get("GITHUB_RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
OUT = Path("logs")
OUT.mkdir(parents=True, exist_ok=True)
CSV_PATH = OUT / f"iq_feed_diagnostic_v3_{RUN_ID}.csv"
SOURCE_PATH = OUT / f"myiq_runtime_source_v3_{RUN_ID}.txt"
FIELDS = ["run_id", "observed_utc", "row_type", "pair", "asset_id", "source", "event_name", "message_keys", "candle_timestamp", "candle_utc", "open", "high", "low", "close", "detail"]


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def emit(row_type: str, **kwargs: Any) -> None:
    exists = CSV_PATH.exists()
    with CSV_PATH.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        row = {"run_id": RUN_ID, "observed_utc": now(), "row_type": row_type, **kwargs}
        writer.writerow({k: json.dumps(v, sort_keys=True, default=str) if isinstance(v, (dict, list, tuple)) else v for k, v in row.items()})
        f.flush()
        os.fsync(f.fileno())


def safe_keys(obj: Any) -> str:
    if isinstance(obj, dict):
        return ",".join(sorted(str(k) for k in obj.keys())[:40])
    return type(obj).__name__


def candle_fields(obj: Any) -> dict[str, Any] | None:
    """Extract only candle-like fields; never serialize arbitrary broker messages."""
    try:
        if not isinstance(obj, dict):
            if hasattr(obj, "model_dump"):
                obj = obj.model_dump()
            elif hasattr(obj, "dict"):
                obj = obj.dict()
            else:
                obj = vars(obj)
        if "candle" in obj and isinstance(obj["candle"], dict):
            obj = obj["candle"]
        aliases = {
            "t": ("T", "from_time", "from", "from_", "time", "t", "timestamp"),
            "open": ("Open", "open"), "high": ("High", "high", "max"),
            "low": ("Low", "low", "min"), "close": ("Close", "close"),
        }
        found = {}
        for out, keys in aliases.items():
            for key in keys:
                if key in obj and obj[key] is not None:
                    found[out] = obj[key]
                    break
        if len(found) != 5:
            return None
        stamp = int(float(found["t"]))
        if stamp > 10_000_000_000:
            stamp //= 1000
        dt = datetime.fromtimestamp(stamp, timezone.utc).isoformat()
        vals = {k: float(found[k]) for k in ("open", "high", "low", "close")}
        return {"candle_timestamp": stamp, "candle_utc": dt, **vals}
    except Exception:
        return None


def write_runtime_source(iq: Any) -> None:
    targets = [
        ("IQOption.start_candles_stream", getattr(iq, "start_candles_stream", None)),
        ("IQOption.get_candles", getattr(iq, "get_candles", None)),
        ("IQOption.fetch_candles", getattr(iq, "fetch_candles", None)),
        ("Dispatcher.add_listener", getattr(getattr(iq, "dispatcher", None), "add_listener", None)),
        ("WebSocket class", type(getattr(iq, "ws", None))),
    ]
    with SOURCE_PATH.open("w", encoding="utf-8") as f:
        f.write(f"run_id={RUN_ID}\npython={os.sys.version}\n")
        try:
            import myiq
            f.write(f"myiq_module={getattr(myiq, '__file__', None)}\n")
            f.write(f"myiq_version={getattr(myiq, '__version__', 'not exposed')}\n")
        except Exception as exc:
            f.write(f"myiq_metadata_error={type(exc).__name__}: {exc}\n")
        for label, target in targets:
            f.write("\n" + "=" * 88 + f"\n{label}\n")
            if target is None:
                f.write("NOT PRESENT\n")
                continue
            try:
                f.write(f"signature={inspect.signature(target)}\n")
            except Exception as exc:
                f.write(f"signature_error={type(exc).__name__}: {exc}\n")
            try:
                f.write(inspect.getsource(target)[:30000] + "\n")
            except Exception as exc:
                f.write(f"source_unavailable={type(exc).__name__}: {exc}\n")
        ws = getattr(iq, "ws", None)
        if ws is not None:
            f.write("\n" + "=" * 88 + "\nWebSocket relevant attributes\n")
            f.write("class=" + str(type(ws)) + "\n")
            f.write("attributes=" + ", ".join(sorted(x for x in dir(ws) if any(s in x.lower() for s in ("message", "send", "hook", "ws", "socket")))) + "\n")
            for name in ("on_message_hook", "send", "_on_message", "on_message"):
                obj = getattr(ws, name, None)
                if callable(obj):
                    try:
                        f.write(f"\n{name} signature={inspect.signature(obj)}\n")
                        f.write(inspect.getsource(obj)[:15000] + "\n")
                    except Exception:
                        pass


async def main_async(minutes: int) -> None:
    from myiq import IQOption
    iq = IQOption(os.environ["IQ_EMAIL"], os.environ["IQ_PASS"])
    callback_count = 0
    dispatcher_count = 0
    raw_count = 0
    callback_last = None
    dispatcher_last = None
    raw_names: dict[str, int] = {}

    try:
        await asyncio.wait_for(iq.start(), timeout=60)
        write_runtime_source(iq)
        emit("RUNTIME_SOURCE_CAPTURED", source="inspect", detail=str(SOURCE_PATH))

        # Hook the documented raw-message tap. Record only event names and keys;
        # never dump full broker messages, authentication data, or account data.
        ws = getattr(iq, "ws", None)
        if ws is not None and hasattr(ws, "on_message_hook"):
            def raw_hook(msg: Any) -> None:
                nonlocal raw_count
                raw_count += 1
                name = str(msg.get("name", "<no-name>")) if isinstance(msg, dict) else type(msg).__name__
                raw_names[name] = raw_names.get(name, 0) + 1
                keys = safe_keys(msg)
                candle = candle_fields(msg)
                emit("RAW_WS_MESSAGE", source="websocket_hook", event_name=name,
                     message_keys=keys, **(candle or {}),
                     detail="candle_like=true" if candle else "metadata_only; payload redacted")
            ws.on_message_hook = raw_hook
            emit("RAW_HOOK_ATTACHED", source="websocket_hook", detail="on_message_hook assigned")
        else:
            emit("RAW_HOOK_UNAVAILABLE", source="websocket_hook", detail="ws.on_message_hook attribute not exposed")

        dispatcher = getattr(iq, "dispatcher", None)
        if dispatcher is not None and callable(getattr(dispatcher, "add_listener", None)):
            def dispatcher_listener(msg: Any) -> None:
                nonlocal dispatcher_count, dispatcher_last
                dispatcher_count += 1
                dispatcher_last = candle_fields(msg)
                emit("DISPATCHER_EVENT", source="dispatcher:candle-generated",
                     event_name="candle-generated", message_keys=safe_keys(msg),
                     **(dispatcher_last or {}),
                     detail="candle_like=true" if dispatcher_last else "event received; payload shape not candle-like")
            dispatcher.add_listener("candle-generated", dispatcher_listener)
            emit("DISPATCHER_LISTENER_ATTACHED", source="dispatcher", event_name="candle-generated")
        else:
            emit("DISPATCHER_UNAVAILABLE", source="dispatcher", detail="dispatcher.add_listener not exposed")

        def record_callback(payload: Any, callback_style: str) -> None:
            nonlocal callback_count, callback_last
            callback_count += 1
            callback_last = candle_fields(payload)
            emit("CALLBACK_RECEIVED", source=callback_style, message_keys=safe_keys(payload),
                 **(callback_last or {}),
                 detail="candle_like=true" if callback_last else "callback invoked; payload shape not candle-like")

        def on_candle_sync(payload: Any) -> None:
            record_callback(payload, "sync_callback")

        async def on_candle_async(payload: Any) -> None:
            record_callback(payload, "async_callback")

        # PyPI's package-page example shows a synchronous callback, while the
        # repository's current README shows an async callback. Inspect the exact
        # installed method and choose based on its implementation; if ambiguous,
        # default to the PyPI example and make that uncertainty explicit.
        stream_fn = getattr(iq, "start_candles_stream", None)
        stream_source = ""
        try:
            stream_source = inspect.getsource(stream_fn).lower() if callable(stream_fn) else ""
        except Exception:
            pass
        if "await callback" in stream_source or "await callback(" in stream_source:
            selected_callback = on_candle_async
            callback_style = "async_callback_source_indicates_await"
        elif "callback(" in stream_source:
            selected_callback = on_candle_sync
            callback_style = "sync_callback_source_indicates_direct_call"
        else:
            selected_callback = on_candle_sync
            callback_style = "sync_callback_fallback_source_contract_ambiguous"
        emit("CALLBACK_CONTRACT_SELECTION", source=callback_style,
             detail="selection based on installed method source; see runtime source artifact")

        # A separate historical control sample establishes the selected exact asset.
        get_hist = getattr(iq, "get_candles", None)
        if callable(get_hist):
            hist = await asyncio.wait_for(get_hist(ASSET_ID, DURATION, 3), timeout=20)
            emit("HISTORICAL_CONTROL_OK", source="historical", detail=f"returned_count={len(hist)}")
        else:
            fetch = getattr(iq, "fetch_candles", None)
            if callable(fetch):
                hist = await asyncio.wait_for(fetch(active_id=ASSET_ID, duration=DURATION, total=3), timeout=20)
                emit("HISTORICAL_CONTROL_OK", source="historical", detail=f"returned_count={len(hist)}")
            else:
                emit("HISTORICAL_CONTROL_ERROR", source="historical", detail="no historical candle method")

        if not callable(stream_fn):
            emit("STREAM_METHOD_MISSING", source="realtime_stream", detail="start_candles_stream unavailable")
        else:
            try:
                result = stream_fn(active_id=ASSET_ID, duration=DURATION, callback=selected_callback)
                if inspect.isawaitable(result):
                    await asyncio.wait_for(result, timeout=25)
                emit("STREAM_SUBSCRIBE_RETURNED", source="realtime_stream", detail="call returned; this is not proof of data delivery")
            except Exception as exc:
                emit("STREAM_SUBSCRIBE_ERROR", source="realtime_stream", detail=f"{type(exc).__name__}: {str(exc)[:200]}")

        emit("OBSERVATION_STARTED", source="diagnostic", detail=f"duration_minutes={minutes}; instrument={CATALOG_NAME}; id={ASSET_ID}")
        await asyncio.sleep(minutes * 60)
        emit("OBSERVATION_SUMMARY", source="diagnostic",
             detail={"callback_count": callback_count, "dispatcher_count": dispatcher_count,
                     "raw_message_count": raw_count, "raw_event_name_counts": raw_names,
                     "callback_last_candle": callback_last, "dispatcher_last_candle": dispatcher_last})
    finally:
        try:
            await iq.close()
        except Exception:
            pass


def main() -> None:
    if os.environ.get("TR_MODE", "dry").strip().lower() != "dry":
        raise SystemExit("READ-ONLY DIAGNOSTIC: only TR_MODE=dry is accepted")
    if not os.environ.get("IQ_EMAIL") or not os.environ.get("IQ_PASS"):
        raise SystemExit("IQ_EMAIL and IQ_PASS secrets are required")
    minutes = int(os.environ.get("TR_MINUTES", "5"))
    if not 3 <= minutes <= 10:
        raise SystemExit("TR_MINUTES must be between 3 and 10")
    emit("RUN_START", detail=f"read_only=true; no_order_path=true; minutes={minutes}; single_asset={CATALOG_NAME}; id={ASSET_ID}")
    asyncio.run(main_async(minutes))
    print(f"CSV: {CSV_PATH} ({CSV_PATH.stat().st_size} bytes)", flush=True)
    print(f"SOURCE: {SOURCE_PATH} ({SOURCE_PATH.stat().st_size} bytes)", flush=True)


if __name__ == "__main__":
    main()
