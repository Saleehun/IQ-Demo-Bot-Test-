#!/usr/bin/env python3
"""Read-only IQ Option OTC realtime-feed diagnostic v5. Never places orders."""
from __future__ import annotations
import asyncio, csv, inspect, json, os, sys, time
from datetime import datetime, timezone
from pathlib import Path

SYMBOL = "front.eurusd-otc"
DURATION = 60
RUN = os.getenv("GITHUB_RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
OUT = Path("logs"); OUT.mkdir(exist_ok=True)
CSV = OUT / f"iq_realtime_path_v5_{RUN}.csv"
SRC = OUT / f"myiq_runtime_source_v5_{RUN}.txt"
FIELDS = ["utc", "kind", "path", "event_name", "active_id", "duration", "keys", "item_count", "note"]


def emit(**row):
    exists = CSV.exists()
    with CSV.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        if not exists: w.writeheader()
        w.writerow({"utc": datetime.now(timezone.utc).isoformat(), **row})
        f.flush()


def safe_payload(value):
    """Return structure-only metadata; never persist raw broker messages or credentials."""
    if isinstance(value, bytes):
        try: value = value.decode("utf-8", "replace")
        except Exception: return {"type": "bytes"}
    if isinstance(value, str):
        try: value = json.loads(value)
        except Exception: return {"type": "string", "length": len(value)}
    if isinstance(value, dict):
        nested = value.get("msg") if isinstance(value.get("msg"), dict) else {}
        name = value.get("name") or nested.get("name") or ""
        active = nested.get("active_id", value.get("active_id", ""))
        duration = nested.get("size", nested.get("interval", value.get("size", "")))
        return {"type": "dict", "name": str(name)[:100], "active_id": str(active)[:40],
                "duration": str(duration)[:40], "keys": sorted(map(str, value.keys()))[:80],
                "item_count": len(value)}
    return {"type": type(value).__name__}


def candle_like(value):
    if not isinstance(value, dict): return False
    d = value.get("msg") if isinstance(value.get("msg"), dict) else value
    aliases = (("T", "from_time", "from", "time", "timestamp", "t"),
               ("Open", "open"), ("High", "high", "max"),
               ("Low", "low", "min"), ("Close", "close"))
    return all(any(k in d for k in group) for group in aliases)


def event_constants():
    found = []
    for name, module in list(sys.modules.items()):
        try: value = getattr(module, "EV_CANDLE_GENERATED")
        except Exception: continue
        if isinstance(value, str): found.append((name, value))
    return sorted(set(found))


def dump_runtime(iq, dispatcher, constants):
    targets = [
        (type(iq), ("start_candles_stream", "stop_candles_stream", "get_candles",
                    "fetch_candles", "_on_message", "on_message", "_handle_message",
                    "_process_message", "_send_message", "send_message")),
        (type(dispatcher), ("dispatch", "add_listener", "remove_listener")),
    ]
    ws = getattr(iq, "ws", None)
    if ws is not None:
        targets.append((type(ws), ("send", "send_str", "send_bytes", "send_json",
                                   "send_message", "on_message", "_on_message")))
    with SRC.open("w", encoding="utf-8") as f:
        f.write(f"python={sys.version}\n")
        f.write(f"myiq_client_class={type(iq).__module__}.{type(iq).__name__}\n")
        f.write(f"dispatcher_class={type(dispatcher).__module__}.{type(dispatcher).__name__}\n")
        f.write(f"websocket_class={type(ws).__module__}.{type(ws).__name__ if ws is not None else 'None'}\n")
        f.write(f"event_constants={constants!r}\n")
        for cls, names in targets:
            f.write(f"\n===== CLASS {cls.__module__}.{cls.__name__} =====\n")
            for name in names:
                fn = getattr(cls, name, None)
                if not callable(fn): continue
                try: sig = str(inspect.signature(fn))
                except Exception: sig = "<signature unavailable>"
                f.write(f"\n--- {name}{sig} ---\n")
                try: f.write(inspect.getsource(fn)[:16000] + "\n")
                except Exception as e: f.write(f"<source unavailable: {type(e).__name__}>\n")


def patch_send_methods(ws):
    """Observe likely outbound websocket send methods without changing their arguments."""
    if ws is None: return []
    patched = []
    for name in ("send", "send_str", "send_bytes", "send_json", "send_message"):
        original = getattr(ws, name, None)
        if not callable(original): continue
        def make_wrapper(method_name, fn):
            if inspect.iscoroutinefunction(fn):
                async def async_wrapper(*args, **kwargs):
                    payload = args[0] if args else kwargs
                    meta = safe_payload(payload)
                    emit(kind="WS_OUTBOUND", path=method_name, event_name=meta.get("name", ""),
                         active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                         keys=meta.get("keys", []), item_count=meta.get("item_count", ""), note=meta.get("type", ""))
                    return await fn(*args, **kwargs)
                return async_wrapper
            def wrapper(*args, **kwargs):
                payload = args[0] if args else kwargs
                meta = safe_payload(payload)
                emit(kind="WS_OUTBOUND", path=method_name, event_name=meta.get("name", ""),
                     active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                     keys=meta.get("keys", []), item_count=meta.get("item_count", ""), note=meta.get("type", ""))
                return fn(*args, **kwargs)
            return wrapper
        try:
            setattr(ws, name, make_wrapper(name, original)); patched.append(name)
        except Exception:
            pass
    return patched


async def main():
    if os.getenv("TR_MODE", "dry").lower() != "dry":
        raise SystemExit("READ-ONLY BUILD: TR_MODE must be dry")
    from myiq import IQOption
    iq = IQOption(os.environ["IQ_EMAIL"], os.environ["IQ_PASS"])
    try:
        await asyncio.wait_for(iq.start(), 60)
        raw = await asyncio.wait_for(iq.get_actives("turbo"), 30)
        matches = []
        items = raw.items() if isinstance(raw, dict) else raw
        for item in items:
            if isinstance(raw, dict):
                aid, detail = item
                detail = detail if isinstance(detail, dict) else getattr(detail, "model_dump", lambda: {})()
            else:
                detail = item if isinstance(item, dict) else getattr(item, "model_dump", lambda: {})()
                aid = detail.get("active_id", detail.get("id"))
            name = detail.get("name") or detail.get("ticker")
            if name and str(name).strip().lower() == SYMBOL and aid is not None: matches.append(int(aid))
        if len(matches) != 1: raise RuntimeError(f"expected one exact turbo {SYMBOL}; matches={matches}")
        aid = matches[0]
        dispatcher = getattr(iq, "dispatcher", None)
        if dispatcher is None: raise RuntimeError("dispatcher unavailable")
        constants = event_constants()
        dump_runtime(iq, dispatcher, constants)
        emit(kind="RUNTIME", path="introspection", active_id=aid, keys=["client", "dispatcher", "websocket"], note=f"source_dump={SRC}")
        if not constants: raise RuntimeError("EV_CANDLE_GENERATED constant not found")
        event = constants[0][1]
        counts = {"inbound": 0, "outbound": 0, "callback": 0, "dispatcher": 0, "candle_like": 0}

        def observer(message):
            counts["dispatcher"] += 1
            meta = safe_payload(message)
            if candle_like(message): counts["candle_like"] += 1
            emit(kind="DISPATCHER_EVENT", path="dispatcher", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""), note=meta.get("type", ""))
        dispatcher.add_listener(event, observer)

        ws = getattr(iq, "ws", None)
        patched = patch_send_methods(ws)
        emit(kind="WS_INSTRUMENTATION", path="outbound", keys=patched, note=f"patched_methods={len(patched)}")
        previous_hook = getattr(ws, "on_message_hook", None) if ws is not None else None
        def raw_hook(message):
            counts["inbound"] += 1
            meta = safe_payload(message)
            if candle_like(message): counts["candle_like"] += 1
            emit(kind="WS_INBOUND", path="on_message_hook", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""), note=meta.get("type", ""))
            if callable(previous_hook): previous_hook(message)
        if ws is not None and hasattr(ws, "on_message_hook"): ws.on_message_hook = raw_hook

        def callback(payload):
            counts["callback"] += 1
            meta = safe_payload(payload)
            if candle_like(payload): counts["candle_like"] += 1
            emit(kind="CALLBACK", path="start_candles_stream_callback", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""), note=meta.get("type", ""))

        method = getattr(iq, "start_candles_stream", None)
        if not callable(method): raise RuntimeError("start_candles_stream is not callable")
        try: signature = str(inspect.signature(method))
        except Exception: signature = "unknown"
        emit(kind="SUBSCRIBE_BEGIN", path="start_candles_stream", active_id=aid, duration=DURATION, note=signature)
        result = await asyncio.wait_for(method(active_id=aid, duration=DURATION, callback=callback), 30)
        emit(kind="SUBSCRIBE_RETURN", path="start_candles_stream", active_id=aid, duration=DURATION,
             note=f"return_type={type(result).__name__}; awaitable_result={inspect.isawaitable(result)}")
        hist = await asyncio.wait_for(iq.get_candles(aid, DURATION, 5), 20)
        emit(kind="HISTORICAL_CONTROL", path="get_candles", active_id=aid, duration=DURATION,
             item_count=len(hist), note="historical request completed")
        minutes = max(3, min(10, int(os.getenv("TR_MINUTES", "5"))))
        until = time.monotonic() + minutes * 60
        while time.monotonic() < until: await asyncio.sleep(1)
        emit(kind="FINAL_COUNTS", path="summary", active_id=aid, duration=DURATION,
             item_count=sum(counts.values()), note=json.dumps(counts, sort_keys=True))
        print(f"READ_ONLY_COMPLETE counts={counts} csv={CSV} source={SRC}", flush=True)
    finally:
        try: await iq.close()
        except Exception: pass

if __name__ == "__main__":
    if not os.getenv("IQ_EMAIL") or not os.getenv("IQ_PASS"):
        raise SystemExit("IQ_EMAIL and IQ_PASS required")
    asyncio.run(main())
