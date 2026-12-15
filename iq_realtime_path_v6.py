#!/usr/bin/env python3
"""Read-only IQ Option OTC realtime-feed path diagnostic v6.

This program authenticates and observes one OTC candle subscription only.
It never submits, modifies, or closes an order. Raw broker payloads, prices,
credentials, cookies, and tokens are never written to disk.
"""
from __future__ import annotations

import asyncio
import csv
import inspect
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SYMBOL = "front.eurusd-otc"
DURATION = 60
RUN = os.getenv("GITHUB_RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
OUT = Path("logs")
OUT.mkdir(exist_ok=True)
CSV = OUT / f"iq_realtime_path_v6_{RUN}.csv"
SRC = OUT / f"myiq_runtime_source_v6_{RUN}.txt"
FIELDS = ["utc", "kind", "layer", "event_name", "active_id", "duration",
          "keys", "item_count", "candle_like", "note"]
RECEIVE_METHODS = {"recv", "receive", "recv_str", "receive_json", "_receive",
                   "_recv", "read_message", "recv_frame", "receive_message"}
OBJECT_LINKS = {"ws", "_ws", "websocket", "_websocket", "connection",
                "_connection", "client", "_client", "transport", "_transport"}


def emit(**row: Any) -> None:
    exists = CSV.exists()
    with CSV.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerow({"utc": datetime.now(timezone.utc).isoformat(), **row})
        handle.flush()


def decode_structure(value: Any) -> Any:
    if isinstance(value, bytes):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except Exception:
            return value
    return value


def summarize(value: Any) -> dict[str, Any]:
    """Extract schema metadata only. Never return raw values or price fields."""
    obj = decode_structure(value)
    if not isinstance(obj, dict):
        return {"type": type(obj).__name__, "length": len(obj) if isinstance(obj, str) else ""}
    msg = obj.get("msg") if isinstance(obj.get("msg"), dict) else {}
    name = obj.get("name") or msg.get("name") or ""
    active = msg.get("active_id", obj.get("active_id", ""))
    duration = msg.get("size", msg.get("interval", obj.get("size", "")))
    keys = sorted(str(k) for k in obj.keys())[:100]
    nested_keys = sorted(str(k) for k in msg.keys())[:100]
    candles = msg.get("candles", obj.get("candles"))
    item_count = len(candles) if isinstance(candles, (list, tuple, dict)) else ""
    params = msg.get("params") if isinstance(msg.get("params"), dict) else {}
    filters = params.get("routingFilters") if isinstance(params.get("routingFilters"), dict) else {}
    body = msg.get("body") if isinstance(msg.get("body"), dict) else {}
    config = body.get("config") if isinstance(body.get("config"), dict) else {}
    plotters = config.get("plotters") if isinstance(config.get("plotters"), list) else []
    plotter_summary = []
    for plotter in plotters[:5]:
        if isinstance(plotter, dict):
            plotter_summary.append({k: plotter.get(k) for k in ("activeId", "activeType", "plotType", "candleDuration") if k in plotter})
    is_candle = candle_like(obj)
    return {"type": "dict", "name": str(name)[:100], "active_id": str(active)[:40],
            "duration": str(duration)[:40], "keys": keys, "nested_keys": nested_keys,
            "item_count": item_count, "candle_like": is_candle,
            "request_id_present": bool(obj.get("request_id")),
            "status_present": "status" in obj,
            "nested_name": str(msg.get("name", ""))[:100],
            "filter_active_id": str(filters.get("active_id", ""))[:40],
            "filter_size": str(filters.get("size", ""))[:40],
            "plotters": plotter_summary}


def candle_like(value: Any) -> bool:
    obj = decode_structure(value)
    if not isinstance(obj, dict):
        return False
    data = obj.get("msg") if isinstance(obj.get("msg"), dict) else obj
    aliases = (("T", "from_time", "from", "time", "timestamp", "t"),
               ("Open", "open"), ("High", "high", "max"),
               ("Low", "low", "min"), ("Close", "close"))
    return all(any(key in data for key in group) for group in aliases)


def event_constants() -> list[tuple[str, str]]:
    found = []
    for module_name, module in list(sys.modules.items()):
        if not module_name.startswith("myiq"):
            continue
        try:
            value = getattr(module, "EV_CANDLE_GENERATED")
        except Exception:
            continue
        if isinstance(value, str):
            found.append((module_name, value))
    return sorted(set(found))


def object_graph(root: Any, max_depth: int = 3):
    """Walk only known transport-link attributes; do not inspect arbitrary state."""
    seen = set()
    queue = [("iq", root, 0)]
    while queue:
        path, obj, depth = queue.pop(0)
        if obj is None or id(obj) in seen:
            continue
        seen.add(id(obj))
        yield path, obj
        if depth >= max_depth:
            continue
        for attr in OBJECT_LINKS:
            try:
                child = getattr(obj, attr, None)
            except Exception:
                child = None
            if child is not None and not isinstance(child, (str, bytes, int, float, bool, dict, list, tuple)):
                queue.append((f"{path}.{attr}", child, depth + 1))


def dump_runtime(iq: Any, dispatcher: Any, constants: list[tuple[str, str]]) -> None:
    with SRC.open("w", encoding="utf-8") as handle:
        handle.write(f"python={sys.version}\n")
        handle.write(f"event_constants={constants!r}\n")
        handle.write("No credentials, cookies, raw broker messages, or price values are recorded.\n")
        for path, obj in object_graph(iq):
            cls = type(obj)
            handle.write(f"\n===== OBJECT {path}: {cls.__module__}.{cls.__name__} =====\n")
            names = sorted(set(dir(cls)) | set(dir(obj)))
            for name in names:
                if name.startswith("__"):
                    continue
                try:
                    member = getattr(cls, name, None)
                except Exception:
                    member = None
                if not callable(member):
                    continue
                try:
                    signature = str(inspect.signature(member))
                except Exception:
                    signature = "(?)"
                handle.write(f"METHOD {name}{signature}\n")
                if any(token in name.lower() for token in ("receive", "recv", "message", "dispatch", "handle", "connect")):
                    try:
                        source = inspect.getsource(member)
                        handle.write(source[:10000] + "\n")
                    except Exception as exc:
                        handle.write(f"<source unavailable: {type(exc).__name__}>\n")
        handle.write("\n===== DISPATCHER LISTENERS AT START =====\n")
        listeners = getattr(dispatcher, "_listeners", {})
        if isinstance(listeners, dict):
            for name, callbacks in sorted(listeners.items(), key=lambda item: str(item[0])):
                handle.write(f"{str(name)[:100]}: {len(callbacks) if hasattr(callbacks, '__len__') else '?'} listener(s)\n")


def patch_outbound(ws: Any) -> list[str]:
    patched = []
    if ws is None:
        return patched
    for name in ("send", "send_str", "send_bytes", "send_json", "send_message"):
        original = getattr(ws, name, None)
        if not callable(original):
            continue
        def make_wrapper(method_name, fn):
            if inspect.iscoroutinefunction(fn):
                async def wrapped(*args, **kwargs):
                    payload = args[0] if args else kwargs
                    meta = summarize(payload)
                    emit(kind="OUTBOUND", layer=method_name, event_name=meta.get("name", ""),
                         active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                         keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                         candle_like=meta.get("candle_like", False), note=f"inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; plotters={meta.get('plotters', [])}; nested_keys={meta.get('nested_keys', [])}")
                    return await fn(*args, **kwargs)
                return wrapped
            def wrapped(*args, **kwargs):
                payload = args[0] if args else kwargs
                meta = summarize(payload)
                emit(kind="OUTBOUND", layer=method_name, event_name=meta.get("name", ""),
                     active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                     keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                     candle_like=meta.get("candle_like", False), note=f"inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; plotters={meta.get('plotters', [])}; nested_keys={meta.get('nested_keys', [])}")
                return fn(*args, **kwargs)
            return wrapped
        try:
            setattr(ws, name, make_wrapper(name, original))
            patched.append(name)
        except Exception:
            continue
    return patched


def patch_receive_layers(iq: Any, counts: Counter) -> list[str]:
    patched = []
    for path, obj in object_graph(iq):
        for name in RECEIVE_METHODS:
            original = getattr(obj, name, None)
            if not callable(original):
                continue
            def make_wrapper(layer, method_name, fn):
                if inspect.iscoroutinefunction(fn):
                    async def wrapped(*args, **kwargs):
                        result = await fn(*args, **kwargs)
                        counts["receive_calls"] += 1
                        meta = summarize(result)
                        emit(kind="RECEIVE_RETURN", layer=f"{layer}.{method_name}", event_name=meta.get("name", ""),
                             active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                             keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                             candle_like=meta.get("candle_like", False), note=f"type={meta.get('type')}; inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; nested_keys={meta.get('nested_keys', [])}")
                        return result
                    return wrapped
                def wrapped(*args, **kwargs):
                    result = fn(*args, **kwargs)
                    counts["receive_calls"] += 1
                    meta = summarize(result)
                    emit(kind="RECEIVE_RETURN", layer=f"{layer}.{method_name}", event_name=meta.get("name", ""),
                         active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                         keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                         candle_like=meta.get("candle_like", False), note=f"type={meta.get('type')}; inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; nested_keys={meta.get('nested_keys', [])}")
                    return result
                return wrapped
            try:
                setattr(obj, name, make_wrapper(path, name, original))
                patched.append(f"{path}.{name}")
            except Exception:
                continue
    return patched


async def main() -> None:
    if os.getenv("TR_MODE", "dry").strip().lower() != "dry":
        raise SystemExit("READ-ONLY BUILD: TR_MODE must be dry; order submission is not implemented")
    from myiq import IQOption
    iq = IQOption(os.environ["IQ_EMAIL"], os.environ["IQ_PASS"])
    counts: Counter = Counter()
    try:
        await asyncio.wait_for(iq.start(), 60)
        raw = await asyncio.wait_for(iq.get_actives("turbo"), 30)
        items = raw.items() if isinstance(raw, dict) else raw
        matches = []
        for item in items:
            if isinstance(raw, dict):
                active_id, detail = item
                detail = detail if isinstance(detail, dict) else getattr(detail, "model_dump", lambda: {})()
            else:
                detail = item if isinstance(item, dict) else getattr(item, "model_dump", lambda: {})()
                active_id = detail.get("active_id", detail.get("id"))
            name = detail.get("name") or detail.get("ticker")
            if name and str(name).strip().lower() == SYMBOL and active_id is not None:
                matches.append(int(active_id))
        if len(matches) != 1:
            raise RuntimeError(f"expected one exact turbo {SYMBOL}; matches={matches}")
        active_id = matches[0]
        dispatcher = getattr(iq, "dispatcher", None)
        if dispatcher is None or not callable(getattr(dispatcher, "dispatch", None)):
            raise RuntimeError("dispatcher or dispatcher.dispatch unavailable")
        constants = event_constants()
        if not constants:
            raise RuntimeError("EV_CANDLE_GENERATED constant not found")
        event = constants[0][1]
        dump_runtime(iq, dispatcher, constants)
        emit(kind="RUNTIME", layer="introspection", active_id=active_id,
             keys=["client", "dispatcher", "websocket", "transport"], note=f"source_dump={SRC}")

        original_dispatch = dispatcher.dispatch
        def dispatch_observer(message):
            counts["dispatcher_calls"] += 1
            meta = summarize(message)
            counts[f"dispatch_event:{meta.get('name', '<empty>')}"] += 1
            if meta.get("candle_like"):
                counts["dispatcher_candle_like"] += 1
            emit(kind="DISPATCH", layer="dispatcher.dispatch", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                 candle_like=meta.get("candle_like", False),
                 note=f"inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; plotters={meta.get('plotters', [])}; nested_keys={meta.get('nested_keys', [])}; request_id={meta.get('request_id_present')}; status={meta.get('status_present')}")
            return original_dispatch(message)
        dispatcher.dispatch = dispatch_observer

        def candle_observer(message):
            counts["candle_listener_calls"] += 1
            meta = summarize(message)
            emit(kind="CANDLE_LISTENER", layer="dispatcher.listener", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                 candle_like=meta.get("candle_like", False), note=f"inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; plotters={meta.get('plotters', [])}; nested_keys={meta.get('nested_keys', [])}")
        dispatcher.add_listener(event, candle_observer)

        ws = getattr(iq, "ws", None)
        outbound = patch_outbound(ws)
        inbound_patched = patch_receive_layers(iq, counts)
        emit(kind="INSTRUMENTATION", layer="transport", keys=outbound + inbound_patched,
             note=f"outbound_patched={len(outbound)}; receive_patched={len(inbound_patched)}")

        previous_hook = getattr(ws, "on_message_hook", None) if ws is not None else None
        def raw_hook(message):
            counts["message_hook_calls"] += 1
            meta = summarize(message)
            counts[f"hook_event:{meta.get('name', '<empty>')}"] += 1
            if meta.get("candle_like"):
                counts["hook_candle_like"] += 1
            emit(kind="MESSAGE_HOOK", layer="ws.on_message_hook", event_name=meta.get("name", ""),
                 active_id=meta.get("active_id", ""), duration=meta.get("duration", ""),
                 keys=meta.get("keys", []), item_count=meta.get("item_count", ""),
                 candle_like=meta.get("candle_like", False), note=f"inner_event={meta.get('nested_name', '')}; filters={meta.get('filter_active_id', '')}/{meta.get('filter_size', '')}; plotters={meta.get('plotters', [])}; nested_keys={meta.get('nested_keys', [])}")
            if callable(previous_hook):
                previous_hook(message)
        if ws is not None and hasattr(ws, "on_message_hook"):
            ws.on_message_hook = raw_hook

        method = getattr(iq, "start_candles_stream", None)
        if not callable(method):
            raise RuntimeError("start_candles_stream is not callable")
        try:
            signature = str(inspect.signature(method))
        except Exception:
            signature = "unknown"
        emit(kind="SUBSCRIBE_BEGIN", layer="start_candles_stream", active_id=active_id,
             duration=DURATION, note=signature)
        result = await asyncio.wait_for(method(active_id=active_id, duration=DURATION,
                                               callback=lambda payload: counts.update(["callback_calls"])), 30)
        emit(kind="SUBSCRIBE_RETURN", layer="start_candles_stream", active_id=active_id,
             duration=DURATION, note=f"return_type={type(result).__name__}; awaitable_result={inspect.isawaitable(result)}")

        history = await asyncio.wait_for(iq.get_candles(active_id, DURATION, 5), 20)
        emit(kind="HISTORICAL_CONTROL", layer="get_candles", active_id=active_id,
             duration=DURATION, item_count=len(history), note="historical control request completed")

        minutes = max(3, min(10, int(os.getenv("TR_MINUTES", "5"))))
        deadline = time.monotonic() + minutes * 60
        while time.monotonic() < deadline:
            await asyncio.sleep(1)
        summary = {key: value for key, value in counts.items()}
        emit(kind="FINAL_COUNTS", layer="summary", active_id=active_id, duration=DURATION,
             item_count=sum(v for k, v in summary.items() if isinstance(v, int)),
             note=json.dumps(summary, sort_keys=True))
        print(f"READ_ONLY_COMPLETE counts={summary} csv={CSV} source={SRC}", flush=True)
    finally:
        try:
            await iq.close()
        except Exception:
            pass


if __name__ == "__main__":
    if not os.getenv("IQ_EMAIL") or not os.getenv("IQ_PASS"):
        raise SystemExit("IQ_EMAIL and IQ_PASS environment secrets required")
    asyncio.run(main())
