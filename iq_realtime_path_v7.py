#!/usr/bin/env python3
"""V7 read-only IQ Option OTC realtime candle-path verification.

The probe uses the pinned myiq 0.1.3 public API and its inspected transport
architecture. It never invokes any order, balance, or account-switch method.
Only sanitized event metadata and validation outcomes are persisted.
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
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

SYMBOL = "front.eurusd-otc"
ACTIVE_ID = 76
DURATION = 60
EVENT = "candle-generated"
RUN_ID = os.getenv("GITHUB_RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
LOG_DIR = Path("logs")
LOG_DIR.mkdir(exist_ok=True)
CSV_PATH = LOG_DIR / f"iq_realtime_path_v7_{RUN_ID}.csv"
SOURCE_PATH = LOG_DIR / f"myiq_source_audit_v7_{RUN_ID}.txt"
CSV_FIELDS = ["utc", "layer", "event", "active_id", "duration", "timestamp",
              "item_count", "valid", "classification", "note"]


def _decode(value: Any) -> Any:
    if isinstance(value, bytes):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return value
    return value


def _message_name(message: Any) -> str:
    obj = _decode(message)
    if not isinstance(obj, dict):
        return ""
    return str(obj.get("name") or "")


def _safe_meta(message: Any) -> dict[str, Any]:
    """Return schema-only metadata; never copy payload values/prices/secrets."""
    obj = _decode(message)
    if not isinstance(obj, dict):
        return {"type": type(obj).__name__}
    nested = obj.get("msg") if isinstance(obj.get("msg"), dict) else {}
    name = obj.get("name", "")
    inner_name = nested.get("name", "")
    data = nested if nested else obj
    candles = data.get("candles")
    return {
        "name": str(name)[:80],
        "inner_name": str(inner_name)[:80],
        "active_id": _bounded_id(data.get("active_id", obj.get("active_id", ""))),
        "duration": _bounded_id(data.get("size", data.get("duration", obj.get("size", "")))),
        "keys": sorted(str(k) for k in obj.keys())[:60],
        "nested_keys": sorted(str(k) for k in data.keys())[:60],
        "item_count": len(candles) if isinstance(candles, (list, tuple, dict)) else "",
        "request_id_present": bool(obj.get("request_id")),
        "status_present": "status" in obj,
        "candle_event": name == EVENT or inner_name == EVENT,
    }


def _bounded_id(value: Any) -> str:
    if value is None:
        return ""
    text = str(value)
    return text[:32] if text.isdigit() else ""


def _candle_payload(message: Any) -> dict[str, Any] | None:
    obj = _decode(message)
    if not isinstance(obj, dict):
        return None
    if obj.get("name") == EVENT and isinstance(obj.get("msg"), dict):
        return obj["msg"]
    if isinstance(obj.get("msg"), dict) and obj["msg"].get("name") == EVENT:
        inner = obj["msg"].get("msg")
        return inner if isinstance(inner, dict) else None
    return obj if all(k in obj for k in ("from", "to", "open", "close", "min", "max")) else None


def _strict_int(value: Any) -> int:
    if isinstance(value, bool):
        raise ValueError("boolean is not an integer field")
    number = float(value)
    if not math.isfinite(number) or not number.is_integer():
        raise ValueError("non-integral numeric field")
    return int(number)


def candle_trace_fingerprint(message: Any) -> str | None:
    """In-memory correlation key for the same candle across the receive path."""
    payload = _candle_payload(message)
    if not isinstance(payload, dict):
        return None
    if not all(key in payload for key in ("active_id", "size", "from", "to", "open", "close", "min", "max")):
        return None
    try:
        if _strict_int(payload["active_id"]) != ACTIVE_ID or _strict_int(payload["size"]) != DURATION:
            return None
        _strict_int(payload["from"])
        _strict_int(payload["to"])
    except (TypeError, ValueError, OverflowError):
        return None
    # Prices are hashed in memory only; neither payload nor digest is persisted.
    return hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()


def validate_candle(data: Any, expected_active_id: int = ACTIVE_ID,
                    expected_duration: int = DURATION,
                    now: float | None = None,
                    subscription_started: float | None = None) -> tuple[bool, str, dict[str, Any]]:
    """Validate a live candle without persisting price values."""
    if not isinstance(data, dict):
        return False, "payload_not_object", {}
    try:
        active_id = _strict_int(data.get("active_id"))
        duration = _strict_int(data.get("size", data.get("duration")))
        start = _strict_int(data.get("from"))
        end = _strict_int(data.get("to"))
        prices = [float(data[k]) for k in ("open", "close", "min", "max")]
    except (TypeError, ValueError, KeyError, OverflowError):
        return False, "required_field_missing_or_invalid", {}
    if active_id != expected_active_id:
        return False, "wrong_instrument", {"timestamp": start}
    if duration != expected_duration:
        return False, "wrong_duration", {"timestamp": start}
    if start <= 0 or end <= start or end - start != duration:
        return False, "invalid_timestamp_or_interval", {"timestamp": start}
    if not all(math.isfinite(p) and p > 0 for p in prices):
        return False, "non_finite_or_nonpositive_ohlc", {"timestamp": start}
    opn, close, low, high = prices
    if low > min(opn, close) or high < max(opn, close) or low > high:
        return False, "invalid_ohlc_relationship", {"timestamp": start}
    current = time.time() if now is None else now
    subscribed = current if subscription_started is None else subscription_started
    # A live candle may have opened just before subscription (at most one period).
    if end < subscribed - 2 or end < current - (2 * expected_duration):
        return False, "historical_or_stale_candle", {"timestamp": start}
    if start > current + expected_duration:
        return False, "future_timestamp", {"timestamp": start}
    return True, "live_candidate", {"timestamp": start, "active_id": active_id,
                                     "duration": duration, "end": end}


class LiveCandleGate:
    """Stateful timestamp/order/duplicate gate for one subscribed candle stream."""
    def __init__(self, subscription_started: float):
        self.subscription_started = subscription_started
        self.last_start = -1
        self.seen_digests: set[str] = set()
        self.accepted = 0

    def accept(self, data: Any, now: float | None = None) -> tuple[bool, str, dict[str, Any]]:
        ok, reason, meta = validate_candle(data, subscription_started=self.subscription_started, now=now)
        if not ok:
            return False, reason, meta
        start = int(meta["timestamp"])
        if start < self.last_start:
            return False, "out_of_order", meta
        # Hash the complete candle in memory so changes to ancillary fields are
        # not mistaken for byte-for-byte duplicates. The payload/hash is never logged.
        digest = hashlib.sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()
        if digest in self.seen_digests:
            return False, "exact_duplicate", meta
        self.seen_digests.add(digest)
        self.last_start = max(self.last_start, start)
        self.accepted += 1
        return True, "live_candle_accepted", meta


def emit(layer: str, event: str = "", active_id: Any = "", duration: Any = "",
         timestamp: Any = "", item_count: Any = "", valid: Any = "",
         classification: str = "", note: str = "") -> None:
    exists = CSV_PATH.exists()
    with CSV_PATH.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerow({"utc": datetime.now(timezone.utc).isoformat(), "layer": layer,
                         "event": str(event)[:80], "active_id": _bounded_id(active_id),
                         "duration": _bounded_id(duration), "timestamp": timestamp,
                         "item_count": item_count, "valid": valid,
                         "classification": classification, "note": str(note)[:300]})
        handle.flush()


class ObservedAsyncIterable:
    """Transparent async-iterator proxy for the exact WSConnection async-for path."""
    def __init__(self, socket: Any, observer: Callable[[Any], None]):
        self._socket = socket
        self._observer = observer

    def __aiter__(self):
        async def iterate():
            async for frame in self._socket:
                self._observer(frame)
                yield frame
        return iterate()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._socket, name)


def write_source_audit(iq: Any) -> None:
    """Persist dependency class/method signatures and selected source only."""
    targets = [iq, getattr(iq, "dispatcher", None), getattr(iq, "ws", None),
               getattr(getattr(iq, "ws", None), "ws", None)]
    with SOURCE_PATH.open("w", encoding="utf-8") as handle:
        handle.write("myiq pinned dependency: 0.1.3\nPython runtime: " + os.sys.version + "\n")
        for obj in targets:
            if obj is None:
                continue
            cls = type(obj)
            handle.write(f"\n[{cls.__module__}.{cls.__name__}]\n")
            for name in ("start", "_authenticate", "start_candles_stream", "get_candles",
                         "get_actives", "dispatch", "add_listener", "connect",
                         "_attempt_connect", "_monitor", "_loop", "send", "close"):
                member = getattr(cls, name, None)
                if not callable(member):
                    continue
                try:
                    sig = str(inspect.signature(member))
                except (TypeError, ValueError):
                    sig = "<signature unavailable>"
                handle.write(f"{name}{sig}\n")
                if name in {"_loop", "dispatch", "start_candles_stream"}:
                    try:
                        handle.write(inspect.getsource(member)[:9000] + "\n")
                    except (OSError, TypeError):
                        handle.write("<source unavailable>\n")


async def run_probe() -> int:
    if os.getenv("TR_MODE", "dry").strip().lower() != "dry":
        raise SystemExit("READ-ONLY V7: TR_MODE must be dry")
    # The library has error logs that can include full broker response objects.
    # Suppress dependency logs; V7 emits its own sanitized evidence records.
    logging.disable(logging.CRITICAL)
    import structlog
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.CRITICAL + 1))
    from myiq import IQOption
    from myiq.core.constants import EV_AUTHENTICATED, EV_CANDLE_GENERATED

    iq = IQOption(os.environ["IQ_EMAIL"], os.environ["IQ_PASS"])
    counts: Counter[str] = Counter()
    subscription_request_ids: set[str] = set()
    authentication_request_ids: set[str] = set()
    subscription_started = 0.0
    accepted_live = 0
    gate: LiveCandleGate | None = None
    rejected: Counter[str] = Counter()
    trace_sets: dict[str, set[str]] = {name: set() for name in
                                      ("raw", "hook", "dispatcher", "listener", "callback")}
    dispatcher = iq.dispatcher
    original_dispatch = dispatcher.dispatch

    def dispatch_observer(message: dict) -> Any:
        counts["dispatcher"] += 1
        meta = _safe_meta(message)
        emit("dispatcher", meta["name"], meta["active_id"], meta["duration"],
             item_count=meta["item_count"], classification="event_dispatch")
        fingerprint = candle_trace_fingerprint(message)
        if fingerprint:
            trace_sets["dispatcher"].add(fingerprint)
            counts["dispatcher_candle_event"] += 1
        req_id = message.get("request_id") if isinstance(message, dict) else None
        if req_id and str(req_id) in authentication_request_ids:
            response_name = str(message.get("name", ""))
            failed = response_name == "error" or message.get("msg") == "unauthenticated"
            if failed:
                counts["authentication_correlated_error"] += 1
            else:
                counts["authentication_correlated_success"] += 1
            emit("authentication", response_name, classification=("correlated_error" if failed else "correlated_success"))
        if req_id and str(req_id) in subscription_request_ids:
            counts["subscription_correlated_response"] += 1
            emit("subscription_ack_path", meta["name"], classification="request_id_matched",
                 note=f"status_field_present={meta['status_present']}")
        if _message_name(message) == EV_AUTHENTICATED:
            counts["authenticated_event"] += 1
            emit("authentication", EV_AUTHENTICATED, classification="authenticated_event")
        return original_dispatch(message)

    dispatcher.dispatch = dispatch_observer

    def candle_listener(message: dict) -> None:
        counts["event_listener"] += 1
        payload = _candle_payload(message)
        fingerprint = candle_trace_fingerprint(message)
        if fingerprint:
            trace_sets["listener"].add(fingerprint)
            counts["event_listener_candle_event"] += 1
        meta = _safe_meta(message)
        emit("event_listener", EV_CANDLE_GENERATED, meta["active_id"], meta["duration"],
             item_count=1 if payload else 0, classification="listener_invoked")

    dispatcher.add_listener(EV_CANDLE_GENERATED, candle_listener)

    # Wrap the client's installed hook before start(); IQOption.start() assigns
    # self._on_ws_message to the WebSocket wrapper before opening the socket.
    original_client_hook = iq._on_ws_message
    def message_hook(message: dict) -> None:
        counts["message_hook"] += 1
        fingerprint = candle_trace_fingerprint(message)
        if fingerprint:
            trace_sets["hook"].add(fingerprint)
            counts["hook_candle_event"] += 1
        meta = _safe_meta(message)
        emit("message_hook", meta["name"], meta["active_id"], meta["duration"],
             item_count=meta["item_count"], classification="hook_before_dispatch")
        original_client_hook(message)
    iq._on_ws_message = message_hook

    # Patch websockets.connect before the library starts its async-for receive loop.
    # This is the exact ingress path in myiq 0.1.3 WSConnection._loop; the proxy
    # observes each frame then transparently yields it to the unmodified library loop.
    import myiq.core.connection as connection_module
    original_ws_connect = connection_module.websockets.connect

    def raw_frame_observer(frame: Any) -> None:
        counts["raw_incoming_message"] += 1
        decoded = _decode(frame)
        fingerprint = candle_trace_fingerprint(decoded)
        if fingerprint:
            trace_sets["raw"].add(fingerprint)
            counts["raw_candle_event"] += 1
        meta = _safe_meta(decoded)
        emit("raw_incoming_message", meta.get("name", ""), meta.get("active_id", ""),
             meta.get("duration", ""), item_count=meta.get("item_count", ""),
             classification="websocket_frame_metadata_only")

    async def observed_connect(*args: Any, **kwargs: Any) -> Any:
        socket = await original_ws_connect(*args, **kwargs)
        return ObservedAsyncIterable(socket, raw_frame_observer)

    connection_module.websockets.connect = observed_connect

    # Observe auth and candle-subscription requests from the first send onward.
    wrapper = iq.ws
    original_send = wrapper.send
    async def send_observer(data: dict) -> Any:
        if isinstance(data, dict) and data.get("name") == "authenticate":
            request_id = data.get("request_id")
            if request_id is not None:
                authentication_request_ids.add(str(request_id))
            emit("authentication", "authenticate", classification="request_sent",
                 note=f"request_id_present={request_id is not None}")
        if isinstance(data, dict) and data.get("name") == "subscribeMessage":
            msg = data.get("msg") if isinstance(data.get("msg"), dict) else {}
            if msg.get("name") == EV_CANDLE_GENERATED:
                request_id = data.get("request_id")
                if request_id is not None:
                    subscription_request_ids.add(str(request_id))
                filters = msg.get("params", {}).get("routingFilters", {})
                counts["subscription_request"] += 1
                emit("subscription_request", EV_CANDLE_GENERATED,
                     filters.get("active_id", ""), filters.get("size", ""),
                     classification="sent", note=f"request_id_present={request_id is not None}")
        return await original_send(data)
    wrapper.send = send_observer

    try:
        await asyncio.wait_for(iq.start(), timeout=75)
        write_source_audit(iq)
        if not iq.ws.is_connected:
            raise RuntimeError("WebSocket not connected after iq.start")
        counts["websocket_connected"] += 1
        emit("websocket", classification="connected")

        # Resolve the requested OTC ticker through myiq's actual turbo active cache.
        actives = await asyncio.wait_for(iq.get_actives("turbo"), timeout=40)
        matches = []
        for candidate_id, detail in actives.items():
            if not isinstance(detail, dict):
                continue
            names = (detail.get("name"), detail.get("ticker"))
            if any(value is not None and str(value).strip().lower() == SYMBOL for value in names):
                matches.append(int(candidate_id))
        if matches != [ACTIVE_ID]:
            raise RuntimeError(f"Expected exactly {SYMBOL} at active_id={ACTIVE_ID}; resolved={matches}")
        emit("instrument", SYMBOL, ACTIVE_ID, DURATION, classification="identity_verified")

        # start() awaits _authenticate(), but the dependency does not propagate
        # its False timeout result. Require explicit inbound success evidence here.
        if not (counts["authenticated_event"] or counts["authentication_correlated_success"]):
            raise RuntimeError("No successful WebSocket authentication event/response was observed")

        # The installed architecture is ReconnectingWS -> WSConnection -> websocket.
        wrapper = iq.ws

        # Instrument the exact callback passed to the package's inspected method.
        def candle_callback(data: dict) -> None:
            nonlocal accepted_live
            counts["candle_callback"] += 1
            fingerprint = candle_trace_fingerprint(data)
            if fingerprint:
                trace_sets["callback"].add(fingerprint)
                counts["callback_candle_event"] += 1
            assert gate is not None
            ok, reason, meta = gate.accept(data)
            if not ok:
                rejected[reason] += 1
                emit("candle_validation", EVENT, meta.get("active_id", ""),
                     meta.get("duration", ""), meta.get("timestamp", ""), valid=False,
                     classification=reason)
                return
            accepted_live += 1
            emit("candle_validation", EVENT, ACTIVE_ID, DURATION, meta.get("timestamp", ""),
                 valid=True, classification=reason)

        subscription_started = time.time()
        gate = LiveCandleGate(subscription_started)
        method = iq.start_candles_stream
        signature = str(inspect.signature(method))
        emit("subscription", "start_candles_stream", ACTIVE_ID, DURATION,
             classification="method_invocation", note=signature)
        await asyncio.wait_for(method(active_id=ACTIVE_ID, duration=DURATION,
                                      callback=candle_callback), timeout=35)
        if counts["subscription_request"] != 1:
            raise RuntimeError(f"Expected one candle subscription request; observed={counts['subscription_request']}")
        counts["subscription_method_returned"] += 1
        emit("subscription", "start_candles_stream", ACTIVE_ID, DURATION,
             classification="method_returned")

        # Historical control is deliberately separate and never enters the live callback.
        history = await asyncio.wait_for(iq.get_candles(ACTIVE_ID, DURATION, 5), timeout=25)
        emit("historical_control", "get_candles", ACTIVE_ID, DURATION,
             item_count=len(history), classification="historical_only_not_live")

        minutes = max(3, min(10, int(os.getenv("TR_MINUTES", "5"))))
        deadline = time.monotonic() + minutes * 60
        while time.monotonic() < deadline:
            await asyncio.sleep(0.5)

        summary = dict(counts)
        summary["accepted_live_candles"] = accepted_live
        common_fingerprints = set.intersection(*(trace_sets[name] for name in trace_sets)) if trace_sets else set()
        summary["same_candle_seen_at_all_five_layers"] = len(common_fingerprints)
        for reason, number in rejected.items():
            summary[f"rejected_{reason}"] = number
        summary["subscription_ack_correlated"] = counts["subscription_correlated_response"]
        emit("final_summary", item_count=accepted_live,
             classification="PASS_FULL_PATH" if accepted_live and common_fingerprints else "LIVE_PATH_NOT_VERIFIED",
             note=json.dumps(summary, sort_keys=True))
        print(f"V7_READ_ONLY_COMPLETE accepted_live_candles={accepted_live} counts={summary}", flush=True)
        return 0 if accepted_live and common_fingerprints else 2
    finally:
        try:
            await iq.close()
        except Exception:
            pass
        finally:
            connection_module.websockets.connect = original_ws_connect
            wrapper.send = original_send


async def main() -> None:
    if not os.getenv("IQ_EMAIL") or not os.getenv("IQ_PASS"):
        raise SystemExit("IQ_EMAIL and IQ_PASS environment secrets required")
    code = await run_probe()
    if code:
        raise SystemExit(code)


if __name__ == "__main__":
    asyncio.run(main())
