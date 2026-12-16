#!/usr/bin/env python3
"""Read-only IQ Option Binary OTC polling probe. No balance switch; no orders."""
import asyncio, csv, json, os, sys, time
from datetime import datetime, timezone
from pathlib import Path

import myiq
from myiq import IQOption

OUT = Path("polling_probe_logs")
OUT.mkdir(exist_ok=True)
stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
csv_path = OUT / f"polling_{stamp}.csv"
json_path = OUT / f"summary_{stamp}.json"

def objdict(x):
    if isinstance(x, dict): return x
    for name in ("model_dump", "dict"):
        fn = getattr(x, name, None)
        if callable(fn):
            try:
                y = fn()
                if isinstance(y, dict): return y
            except Exception: pass
    return {k: getattr(x, k) for k in
            ("name","ticker","from","from_time","open","close","max","min")
            if hasattr(x, k)}

def epoch(v):
    n = int(float(v))
    if n > 10_000_000_000: n //= 1000
    if not 1_500_000_000 <= n <= 3_000_000_000:
        raise ValueError(f"invalid Unix timestamp: {n}")
    return n

def normalize(candles):
    rows = []
    for c in candles:
        d = objdict(c)
        t = next((d[k] for k in ("from_time","from","from_","time","t") if k in d), None)
        if t is None: raise ValueError("missing candle timestamp")
        def val(*keys):
            for k in keys:
                if k in d: return float(d[k])
            raise ValueError(f"missing price field {keys}")
        x = {"t": epoch(t), "o": val("open"), "h": val("max","high"),
             "l": val("min","low"), "c": val("close")}
        if min(x["o"],x["h"],x["l"],x["c"]) <= 0 or x["h"] < max(x["o"],x["c"]) or x["l"] > min(x["o"],x["c"]) or x["h"] < x["l"]:
            raise ValueError("invalid OHLC relationship")
        rows.append(x)
    rows.sort(key=lambda z:z["t"])
    if not rows or len({z["t"] for z in rows}) != len(rows):
        raise ValueError("empty candles or duplicate timestamps")
    return rows

async def main():
    email, password = os.getenv("IQ_EMAIL"), os.getenv("IQ_PASS")
    if not email or not password: raise SystemExit("IQ_EMAIL and IQ_PASS are required")
    minutes = int(os.getenv("PROBE_MINUTES","3"))
    limit = int(os.getenv("MAX_ASSETS","12"))
    if not 1 <= minutes <= 10 or not 1 <= limit <= 30:
        raise SystemExit("PROBE_MINUTES must be 1-10; MAX_ASSETS must be 1-30")
    iq = IQOption(email,password)
    summary = {"mode":"READ_ONLY_NO_ORDERS","library":getattr(myiq,"__version__","unknown"),
               "category":"binary","assets_found":0,"assets_polled":0,
               "assets_timestamp_advanced":0,"assets_ohlc_changed":0,"errors":[],"assets":[]}
    try:
        await asyncio.wait_for(iq.start(),75)
        catalog = await asyncio.wait_for(iq.get_actives("binary"),45)
        assets=[]
        for aid, detail in catalog.items():
            meta=objdict(detail)
            name=str(meta.get("name") or meta.get("ticker") or "").strip()
            if "otc" in name.lower(): assets.append((int(aid),name))
        assets.sort(key=lambda z:z[1].lower())
        summary["assets_found"]=len(assets)
        assets=assets[:limit]
        summary["assets_polled"]=len(assets)
        if not assets:
            raise RuntimeError("No OTC assets found in the Binary catalog; no Turbo/Blitz fallback is allowed.")
        old={}
        fields=["observed_utc","active_id","asset_name","poll","latest_candle_utc",
                "age_seconds","timestamp_advanced","ohlc_changed","status","note"]
        deadline=time.monotonic()+minutes*60
        poll=0
        with csv_path.open("w",newline="",encoding="utf-8") as f:
            w=csv.DictWriter(f,fieldnames=fields); w.writeheader()
            while time.monotonic()<deadline:
                poll+=1
                try:
                    raw=iq.get_server_timestamp()
                    now=epoch(raw) if raw else int(time.time())
                except Exception: now=int(time.time())
                for aid,name in assets:
                    try:
                        candles=normalize(await asyncio.wait_for(iq.get_candles(aid,60,5),20))
                        latest=candles[-1]; prior=old.get(aid)
                        advanced=bool(prior and latest["t"]>prior["t"])
                        changed=bool(prior and latest!=prior)
                        age=now-latest["t"]
                        status="FRESH" if -5 <= age <= 120 else ("FUTURE" if age < -5 else "STALE")
                        w.writerow({"observed_utc":datetime.now(timezone.utc).isoformat(),
                            "active_id":aid,"asset_name":name,"poll":poll,
                            "latest_candle_utc":datetime.fromtimestamp(latest["t"],timezone.utc).isoformat(),
                            "age_seconds":age,"timestamp_advanced":advanced,"ohlc_changed":changed,
                            "status":status,"note":"read-only snapshot; no order call"})
                        if advanced: summary["assets_timestamp_advanced"]+=1
                        if changed: summary["assets_ohlc_changed"]+=1
                        old[aid]=latest
                        item=next((a for a in summary["assets"] if a["active_id"]==aid),None)
                        if item is None:
                            item={"active_id":aid,"name":name,"fresh_polls":0,
                                  "timestamp_advanced":False,"ohlc_changed":False}
                            summary["assets"].append(item)
                        if status=="FRESH": item["fresh_polls"]+=1
                        item["timestamp_advanced"] |= advanced
                        item["ohlc_changed"] |= changed
                    except Exception as e:
                        summary["errors"].append({"active_id":aid,"name":name,
                            "type":type(e).__name__,"error":str(e)[:160]})
                        w.writerow({"observed_utc":datetime.now(timezone.utc).isoformat(),
                            "active_id":aid,"asset_name":name,"poll":poll,
                            "status":"FETCH_ERROR","note":f"{type(e).__name__}: {str(e)[:140]}"})
                    f.flush()
                await asyncio.sleep(15)
        summary["pass"]=any(a["timestamp_advanced"] or a["ohlc_changed"] for a in summary["assets"])
        summary["interpretation"]="Polling data changed on at least one Binary OTC asset." if summary["pass"] else "No candle change observed; freshness not verified."
        summary["csv"]=str(csv_path)
        json_path.write_text(json.dumps(summary,indent=2),encoding="utf-8")
        print("POLLING_PROBE_SUMMARY="+json.dumps(summary,sort_keys=True))
        return 0 if summary["pass"] else 2
    finally:
        try: await iq.close()
        except Exception: pass

if __name__=="__main__":
    try: raise SystemExit(asyncio.run(main()))
    except Exception as e:
        print(f"PROBE_FAILED: {type(e).__name__}: {str(e)[:240]}",file=sys.stderr)
        raise
