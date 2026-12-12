#!/usr/bin/env python3
"""Read-only IQ Option realtime candle-path probe. No order methods are called."""
import asyncio, csv, inspect, json, os, sys, time
from datetime import datetime, timezone
from pathlib import Path

SYMBOL="front.eurusd-otc"; DURATION=60
RUN=os.getenv("GITHUB_RUN_ID",datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))
OUT=Path("logs"); OUT.mkdir(exist_ok=True)
CSV=OUT/f"iq_realtime_path_v4_{RUN}.csv"
SRC=OUT/f"myiq_dispatch_source_v4_{RUN}.txt"
FIELDS=["utc","kind","event_constant","event_name","active_id","timestamp","open","high","low","close","keys","note"]

def emit(**r):
    exists=CSV.exists()
    with CSV.open("a",newline="",encoding="utf-8") as f:
        w=csv.DictWriter(f,fieldnames=FIELDS,extrasaction="ignore")
        if not exists: w.writeheader()
        w.writerow({"utc":datetime.now(timezone.utc).isoformat(),**r}); f.flush()

def candle(x):
    if not isinstance(x,dict): return None
    d=x.get("msg") if isinstance(x.get("msg"),dict) else x
    aliases={"timestamp":("T","from_time","from","time","timestamp","t"),
             "open":("Open","open"),"high":("High","high","max"),
             "low":("Low","low","min"),"close":("Close","close")}
    o={}
    for k, names in aliases.items():
        for n in names:
            if d.get(n) is not None: o[k]=d[n]; break
    if len(o)!=5: return None
    try:
        t=float(o["timestamp"]); o["timestamp"]=int(t/1000 if t>10_000_000_000 else t)
        a,b,c,e=(float(o[k]) for k in ("open","high","low","close"))
        if min(a,b,c,e)<=0 or b<max(a,e) or c>min(a,e) or b<c: return None
        o.update(open=a,high=b,low=c,close=e); return o
    except Exception: return None

def event_constants():
    found=[]
    for n,m in list(sys.modules.items()):
        try: v=getattr(m,"EV_CANDLE_GENERATED")
        except Exception: continue
        if isinstance(v,str): found.append((n,v))
    found.sort(key=lambda x:(0 if "iqoption" in x[0].lower() else 1,x[0]))
    return found

def dump_source(dispatcher, constant):
    with SRC.open("w",encoding="utf-8") as f:
        f.write(f"python={sys.version}\\nEV_CANDLE_GENERATED={constant!r}\\n")
        f.write(f"dispatcher={type(dispatcher).__module__}.{type(dispatcher).__name__}\\n")
        try: f.write(inspect.getsource(type(dispatcher)))
        except Exception as e: f.write(f"dispatcher source unavailable: {type(e).__name__}\\n")
        for n,fn in inspect.getmembers(type(dispatcher),inspect.isfunction):
            try: f.write(f"\\n--- {n}{inspect.signature(fn)} ---\\n{inspect.getsource(fn)}")
            except Exception: pass

async def main():
    if os.getenv("TR_MODE","dry").lower()!="dry": raise SystemExit("DRY ONLY")
    from myiq import IQOption
    iq=IQOption(os.environ["IQ_EMAIL"],os.environ["IQ_PASS"])
    try:
        await asyncio.wait_for(iq.start(),60)
        raw=await asyncio.wait_for(iq.get_actives("turbo"),30)
        pairs=[]
        items=raw.items() if isinstance(raw,dict) else raw
        for item in items:
            if isinstance(raw,dict):
                aid,d=item; d=d if isinstance(d,dict) else getattr(d,"model_dump",lambda:{})()
                name=d.get("name") or d.get("ticker")
            else:
                d=item if isinstance(item,dict) else getattr(item,"model_dump",lambda:{})()
                aid=d.get("active_id",d.get("id")); name=d.get("name") or d.get("ticker")
            if name and str(name).strip().lower()==SYMBOL and aid is not None: pairs.append(int(aid))
        if len(pairs)!=1: raise RuntimeError(f"expected one exact turbo {SYMBOL}; matches={pairs}")
        aid=pairs[0]; disp=getattr(iq,"dispatcher",None)
        if disp is None: raise RuntimeError("dispatcher unavailable")
        constants=event_constants(); emit(kind="EVENT_CONSTANT_SCAN",note=json.dumps(constants))
        if not constants: raise RuntimeError("EV_CANDLE_GENERATED constant not found in loaded myiq modules")
        ev=constants[0][1]; dump_source(disp,ev)
        counts={"raw":0,"callback":0,"dispatcher":0}
        def observer(msg):
            counts["dispatcher"]+=1
            c=candle(msg)
            emit(kind="DISPATCHER_EVENT",event_constant=ev,
                 event_name=msg.get("name") if isinstance(msg,dict) else "",
                 active_id=msg.get("msg",{}).get("active_id","") if isinstance(msg,dict) and isinstance(msg.get("msg"),dict) else "",
                 timestamp=(c or {}).get("timestamp",""),open=(c or {}).get("open",""),
                 high=(c or {}).get("high",""),low=(c or {}).get("low",""),
                 close=(c or {}).get("close",""),keys=sorted(msg) if isinstance(msg,dict) else [])
        disp.add_listener(ev,observer)
        def cb(payload):
            counts["callback"]+=1; c=candle(payload)
            emit(kind="CALLBACK_RECEIVED",event_constant=ev,
                 active_id=payload.get("active_id","") if isinstance(payload,dict) else "",
                 timestamp=(c or {}).get("timestamp",""),open=(c or {}).get("open",""),
                 high=(c or {}).get("high",""),low=(c or {}).get("low",""),
                 close=(c or {}).get("close",""),keys=sorted(payload) if isinstance(payload,dict) else [])
        # Exact dispatcher observer; no guessed event string.
        ws=getattr(iq,"ws",None)
        previous_hook = getattr(ws,"on_message_hook",None) if ws is not None else None
        def raw_hook(msg):
            counts["raw"]+=1; c=candle(msg)
            emit(kind="RAW_WS_MESSAGE",event_constant=ev,
                 event_name=msg.get("name") if isinstance(msg,dict) else "",
                 timestamp=(c or {}).get("timestamp",""),keys=sorted(msg) if isinstance(msg,dict) else [])
            # Preserve the library's own time-sync hook.
            if callable(previous_hook): previous_hook(msg)
        if ws is not None and hasattr(ws,"on_message_hook"): ws.on_message_hook=raw_hook
        await asyncio.wait_for(iq.start_candles_stream(active_id=aid,duration=DURATION,callback=cb),30)
        emit(kind="SUBSCRIBE_RETURNED",event_constant=ev,active_id=aid)
        hist=await asyncio.wait_for(iq.get_candles(aid,DURATION,5),20)
        emit(kind="HISTORICAL_CONTROL",active_id=aid,note=f"records={len(hist)}")
        minutes=max(3,min(10,int(os.getenv("TR_MINUTES","5"))))
        until=time.monotonic()+minutes*60
        while time.monotonic()<until: await asyncio.sleep(1)
        emit(kind="FINAL_COUNTS",event_constant=ev,active_id=aid,note=json.dumps(counts,sort_keys=True))
        print(f"COMPLETE counts={counts} csv={CSV} source={SRC}",flush=True)
    finally:
        try: await iq.close()
        except Exception: pass

if __name__=="__main__":
    if not os.getenv("IQ_EMAIL") or not os.getenv("IQ_PASS"): raise SystemExit("IQ_EMAIL and IQ_PASS required")
    asyncio.run(main())
