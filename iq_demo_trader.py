# IQ Option DEMO trader v2 (hardened) - spike fade (strategy id: spikefade_v1) on the Blitz "-op" real-pair feed.
# DEMO ACCOUNT ONLY. Rules are unchanged from the backtested version; only safety, validation and logging were added.
# Modes (TR_MODE): dry = watch and log signals, no orders | test = 2 demo orders to measure real expiry | run = trade signals on the demo account
import os, sys, subprocess, asyncio, threading, getpass, time, csv, signal, glob
import numpy as np, pandas as pd

STRATEGY = 'spikefade_v1'
CI = os.environ.get('GITHUB_ACTIONS') == 'true'
TESTING = os.environ.get('TR_I_AM_TESTING') == 'yes' and not CI          # test hooks can never be switched on in GitHub Actions
FAST = TESTING and os.environ.get('TR_FAST') == '1'                       # strict: only the exact text "1", and only while testing
BASE = os.environ.get('TR_DIR') or (os.getcwd() if CI else ('/content' if os.path.isdir('/content') else '.'))
OUT_DIR = os.path.join(BASE, 'logs' if CI else 'output'); os.makedirs(OUT_DIR, exist_ok=True)
RUN_ID = os.environ.get('GITHUB_RUN_ID') or pd.Timestamp.now('UTC').strftime('%Y%m%d%H%M%S')
LOG = os.path.join(OUT_DIR, 'demo_trades_v2_' + pd.Timestamp.now('UTC').strftime('%Y%m%d_%H%M%S') + '.csv')    # one log file per run

EXPECT_IDS = {'EURUSD': 1861, 'GBPUSD': 1867, 'USDJPY': 1865, 'AUDUSD': 1870, 'EURJPY': 1864}   # names are verified against IQ's asset list at start
DEMO_TYPE = 4                       # IQ Option practice-balance type
STAKE = 1.0                         # fixed stake in the demo account's currency
ALLOWED_DURATIONS = (60, 120, 180)
MIN_PAYOUT, MAX_PAYOUT = 80, 100    # a pair is skipped if its live payout is outside this range (the real payout is logged for every signal)
MAX_OPEN_TRADES = 3                 # portfolio cap on simultaneously open (or unresolved) trades
COOLDOWN_S = 300                    # per-pair pause after every order
MAX_TRADES_PER_DAY = 80
MAX_DAILY_LOSS = 10.0               # stop opening trades for the rest of the UTC day at -10 (in stake units = 10 losses net)
MAX_RUN_LOSS = 15.0                 # stop the whole run at -15
MAX_CONSEC_LOSSES = 8               # stop opening trades for the rest of the UTC day
MAX_ERRORS_30MIN = 5
HIST, MIN_CONTIG = 150, 61          # candles fetched each minute / gap-free candles required (the backtest ignores the first 60 candles of a session, so 61 matches it)
RESULT_MAP = {'win': 'WIN', 'loose': 'LOSS', 'lose': 'LOSS', 'loss': 'LOSS', 'equal': 'DRAW', 'draw': 'DRAW'}
FIELDS = ['run_id', 'strategy', 'signal_id', 'signal_utc', 'pair', 'asset_id', 'direction', 'duration_s', 'payout_pct', 'candle_T', 'c_open', 'c_high',
          'c_low', 'c_close', 'atr14_prev', 'range_over_atr', 'forming_open', 'price_at_fetch', 'order_sent_utc', 'delay_s', 'balance_id', 'account_type',
          'currency', 'status', 'result_raw', 'pnl', 'pnl_raw', 'seconds_to_result', 'order_id', 'note']
MYIQ_VERSION = '0.1.3'
MYIQ_SHA256 = 'bf107f2adf4cb8d903d8d5f183ef3ed2b857ac7410be7dc3378b3f4d1e8708fc'      # published checksum of myiq-0.1.3-py3-none-any.whl on PyPI
STOP = threading.Event()


def _t(name, default):                       # test-only timeout overrides (ignored unless TESTING)
    v = os.environ.get(name)
    return float(v) if (TESTING and v) else default


class DataError(Exception): pass
class SafetyStop(Exception): pass


_SECRETS = set()
def register_secret(v):
    if v and len(str(v)) >= 4: _SECRETS.add(str(v))
def scrub(x):
    s = str(x)
    for sec in _SECRETS: s = s.replace(sec, '***')
    return s
def say(*a): print(scrub(' '.join(str(x) for x in a)), flush=True)


def log_row(**kw):
    new = not os.path.exists(LOG)
    with open(LOG, 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction='ignore', restval='')
        if new: w.writeheader()
        w.writerow({k: scrub(v) for k, v in kw.items()})


class Notifier:
    def __init__(self, token=None, chat=None): self.token, self.chat = token, chat
    def _post(self, method, **kw):
        if not self.token: return False
        try:
            import requests
            r = requests.post(f'https://api.telegram.org/bot{self.token}/{method}', timeout=30, **kw); ok = False
            try: ok = bool(r.json().get('ok'))
            except Exception: pass
            if not ok: say(f'   (telegram {method} failed: HTTP {r.status_code})')
            return ok
        except Exception as e:
            say(f'   (telegram {method} error: {type(e).__name__})'); return False
    def text(self, msg): say(msg); return self._post('sendMessage', data={'chat_id': self.chat, 'text': scrub(msg)[:3500]})
    def alert(self, msg): return self.text('ALERT: ' + msg)
    def trade(self, msg):
        say(msg)
        if os.environ.get('TG_EVERY_TRADE') == '1': self._post('sendMessage', data={'chat_id': self.chat, 'text': scrub(msg)[:3500]})
    def file(self, path):
        if self.token and os.path.exists(path):
            with open(path, 'rb') as fh: return self._post('sendDocument', data={'chat_id': self.chat}, files={'document': fh})


def as_dict(c):
    if isinstance(c, dict): return c
    for f in ('model_dump', 'dict'):
        fn = getattr(c, f, None)
        if callable(fn):
            try: return fn()
            except Exception: pass
    return {k: getattr(c, k) for k in dir(c) if not k.startswith('_') and not callable(getattr(c, k, None))}


def candles_to_df(cs):
    rows = [as_dict(c) for c in cs]
    if not rows: raise DataError('no candles returned')
    keys = set(rows[0].keys()); pick = lambda o: next((k for k in o if k in keys), None)
    kt, ko, kc, kh, kl = pick(['from_time', 'from', 'from_', 'time', 't']), pick(['open']), pick(['close']), pick(['max', 'high']), pick(['min', 'low'])
    if None in (kt, ko, kc, kh, kl): raise DataError(f'candle fields not recognised: {sorted(keys)}')
    try:
        d = pd.DataFrame({'T': [int(r[kt]) for r in rows], 'Open': [float(r[ko]) for r in rows], 'High': [float(r[kh]) for r in rows],
                          'Low': [float(r[kl]) for r in rows], 'Close': [float(r[kc]) for r in rows]})
    except (TypeError, ValueError) as e: raise DataError(f'unreadable candle values ({type(e).__name__})')
    if not np.isfinite(d[['Open', 'High', 'Low', 'Close']].to_numpy()).all(): raise DataError('non-finite OHLC values')
    if ((d['T'] < 1.5e9) | (d['T'] > 3e9)).any(): raise DataError('timestamps are not Unix seconds')
    if (d['T'] % 60 != 0).any(): raise DataError('timestamps are not minute-aligned')
    dup = d[d.duplicated('T', keep=False)]
    if len(dup) and (dup.groupby('T')[['Open', 'High', 'Low', 'Close']].nunique().max(axis=1) > 1).any(): raise DataError('conflicting duplicate candles')
    d = d.drop_duplicates('T').sort_values('T').reset_index(drop=True)
    bad = (d.High < d[['Open', 'Close']].max(axis=1) - 1e-9) | (d.Low > d[['Open', 'Close']].min(axis=1) + 1e-9) | (d.High < d.Low)
    if bad.any(): raise DataError(f'{int(bad.sum())} candle(s) with impossible high/low')
    return d


def contiguous_suffix(d):
    gaps = np.where(np.diff(d['T'].values) != 60)[0]
    return d.iloc[(gaps[-1] + 1 if len(gaps) else 0):].reset_index(drop=True)


def spike_signal(d):
    """Identical rule to the backtest: the last CLOSED candle's range > 3 x ATR14 (ATR measured before that candle); fade its colour."""
    d = contiguous_suffix(d)
    if len(d) < MIN_CONTIG: return None, f'only {len(d)} gap-free candles', {}
    h, l, c, o = d.High, d.Low, d.Close, d.Open
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rng = float(h.iloc[-1] - l.iloc[-1]); ref = float(atr.iloc[-2])
    if not np.isfinite(ref) or ref <= 0: return None, 'ATR not available', {}
    info = dict(candle_T=int(d['T'].iloc[-1]), c_open=float(o.iloc[-1]), c_high=float(h.iloc[-1]), c_low=float(l.iloc[-1]), c_close=float(c.iloc[-1]), atr14_prev=ref, range_over_atr=rng / ref)
    if not rng > 3 * ref: return None, f'range {rng / ref:.1f} x ATR', info
    if c.iloc[-1] < o.iloc[-1]: return 'call', f'spike {rng / ref:.1f} x ATR, red candle -> CALL', info
    if c.iloc[-1] > o.iloc[-1]: return 'put', f'spike {rng / ref:.1f} x ATR, green candle -> PUT', info
    return None, 'doji', info


async def nap(seconds):
    end = time.time() + seconds
    while time.time() < end and not STOP.is_set(): await asyncio.sleep(min(1.0, max(0.0, end - time.time())))


class State:
    def __init__(self):
        self.n = self.w = self.l = self.d = self.unres = 0; self.pnl = 0.0; self.consec = 0
        self.inflight = set(); self.locked_until = {}; self.ambiguous = {}; self.now = 0
        self.day = None; self.day_n = 0; self.day_pnl = 0.0; self.halt_day = None; self.halt_run = False
        self.error_times = []; self.pair_fail = {}; self.disabled = set(); self.tasks = []; self.seen = set(); self.stale = 0
        self.last_verify = 0.0; self.demo_start = None; self.short = set()


def load_seen_signals():
    seen = set()
    for f in glob.glob(os.path.join(OUT_DIR, 'demo_trades_v2_*.csv')):
        try: seen |= set(pd.read_csv(f, usecols=['signal_id'])['signal_id'].dropna().astype(str))
        except Exception: pass
    return seen


async def verify_accounts(iq, ctx, st):
    bs = [as_dict(b) for b in await asyncio.wait_for(iq.get_balances(), 20)]
    demo = [b for b in bs if b.get('id') == ctx['demo_id']]
    if not demo or demo[0].get('type') != DEMO_TYPE: raise SafetyStop('the selected balance is not a practice balance')
    for b in bs:
        if b.get('type') != DEMO_TYPE:
            base = ctx['baseline'].get(b.get('id'))
            if base is not None and abs(float(b.get('amount') or 0) - base) > 1e-6: raise SafetyStop('a REAL balance changed - stopping (fail closed)')
    st.last_verify = time.time()
    return float(demo[0].get('amount') or 0)


def resolve_ids(items):
    names = {}
    for x in items:
        try: names[str(x[1].get('name')).lower()] = int(x[0])
        except Exception: pass
    out = {}
    for pair, expected in EXPECT_IDS.items():
        found = names.get('front.' + pair.lower() + '-op')
        if found is None: say(f'  NOT CONFIRMED {pair}: no asset named front.{pair.lower()}-op in the Blitz list - pair will NOT be traded'); continue
        if found != expected: say(f'  FIXED {pair}: asset list says id {found}, not {expected} - using {found}')
        else: say(f'  confirmed {pair} = id {found}')
        out[pair] = found
    return out


async def verify_candle_clock(iq, ctx):
    pair, aid = next(iter(ctx['ids'].items()))
    d = candles_to_df(await asyncio.wait_for(iq.get_candles(aid, 60, 10), 20))
    lag = (iq.get_server_timestamp() or int(time.time())) - int(d['T'].iloc[-1])
    if not (0 <= lag < 180): raise DataError(f'the newest candle starts {lag}s before server time - unexpected timestamp convention')
    say(f'  candle clock check passed ({pair}: newest candle opened {lag}s ago, minute-aligned Unix seconds)')


async def place(iq, st, ctx, pair, aid, direction, duration, payout, sig, notify):
    rec = dict(run_id=RUN_ID, strategy=STRATEGY, signal_id=sig['signal_id'], signal_utc=sig['signal_utc'], pair=pair, asset_id=aid, direction=direction, duration_s=duration,
               payout_pct=payout, balance_id=ctx['demo_id'], account_type=DEMO_TYPE, currency=ctx['currency'], status='UNRESOLVED', **sig['info'])
    rec.update(forming_open=sig.get('forming_open', ''), price_at_fetch=sig.get('price_at_fetch', ''))
    st.inflight.add(pair); t0 = time.time(); ambiguous = False
    try:
        if iq.active_balance_id != ctx['demo_id']: raise SafetyStop('active balance is not the demo balance')
        if time.time() - st.last_verify > 120: await verify_accounts(iq, ctx, st)
        rec['order_sent_utc'] = pd.Timestamp.now('UTC').strftime('%H:%M:%S'); rec['delay_s'] = round(time.time() - sig['t_cycle'] + (sig['server'] - sig['minute_start']), 1)
        res = await asyncio.wait_for(iq.buy_blitz(aid, direction, STAKE, duration), timeout=_t('TR_ORDER_TIMEOUT', duration + 180))
        rec['seconds_to_result'] = round(time.time() - t0)
        raw = str(res.get('result')).strip().lower() if isinstance(res, dict) else 'not-a-dict'; rec['result_raw'] = raw
        rec['order_id'] = res.get('order_id', '') if isinstance(res, dict) else ''
        status = RESULT_MAP.get(raw)
        if status is None:
            st.unres += 1; rec.update(status='UNRESOLVED', note=f'unrecognised result {raw!r}: not counted as win, loss or draw'); notify.alert(f'{pair}: unrecognised order result {raw!r}')
        else:
            expected = {'WIN': STAKE * payout / 100.0, 'LOSS': -STAKE, 'DRAW': 0.0}[status]; note = ''; pnl_raw = res.get('pnl'); rec['pnl_raw'] = pnl_raw
            try: pnl = float(pnl_raw)
            except (TypeError, ValueError): pnl = expected; note = 'pnl missing: inferred from payout'
            else:
                if abs(pnl - expected) > 0.05: note = f'pnl {pnl:.2f} differs from expected {expected:.2f}'
            rec.update(status=status, pnl=round(pnl, 4), note=note)
            st.n += 1; st.pnl += pnl; st.day_pnl += pnl
            if status == 'WIN': st.w += 1; st.consec = 0
            elif status == 'LOSS': st.l += 1; st.consec += 1
            else: st.d += 1
            if st.day_pnl <= -MAX_DAILY_LOSS: st.halt_day = st.day; notify.alert(f'daily loss limit reached ({st.day_pnl:+.2f}); no new orders until the next UTC day')
            if st.consec >= MAX_CONSEC_LOSSES: st.halt_day = st.day; notify.alert(f'{st.consec} losses in a row; no new orders until the next UTC day')
            if st.pnl <= -MAX_RUN_LOSS: st.halt_run = True; notify.alert(f'run loss limit reached ({st.pnl:+.2f}); stopping')
            notify.trade(f'{pair} {direction.upper()} {duration}s -> {status} {pnl:+.2f} {ctx["currency"]} (took {rec["seconds_to_result"]}s, signal delay {rec["delay_s"]}s). ' + summary(st, ctx))
    except SafetyStop as e:
        STOP.set(); st.halt_run = True; rec.update(status='ERROR', note='SAFETY STOP: ' + str(e)); notify.alert('SAFETY STOP: ' + str(e))
    except asyncio.CancelledError:
        st.unres += 1; rec.update(status='UNRESOLVED', note='cancelled while the order may still be open'); raise
    except Exception as e:
        rejected = isinstance(e, RuntimeError) and 'abertura da ordem' in str(e) or isinstance(e, ValueError)
        st.error_times.append(st.now)
        if rejected: rec.update(status='ERROR', note='order rejected: ' + str(e)[:100])
        else:
            ambiguous = True; st.unres += 1; st.ambiguous[pair] = st.now + duration + 240
            rec.update(status='UNRESOLVED', note=f'{type(e).__name__}: order may be live; pair locked for {duration + 240}s ({str(e)[:80]})')
        notify.trade(f'{pair} order problem: {rec["note"]}')
    finally:
        st.inflight.discard(pair)
        if not ambiguous: st.locked_until[pair] = st.now + COOLDOWN_S
        log_row(**rec)


def block_reasons(st, pair, mode, no_new):
    now = st.now; r = []
    if mode == 'dry': r.append('dry run')
    if STOP.is_set(): r.append('stopping')
    if no_new: r.append('closing window (open orders must settle before the run ends)')
    if st.halt_run: r.append('run halted')
    if st.halt_day == st.day: r.append('daily halt')
    if pair in st.inflight: r.append('already open')
    if now < st.locked_until.get(pair, 0): r.append('cooldown')
    if now < st.ambiguous.get(pair, 0): r.append('unresolved earlier order')
    live = len(st.inflight) + sum(1 for p, u in st.ambiguous.items() if u > now and p not in st.inflight)
    if live >= MAX_OPEN_TRADES: r.append('portfolio cap')
    if st.day_n >= MAX_TRADES_PER_DAY: r.append('daily trade cap')
    return r


async def cycle(iq, st, ctx, mode, duration, notify, no_new):
    t_cycle = time.time(); server = iq.get_server_timestamp() or int(time.time())
    while not FAST and server % 60 < 1 and not STOP.is_set(): await asyncio.sleep(0.3); server = iq.get_server_timestamp() or int(time.time())
    data = {}
    for attempt in range(2):
        minute_start = server - server % 60; st.now = server
        active = [p for p in ctx['ids'] if p not in st.disabled]
        try: res = await asyncio.wait_for(asyncio.gather(*[iq.get_candles(ctx['ids'][p], 60, HIST) for p in active], return_exceptions=True), _t('TR_CANDLE_TIMEOUT', 25))
        except asyncio.TimeoutError: say('  candle request timed out'); res = []
        data = {}
        for p, cs in zip(active, res):
            try:
                if isinstance(cs, BaseException): raise DataError(f'candle request failed ({type(cs).__name__})')
                d = candles_to_df(cs); closed = d[d['T'] < minute_start].reset_index(drop=True)
                if len(closed) == 0 or int(closed['T'].iloc[-1]) != minute_start - 60: continue
                data[p] = (closed, d[d['T'] == minute_start]); st.pair_fail[p] = 0
            except DataError as e:
                st.pair_fail[p] = st.pair_fail.get(p, 0) + 1; say(f'  {p}: data problem - {e}')
                if st.pair_fail[p] >= 10: st.disabled.add(p); notify.alert(f'{p} disabled after 10 data failures in a row: {e}')
        if data or FAST: break
        await asyncio.sleep(1.5); server = iq.get_server_timestamp() or int(time.time())
    st.stale = 0 if data else st.stale + 1
    if st.stale >= 5: say('  WARNING: no fresh candles for 5 cycles in a row - feed behind or clock off; no signals can be detected.')
    day = pd.Timestamp(server, unit='s').strftime('%Y-%m-%d')
    if st.day != day: st.day, st.day_n, st.day_pnl = day, 0, 0.0
    for p, a in ctx['ids'].items():
        try: v = iq.get_profit_percent(a); ctx['payouts'][p] = v if isinstance(v, (int, float)) and not isinstance(v, bool) else 0
        except Exception: ctx['payouts'][p] = 0
    stamp = pd.Timestamp(server, unit='s').strftime('%H:%M:%S')
    for pair, (closed, forming) in data.items():
        try:
            aid = ctx['ids'][pair]; direction, why, info = spike_signal(closed)
            if direction is None:
                (st.short.add if why.startswith('only') else st.short.discard)(pair); continue
            sig_id = f'{STRATEGY}|{pair}|{info["candle_T"]}'
            if sig_id in st.seen: continue
            st.seen.add(sig_id); payout = ctx['payouts'].get(pair, 0); meta = iq.check_active(aid) or {}
            reasons = block_reasons(st, pair, mode, no_new)
            if not (MIN_PAYOUT <= payout <= MAX_PAYOUT): reasons.append(f'payout {payout} outside {MIN_PAYOUT}-{MAX_PAYOUT}')
            if meta.get('suspended') or meta.get('market_open') is False or meta.get('enabled') is False: reasons.append('asset closed or suspended')
            sig = dict(signal_id=sig_id, signal_utc=f'{day} {stamp}', info=info, t_cycle=t_cycle, server=server, minute_start=minute_start,
                       forming_open=float(forming.Open.iloc[0]) if len(forming) else '', price_at_fetch=float(forming.Close.iloc[0]) if len(forming) else '')
            if reasons:
                log_row(run_id=RUN_ID, strategy=STRATEGY, signal_id=sig_id, signal_utc=sig['signal_utc'], pair=pair, asset_id=aid, direction=direction, duration_s=duration,
                        payout_pct=payout, status='dry_signal' if mode == 'dry' else 'skipped', note=f'{why}; ' + ', '.join(reasons), **info)
                say(f'  {stamp} {pair}: {why} (payout {payout}%) -> not traded [{", ".join(reasons)}]'); continue
            st.day_n += 1; say(f'  {stamp} {pair}: {why} (payout {payout}%) -> placing demo order')
            st.tasks.append(asyncio.create_task(place(iq, st, ctx, pair, aid, direction, duration, payout, sig, notify)))
        except SafetyStop: raise
        except Exception as e:
            st.error_times.append(st.now); say(f'  {pair}: signal processing error {type(e).__name__}: {str(e)[:100]}')


async def settle(st, duration):
    pend = [t for t in st.tasks if not t.done()]
    if not pend: return
    say(f'Waiting for {len(pend)} open order(s) to settle...')
    done, pending = await asyncio.wait(pend, timeout=_t('TR_SETTLE_TIMEOUT', duration + 200))
    for t in pending: t.cancel()
    if pending: await asyncio.gather(*pending, return_exceptions=True)


def summary(st, ctx):
    if st.n == 0: return f'no finished trades yet (unresolved {st.unres})'
    pays = [p for p in ctx.get('payouts', {}).values() if p] or [84]; be = 100 / (1 + np.mean(pays) / 100)
    return f'{st.n} trades | {st.w}W {st.l}L {st.d}D | win rate {100 * st.w / max(1, st.w + st.l):.1f}% (break-even {be:.1f}% at payout {np.mean(pays):.0f}%) | net {st.pnl:+.2f} {ctx.get("currency", "")} | unresolved {st.unres}'


def cumulative_report():
    rows = []
    for f in sorted(glob.glob(os.path.join(OUT_DIR, 'demo_trades_v2_*.csv'))):
        try: rows.append(pd.read_csv(f))
        except Exception: say('could not read', os.path.basename(f))
    if not rows: return 'ALL RUNS: no v2 logs yet'
    d = pd.concat(rows, ignore_index=True); unres = int((d['status'] == 'UNRESOLVED').sum()); d = d[d['status'].isin(['WIN', 'LOSS', 'DRAW'])].copy()
    if d.empty: return f'ALL RUNS: no finished trades yet (unresolved {unres})'
    d['pay'] = pd.to_numeric(d['payout_pct'], errors='coerce'); d['pnl'] = pd.to_numeric(d['pnl'], errors='coerce').fillna(0)
    w = int((d.status == 'WIN').sum()); l = int((d.status == 'LOSS').sum()); k = max(1, w + l); p = w / k
    mean_p = float(d['pay'].mean()); be = 100 / (1 + mean_p / 100)      # exact break-even for a mix of payouts when the win rate does not depend on the payout
    z = 1.96; centre = (p + z * z / (2 * k)) / (1 + z * z / k); half = z * np.sqrt(p * (1 - p) / k + z * z / (4 * k * k)) / (1 + z * z / k)
    lo, hi = 100 * (centre - half), 100 * (centre + half)
    d['hour'] = d['signal_utc'].astype(str).str[:13]; g = d[d.status != 'DRAW'].groupby('hour').agg(w=('status', lambda s: int((s == 'WIN').sum())), n=('status', 'size'))
    blo = bhi = float('nan')
    if len(g) >= 10:                                                   # trades in the same hour share one market regime, so resample whole hours
        rng = np.random.default_rng(7); gw, gn = g['w'].values, g['n'].values
        idx = rng.integers(0, len(g), (2000, len(g))); rates = gw[idx].sum(1) / gn[idx].sum(1); blo, bhi = 100 * np.percentile(rates, 2.5), 100 * np.percentile(rates, 97.5)
    ok_lo = min(lo, blo) if np.isfinite(blo) else lo; ok_hi = max(hi, bhi) if np.isfinite(bhi) else hi
    verdict = 'too few trades to judge (need 200+)' if k < 200 else ('ABOVE break-even' if ok_lo > be else ('BELOW break-even' if ok_hi < be else 'inconclusive so far'))
    boot = f' | hour-clustered range {blo:.0f}-{bhi:.0f}%' if np.isfinite(blo) else ' | too few hours for a clustered range'
    return (f'ALL RUNS: {len(d)} trades | win rate {100 * p:.1f}% (95% range {lo:.0f}-{hi:.0f}%{boot}) | break-even {be:.1f}% at mean payout {mean_p:.0f}% | '
            f'realized net {d["pnl"].sum():+.2f} | unresolved {unres} | {verdict}')


async def run(email, pw, mode, duration, minutes, notify):
    from myiq import IQOption
    iq = IQOption(email, pw); st = State(); ctx = {'payouts': {}}
    try:
        await asyncio.wait_for(iq.start(), 60)
        try:
            from importlib import metadata; say('myiq version:', metadata.version('myiq'))
        except Exception: pass
        bals = [as_dict(b) for b in await asyncio.wait_for(iq.get_balances(), 20)]
        demo = [b for b in bals if b.get('type') == DEMO_TYPE]
        if not demo: notify.alert('no practice (demo) balance found on this account. Nothing will be traded.'); return 'fail'
        ctx.update(demo_id=demo[0]['id'], currency=demo[0].get('currency') or '?', baseline={b['id']: float(b.get('amount') or 0) for b in bals if b.get('type') != DEMO_TYPE})
        await iq.change_balance(ctx['demo_id'])
        if iq.active_balance_id != ctx['demo_id']: notify.alert('balance selection did not take effect. Nothing will be traded.'); return 'fail'
        st.demo_start = await verify_accounts(iq, ctx, st)
        say(f'Demo balance selected (type {DEMO_TYPE}), {st.demo_start} {ctx["currency"]}. Real balances are only read, never used.')
        if st.demo_start < 10 * STAKE: notify.alert('demo balance too small for this stake.'); return 'fail'
        acts = await asyncio.wait_for(iq.get_actives('turbo'), 30); items = list(acts.items()) if isinstance(acts, dict) else list(acts)
        ctx['ids'] = resolve_ids(items)
        if not ctx['ids']: notify.alert('none of the expected assets were found in the Blitz list.'); return 'fail'
        for p, a in ctx['ids'].items(): ctx['payouts'][p] = iq.get_profit_percent(a)
        say('Live Blitz payouts:', ctx['payouts'])
        await verify_candle_clock(iq, ctx)
        st.seen = load_seen_signals()
        notify.text(f'Demo trader v2 started ({mode}, {duration}s expiry, stake {STAKE} {ctx["currency"]}). Pairs: {sorted(ctx["ids"])}. Payouts: {ctx["payouts"]}')
        if mode == 'test':
            p = 'EURUSD' if 'EURUSD' in ctx['ids'] else next(iter(ctx['ids'])); pay = ctx['payouts'][p]; meta = iq.check_active(ctx['ids'][p]) or {}
            if not (MIN_PAYOUT <= pay <= MAX_PAYOUT) or meta.get('suspended') or meta.get('market_open') is False: notify.alert(f'{p} is not tradable right now (payout {pay}).'); return 'fail'
            say(f'\nTEST MODE: two demo orders on {p} (120 s and 180 s). About 7 minutes.')
            server = iq.get_server_timestamp() or int(time.time())
            for dur in (120, 180):
                st.now = server
                sig = dict(signal_id=f'test|{p}|{dur}|{int(time.time())}', signal_utc=pd.Timestamp.now('UTC').strftime('%Y-%m-%d %H:%M:%S'), info={}, t_cycle=time.time(), server=server, minute_start=server - server % 60)
                await place(iq, st, ctx, p, ctx['ids'][p], 'call', dur, pay, sig, notify)
            notify.text('Expiry test done - read "took ... s" in the log. ' + summary(st, ctx)); return 'ok'
        say(f'\nMode {mode}: {duration}s expiry, stake {STAKE} {ctx["currency"]}, {minutes} {"cycles" if FAST else "minutes"}. Stop button = clean stop.\n')
        t_start = time.time(); trade_until = t_start + minutes * 60 - (duration + 150); n = 0
        while not STOP.is_set() and ((n < minutes) if FAST else (time.time() < trade_until)):
            await (asyncio.sleep(0.05) if FAST else nap(max(0.0, 60 - (time.time() % 60)) + 1.5))
            if STOP.is_set(): break
            try: await cycle(iq, st, ctx, mode, duration, notify, no_new=(FAST and n >= minutes - 5))
            except SafetyStop: raise
            except Exception as e: st.error_times.append(st.now); say(f'  cycle error {type(e).__name__}: {str(e)[:100]}')
            n += 1
            if len([t for t in st.error_times if st.now - t < 1800]) >= MAX_ERRORS_30MIN: notify.alert('too many errors in 30 minutes; stopping.'); break
            if st.halt_run: notify.alert('run halted by a loss limit.'); break
            if n % 5 == 0: await verify_accounts(iq, ctx, st)
            if n % 10 == 0: say(f'  [status after {n} cycles] {summary(st, ctx)}' + (f' | too little clean history: {sorted(st.short)}' if st.short else ''))
            if n % 60 == 0: notify.text(f'Hourly status: {summary(st, ctx)} | live payouts {ctx["payouts"]}')
        STOP.set(); await settle(st, duration)
        end_amt = await verify_accounts(iq, ctx, st); delta = end_amt - st.demo_start
        ok = abs(delta - st.pnl) <= 0.05 + 0.005 * st.n          # allows for cent-level rounding
        notify.text(f'Reconciliation: demo balance changed {delta:+.2f} {ctx["currency"]}, logged P&L {st.pnl:+.2f}, unresolved {st.unres} -> ' + ('OK' if ok else 'MISMATCH: check unresolved or unlogged orders'))
        notify.text('RUN ENDED: ' + summary(st, ctx)); notify.text(cumulative_report()); notify.file(LOG)
        return 'ok' if ok or st.unres else 'fail'
    except SafetyStop as e: STOP.set(); notify.alert('SAFETY STOP: ' + str(e)); return 'fail'
    except DataError as e: STOP.set(); notify.alert('data check failed: ' + str(e)); return 'fail'
    finally:
        STOP.set()
        try: await settle(st, duration)
        except Exception: pass
        try: await iq.close()
        except Exception: pass


def install_myiq_verified():
    """Download the pinned wheel, check its SHA-256 against the published value, and only then install it."""
    import hashlib, tempfile
    tmp = tempfile.mkdtemp()
    r = subprocess.run([sys.executable, '-m', 'pip', 'download', f'myiq=={MYIQ_VERSION}', '--no-deps', '-d', tmp, '-q'])
    wheels = glob.glob(os.path.join(tmp, '*.whl'))
    if r.returncode != 0 or len(wheels) != 1: say('Could not download the pinned myiq library.'); return False
    with open(wheels[0], 'rb') as fh: digest = hashlib.sha256(fh.read()).hexdigest()
    if digest != MYIQ_SHA256: say(f'CHECKSUM MISMATCH for myiq {MYIQ_VERSION}: expected {MYIQ_SHA256[:12]}..., got {digest[:12]}.... Not installing.'); return False
    say(f'myiq {MYIQ_VERSION} checksum verified.')
    return subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', wheels[0]]).returncode == 0


def now_utc():
    f = os.environ.get('TR_FAKE_NOW')
    return pd.Timestamp(f, tz='UTC') if (f and TESTING) else pd.Timestamp.now('UTC')


def market_closed(ts):
    wd, h = ts.weekday(), ts.hour            # forex week: Sunday 22:00 UTC to Friday 22:00 UTC (each asset's own market_open flag is also checked before every order)
    return wd == 5 or (wd == 4 and h >= 22) or (wd == 6 and h < 22)


def main():
    if market_closed(now_utc()) and os.environ.get('TR_IGNORE_HOURS') != '1': say('Forex market is closed (weekend). Nothing to do this run.'); return
    ask = not CI
    email = os.environ.get('IQ_EMAIL') or (input('IQ Option email: ') if ask else None)
    pw = os.environ.get('IQ_PASS') or (getpass.getpass('IQ Option password (hidden): ') if ask else None)
    if not email or not pw: say('Missing IQ_EMAIL / IQ_PASS secrets.'); sys.exit(1)
    register_secret(email); register_secret(pw)
    mode = (os.environ.get('TR_MODE') or (input('Mode - type dry, test or run, then Enter [dry]: ').strip().lower() if ask else '') or 'dry')
    if mode not in ('dry', 'test', 'run'): say('Unknown mode:', mode); sys.exit(1)
    try:
        duration = int(os.environ.get('TR_DURATION') or 120)
        minutes = int(os.environ.get('TR_MINUTES') or ((input('How many minutes to run [60]: ').strip() or 60) if ask else 60))
    except ValueError: say('TR_DURATION and TR_MINUTES must be whole numbers.'); sys.exit(1)
    if duration not in ALLOWED_DURATIONS or not (1 <= minutes <= 345): say(f'Duration must be one of {ALLOWED_DURATIONS} and minutes 1-345.'); sys.exit(1)
    token = os.environ.get('TG_TOKEN'); chat = os.environ.get('TG_CHAT')
    if not token and ask and not os.environ.get('SKIP_TELEGRAM'):
        if input('Send trade messages to your Telegram test channel? (y/n): ').strip().lower().startswith('y'):
            token = getpass.getpass('Telegram bot token (hidden): ').strip(); chat = input('Telegram chat id: ').strip()
    register_secret(token)
    if chat and chat.isdigit() and chat.startswith('100') and len(chat) >= 12: chat = '-' + chat
    if not CI and not os.environ.get('SKIP_PIP') and not install_myiq_verified(): sys.exit(1)
    if CI:
        for sig in (signal.SIGTERM, signal.SIGINT): signal.signal(sig, lambda *a: STOP.set())          # a cancelled job stops trading cleanly
    say('\nDEMO ONLY: the script selects the practice balance itself, re-verifies the accounts while running, and stops if anything looks wrong.\n')
    box = {}
    def runner():
        try: box['status'] = asyncio.run(run(email, pw, mode, duration, minutes, Notifier(token, chat)))
        except BaseException as e: box['e'] = e
    t = threading.Thread(target=runner, daemon=True); t.start()
    try:
        while t.is_alive(): t.join(1.0)
    except KeyboardInterrupt:
        STOP.set(); say('\nStop requested: no new orders. Waiting for open trades to settle (press stop again to leave immediately).')
        try:
            while t.is_alive(): t.join(1.0)
        except KeyboardInterrupt: say('Left immediately. Any open demo trades still settle on IQ Option; they are NOT in the log.')
    if 'e' in box:
        msg = 'Stopped with an error: ' + scrub(box['e'])[:200]; say(msg)
        try: Notifier(token, chat).alert(msg)
        except Exception: pass
        sys.exit(1)
    say('Log file:', LOG)
    if box.get('status') == 'fail': sys.exit(1)


if __name__ == '__main__':
    main()
