# IQ Option DEMO trader v1 - spike fade on the Blitz "-op" feed. DEMO ACCOUNT ONLY (refuses to run without a practice balance).
# Modes: dry = watch and log signals, no orders | test = 2 demo orders to measure real expiry/payout | run = trade signals on the demo account
# IQ Option DEMO trader for GitHub Actions - spike fade on the Blitz "-op" feed. DEMO ACCOUNT ONLY (refuses to run without a practice balance).
# Modes (TR_MODE): dry = watch and log signals, no orders | test = 2 demo orders to measure real expiry | run = trade signals on the demo account
import os, sys, subprocess, asyncio, threading, getpass, time, csv, signal, glob
import numpy as np, pandas as pd

CI = bool(os.environ.get('GITHUB_ACTIONS'))
BASE = os.environ.get('TR_DIR') or (os.getcwd() if CI else ('/content' if os.path.isdir('/content') else '.'))
OUT_DIR = os.path.join(BASE, 'logs' if CI else 'output'); os.makedirs(OUT_DIR, exist_ok=True)
LOG = os.path.join(OUT_DIR, 'demo_trades_' + pd.Timestamp.now('UTC').strftime('%Y%m%d_%H%M%S') + '.csv')     # one log file per run
OP_IDS = {'EURUSD': 1861, 'GBPUSD': 1867, 'USDJPY': 1865, 'AUDUSD': 1870, 'EURJPY': 1864}
STAKE = 1.0                  # dollars per trade on the demo account
MIN_PAYOUT = 84              # skip a pair if its live payout is below this
MAX_TRADES_PER_DAY = 80
MAX_ERRORS_IN_ROW = 5
HIST = 150                   # candles loaded each minute for the indicators
FAST = bool(os.environ.get('TR_FAST'))      # test hook only (no waiting for real minutes)
DEMO_TYPE = 4                # IQ Option balance type of the practice (demo) account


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
    if not rows: return None
    keys = set(rows[0].keys()); pick = lambda o: next((k for k in o if k in keys), None)
    kt, ko, kc, kh, kl = pick(['from', 'from_', 'time', 't']), pick(['open']), pick(['close']), pick(['max', 'high']), pick(['min', 'low'])
    if None in (kt, ko, kc, kh, kl): raise RuntimeError(f'candle fields not recognised: {sorted(keys)}')
    d = pd.DataFrame({'T': [int(r[kt]) for r in rows], 'Open': [float(r[ko]) for r in rows], 'High': [float(r[kh]) for r in rows],
                      'Low': [float(r[kl]) for r in rows], 'Close': [float(r[kc]) for r in rows]})
    return d.drop_duplicates('T').sort_values('T').reset_index(drop=True)


def spike_signal(d):
    """Exactly the rule that was backtested: the last CLOSED candle's range > 3 x ATR14 (measured before it); fade its direction."""
    if d is None or len(d) < 70: return None, 'not enough candles'
    if not (d['T'].diff().iloc[-61:].dropna() == 60).all(): return None, 'gap in the last hour'
    h, l, c, o = d.High, d.Low, d.Close, d.Open
    tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rng = float(h.iloc[-1] - l.iloc[-1]); ref = float(atr.iloc[-2])
    if not rng > 3 * ref: return None, f'range {rng / ref:.1f} x ATR'
    if c.iloc[-1] < o.iloc[-1]: return 'call', f'spike {rng / ref:.1f} x ATR, red candle -> CALL'
    if c.iloc[-1] > o.iloc[-1]: return 'put', f'spike {rng / ref:.1f} x ATR, green candle -> PUT'
    return None, 'doji'


STOP = threading.Event()


async def nap(seconds):
    """sleep in 1-second steps so the stop flag is noticed quickly"""
    end = time.time() + seconds
    while time.time() < end and not STOP.is_set(): await asyncio.sleep(min(1.0, max(0.0, end - time.time())))


class State:
    def __init__(self): self.n = self.w = self.l = self.d = 0; self.pnl = 0.0; self.errors = 0; self.open = set(); self.day = None; self.day_n = 0; self.tasks = []; self.stale = 0


def log_row(row):
    new = not os.path.exists(LOG)
    with open(LOG, 'a', newline='') as f:
        w = csv.writer(f)
        if new: w.writerow(['signal_utc', 'pair', 'direction', 'duration_s', 'payout_pct', 'result', 'pnl', 'seconds_to_result', 'note'])
        w.writerow(row)


class Notifier:
    def __init__(self, token=None, chat=None): self.token, self.chat = token, chat
    def text(self, msg):
        print(msg)
        if not self.token: return
        try:
            import requests
            requests.post(f'https://api.telegram.org/bot{self.token}/sendMessage', data={'chat_id': self.chat, 'text': msg}, timeout=20)
        except Exception as e: print('   (telegram send failed:', type(e).__name__, ')')
    def trade(self, msg):
        print(msg)
        if os.environ.get('TG_EVERY_TRADE') == '1': self.text(msg)
    def file(self, path):
        if not self.token: return
        try:
            import requests
            with open(path, 'rb') as fh: requests.post(f'https://api.telegram.org/bot{self.token}/sendDocument', data={'chat_id': self.chat}, files={'document': fh}, timeout=120)
        except Exception as e: print('   (telegram file send failed:', type(e).__name__, ')')


def cumulative_report():
    rows = []
    for f in sorted(glob.glob(os.path.join(OUT_DIR, 'demo_trades*.csv'))):
        try: rows.append(pd.read_csv(f))
        except Exception: pass
    if not rows: return 'ALL RUNS: no trade logs yet'
    d = pd.concat(rows, ignore_index=True); d = d[d['result'].isin(['win', 'loose', 'equal'])]
    if d.empty: return 'ALL RUNS: no finished trades in the logs yet'
    w = int((d['result'] == 'win').sum()); l = int((d['result'] == 'loose').sum()); k = max(1, w + l)
    pay = float(pd.to_numeric(d['payout_pct'], errors='coerce').mean()); be = 100 / (1 + pay / 100)
    p = w / k; z = 1.96; centre = (p + z * z / (2 * k)) / (1 + z * z / k); half = z * np.sqrt(p * (1 - p) / k + z * z / (4 * k * k)) / (1 + z * z / k)
    lo, hi = 100 * (centre - half), 100 * (centre + half); pnl = float(pd.to_numeric(d['pnl'], errors='coerce').sum())
    verdict = 'ABOVE break-even' if lo > be else ('BELOW break-even' if hi < be else 'inconclusive so far')
    return f'ALL RUNS: {len(d)} trades | win rate {100 * p:.1f}% (95% range {lo:.0f}-{hi:.0f}%) | break-even {be:.1f}% at avg payout {pay:.0f}% | net {pnl:+.2f} USD | {verdict}'


def summary(st, payouts):
    if st.n == 0: return 'no finished trades yet'
    wr = 100 * st.w / max(1, st.w + st.l); avg_p = np.mean([p for p in payouts.values() if p]) if payouts else 90
    return f'{st.n} trades | {st.w}W {st.l}L {st.d}D | win rate {wr:.1f}% (break-even at {avg_p:.0f}% payout: {100 / (1 + avg_p / 100):.1f}%) | net {st.pnl:+.2f} USD'


async def place(iq, st, demo_id, pair, aid, direction, duration, payout, note, notify):
    t0 = time.time(); sig_utc = pd.Timestamp.now('UTC').strftime('%Y-%m-%d %H:%M:%S')
    try:
        if iq.active_balance_id != demo_id: raise SystemExit('SAFETY STOP: active balance is not the demo balance')
        res = await asyncio.wait_for(iq.buy_blitz(aid, direction, STAKE, duration), timeout=duration + 150)
        outcome = str(res.get('result')); pnl = float(res.get('pnl') or 0); secs = time.time() - t0
        st.n += 1; st.pnl += pnl; st.errors = 0
        if outcome == 'win': st.w += 1
        elif outcome == 'loose': st.l += 1
        else: st.d += 1
        log_row([sig_utc, pair, direction, duration, payout, outcome, f'{pnl:.2f}', f'{secs:.0f}', note])
        notify.trade(f'{pair} {direction.upper()} {duration}s -> {outcome.upper()} {pnl:+.2f} (took {secs:.0f}s). Total: ' + summary(st, {}))
    except SystemExit: raise
    except Exception as e:
        st.errors += 1; log_row([sig_utc, pair, direction, duration, payout, 'ERROR', '', f'{time.time() - t0:.0f}', str(e)[:120]])
        notify.trade(f'{pair} order failed: {str(e)[:120]}')
    finally:
        st.open.discard(pair)


async def cycle(iq, st, mode, duration, demo_id, notify, payouts):
    data = {}
    for attempt in range(2):
        server = iq.get_server_timestamp() or int(time.time())
        while not FAST and server % 60 < 1 and not STOP.is_set(): await asyncio.sleep(0.3); server = iq.get_server_timestamp() or int(time.time())   # wait until the server clock passes :01
        minute_start = server - server % 60
        res = await asyncio.gather(*[iq.get_candles(aid, 60, HIST) for aid in OP_IDS.values()], return_exceptions=True)
        data = {}
        for (pair, aid), cs in zip(OP_IDS.items(), res):
            if isinstance(cs, Exception): print(f'  {pair}: candle request failed ({type(cs).__name__})'); continue
            d = candles_to_df(cs)
            if d is None: continue
            d = d[d['T'] < minute_start].reset_index(drop=True)                       # closed candles only
            if len(d) and int(d['T'].iloc[-1]) == minute_start - 60: data[pair] = d    # the newest closed candle must be the one that just ended
        if data or FAST: break
        await asyncio.sleep(1.5)                                                       # candle not published yet: try once more
    st.stale = 0 if data else st.stale + 1
    if st.stale >= 5: print('  WARNING: no fresh candles for 5 cycles in a row - the candle feed is behind or the clock is off. No signals can be detected.')
    day = pd.Timestamp(server, unit='s').strftime('%Y-%m-%d')
    if st.day != day: st.day, st.day_n = day, 0
    for pair, d in data.items():
        aid = OP_IDS[pair]
        direction, why = spike_signal(d)
        if direction is None: continue
        payout = iq.get_profit_percent(aid); payouts[pair] = payout
        info = iq.check_active(aid) or {}
        blocked = (payout < MIN_PAYOUT) or info.get('suspended', False) or (info.get('market_open', True) is False) or (info.get('enabled', True) is False)
        stamp = pd.Timestamp(server, unit='s').strftime('%H:%M:%S')
        if mode == 'dry' or blocked or pair in st.open or st.day_n >= MAX_TRADES_PER_DAY or STOP.is_set():
            reason = 'dry run' if mode == 'dry' else ('stopping' if STOP.is_set() else ('payout/market blocked' if blocked else ('already open' if pair in st.open else 'daily cap')))
            log_row([f'{day} {stamp}', pair, direction, duration, payout, 'skipped', '', '', f'{why}; {reason}']); print(f'  {stamp} {pair}: {why} (payout {payout}%) -> not traded [{reason}]'); continue
        st.open.add(pair); st.day_n += 1
        print(f'  {stamp} {pair}: {why} (payout {payout}%) -> placing demo order')
        st.tasks.append(asyncio.create_task(place(iq, st, demo_id, pair, aid, direction, duration, payout, why, notify)))


async def run(email, pw, mode, duration, minutes, notify):
    from myiq import IQOption
    iq = IQOption(email, pw); await iq.start()
    try:
        bals = await iq.get_balances()
        demo = [b for b in bals if as_dict(b).get('type') == DEMO_TYPE]
        if not demo: notify.text('STOP: no practice (demo) balance found on this account. Nothing will be traded.'); return 'fail'
        demo_id = as_dict(demo[0])['id']; demo_amt = as_dict(demo[0]).get('amount', 0)
        await iq.change_balance(demo_id)
        print(f'Demo balance selected (type {DEMO_TYPE}), amount {demo_amt}. Real balances are never touched.')
        if demo_amt < 10 * STAKE: notify.text('STOP: demo balance too small for this stake.'); return 'fail'
        try: await iq.get_actives('turbo')
        except Exception as e: print('could not load the asset list:', str(e)[:80])
        payouts = {p: iq.get_profit_percent(a) for p, a in OP_IDS.items()}
        print('Live Blitz payouts:', payouts)
        notify.text(f'Demo trader started ({mode}, {duration}s). Live payouts: {payouts}')
        if not any(payouts.values()): print('WARNING: all payouts read 0 - orders would be sent with payout 0 and may be rejected. Paste this output to Claude.')
        st = State()
        if mode == 'test':
            print('\nTEST MODE: two demo orders on EURUSD to measure the real expiry (120 s and 180 s). This takes about 7 minutes.')
            for dur in (120, 180):
                st.open.add('EURUSD'); await place(iq, st, demo_id, 'EURUSD', OP_IDS['EURUSD'], 'call', dur, payouts['EURUSD'], 'expiry test', notify)
            notify.text('Expiry test done. Check the "took ... s" numbers in the run log.'); return 'ok'
        print(f'\nMode: {mode}. Duration {duration}s, stake {STAKE} USD, {minutes} {"cycles" if FAST else "minutes"}. Stop with the stop button at any time.\n')
        t_end = time.time() + minutes * 60; n_cycles = 0
        while ((n_cycles < minutes) if FAST else (time.time() < t_end)) and not STOP.is_set():
            if not FAST: await nap(max(0.0, 60 - (time.time() % 60)) + 1.5)       # wait for the next candle to close
            if STOP.is_set(): break
            await cycle(iq, st, mode, duration, demo_id, notify, payouts); n_cycles += 1
            if st.errors >= MAX_ERRORS_IN_ROW: notify.text('STOP: too many errors in a row.'); break
            if n_cycles % 10 == 0: print(f'  [status after {n_cycles} cycles] {summary(st, payouts)}')
            if n_cycles % 60 == 0: notify.text(f'Hourly status: {summary(st, payouts)}')
        if st.tasks:
            print('No new orders. Waiting for open trades to finish (up to about 4 minutes)...'); await asyncio.gather(*st.tasks, return_exceptions=True)
        notify.text('RUN ENDED: ' + summary(st, payouts)); notify.text(cumulative_report()); print(cumulative_report())
        return 'ok'
    finally:
        try: await iq.close()
        except Exception: pass


def now_utc():
    f = os.environ.get('TR_FAKE_NOW')
    return pd.Timestamp(f, tz='UTC') if f else pd.Timestamp.now('UTC')


def market_closed(ts):
    wd, h = ts.weekday(), ts.hour          # Monday = 0 ... Sunday = 6; the forex week runs Sunday 22:00 UTC to Friday 22:00 UTC
    return wd == 5 or (wd == 4 and h >= 22) or (wd == 6 and h < 22)


def main():
    if market_closed(now_utc()) and not os.environ.get('TR_IGNORE_HOURS'):
        print('Forex market is closed (weekend). Nothing to do this run.'); return
    ask = not CI
    email = os.environ.get('IQ_EMAIL') or (input('IQ Option email: ') if ask else None)
    pw = os.environ.get('IQ_PASS') or (getpass.getpass('IQ Option password (hidden): ') if ask else None)
    if not email or not pw: print('Missing IQ_EMAIL / IQ_PASS secrets.'); sys.exit(1)
    mode = (os.environ.get('TR_MODE') or (input('Mode - type dry, test or run, then Enter [dry]: ').strip().lower() if ask else '') or 'dry')
    if mode not in ('dry', 'test', 'run'): print('Unknown mode:', mode); sys.exit(1)
    duration = int(os.environ.get('TR_DURATION') or 120)
    minutes = int(os.environ.get('TR_MINUTES') or ((input('How many minutes to run [60]: ').strip() or 60) if ask else 60))
    token = os.environ.get('TG_TOKEN'); chat = os.environ.get('TG_CHAT')
    if not token and ask and not os.environ.get('SKIP_TELEGRAM'):
        if input('Send trade messages to your Telegram test channel? (y/n): ').strip().lower().startswith('y'):
            token = getpass.getpass('Telegram bot token (hidden): ').strip(); chat = input('Telegram chat id: ').strip()
    if chat and chat.isdigit() and chat.startswith('100') and len(chat) >= 12: chat = '-' + chat
    if not os.environ.get('SKIP_PIP') and not CI: subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', 'myiq'], check=False)
    if CI:
        for sig in (signal.SIGTERM, signal.SIGINT): signal.signal(sig, lambda *a: STOP.set())      # a cancelled job stops trading cleanly
    print('\nDEMO ONLY: the script selects the practice balance itself and stops if it cannot find one.\n')
    box = {}
    def runner():
        try: box['status'] = asyncio.run(run(email, pw, mode, duration, minutes, Notifier(token, chat)))
        except BaseException as e: box['e'] = e
    t = threading.Thread(target=runner, daemon=True); t.start()
    try:
        while t.is_alive(): t.join(1.0)
    except KeyboardInterrupt:
        STOP.set(); print('\nStop requested: no new orders will be placed. Waiting for open trades to settle (press stop again to leave immediately).')
        try:
            while t.is_alive(): t.join(1.0)
        except KeyboardInterrupt: print('Left immediately. Any open demo trades still settle on IQ Option.')
    if 'e' in box:
        msg = 'Stopped with an error: ' + str(box['e'])[:200]; print(msg)
        try: Notifier(token, chat).text(msg)
        except Exception: pass
        sys.exit(1)
    print('Log file:', LOG)
    if box.get('status') == 'fail': sys.exit(1)


main()
