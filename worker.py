import live
import net
import reports
import threading
import os
import time
import json
import sqlite3
import re

from pathlib import Path

import requests
import pandas as pd

from core import PROFILES, prepare, signals, warmup_bars
from poc import estimate_poc
import numpy as np

# === QUAD 30m engine (bulit into worker for single-file Railway deploy) ===




def _rma(s: pd.Series, n: int) -> pd.Series:
    return s.ewm(alpha=1.0 / n, adjust=False).mean()


def _atr(df: pd.DataFrame, n: int = 14) -> np.ndarray:
    high, low, close = df["high"], df["low"], df["close"]
    tr = pd.concat(
        [high - low, (high - close.shift()).abs(), (low - close.shift()).abs()],
        axis=1,
    ).max(axis=1)
    return _rma(tr, n).to_numpy(dtype=float)


def daily_regime(index: pd.DatetimeIndex, daily: pd.DataFrame | None) -> np.ndarray:
    """sign(close - EMA50) of the previous completed UTC day for every bar.

    daily index is expected to contain UTC day starts. A partial current-day
    candle is harmless because the lookup is for the previous day.
    """
    if daily is None or len(daily) < 55:
        return np.full(len(index), np.nan, dtype=float)
    d = daily.copy()
    d.index = pd.to_datetime(d.index, utc=True).tz_convert(None).normalize()
    d = d[~d.index.duplicated(keep="last")].sort_index()
    if len(d) < 55:
        return np.full(len(index), np.nan, dtype=float)
    ema = d["close"].ewm(span=50, adjust=False).mean()
    idx = pd.to_datetime(index, utc=True).tz_convert(None)
    target = idx.normalize() - pd.Timedelta(days=1)
    close_prev = d["close"].reindex(target).to_numpy(dtype=float)
    ema_prev = ema.reindex(target).to_numpy(dtype=float)
    return np.sign(close_prev - ema_prev)


def quad_signals(
    df: pd.DataFrame,
    daily: pd.DataFrame | None,
    q: float = 0.75,
    warmup: int = 600,
) -> dict:
    """Return event/allowed arrays for every closed bar in df.

    ev[i] is +1/-1 only on the first bar of a raw BB+RSI return event.
    allowed[i] adds POC, body, counter-trend daily regime and ATR quantile.
    No future bar is used: quantile is shifted, daily regime is previous day.
    """
    if len(df) < 2:
        empty = np.zeros(len(df), dtype=np.int8)
        return dict(ev=empty, allowed=np.zeros(len(df), dtype=bool), atr=np.zeros(len(df)), poc=np.full(len(df), np.nan), regime=np.zeros(len(df)))
    close = df["close"].astype(float)
    open_ = df["open"].astype(float)
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    atr = _atr(df, 14)

    mu = close.rolling(20).mean()
    dev = 2.0 * close.rolling(20).std(ddof=0)
    lo_band = mu - dev
    hi_band = mu + dev
    inside = (close >= lo_band) & (close <= hi_band)

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1.0 / 14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1.0 / 14, adjust=False).mean()
    rsi = (100.0 * gain / (gain + loss)).shift()

    long_raw = inside & (close.shift() < lo_band.shift()) & (rsi < 30)
    short_raw = inside & (close.shift() > hi_band.shift()) & (rsi > 70)
    long_raw = long_raw.fillna(False).astype(bool)
    short_raw = short_raw.fillna(False).astype(bool)

    ev = np.zeros(len(df), dtype=np.int8)
    ev[(long_raw & ~long_raw.shift(1, fill_value=False)).to_numpy()] = 1
    ev[(short_raw & ~short_raw.shift(1, fill_value=False)).to_numpy()] = -1
    if warmup > 0:
        ev[: min(warmup, len(ev))] = 0

    poc = np.full(len(df), np.nan, dtype=float)
    for i in np.flatnonzero(ev):
        if i >= 119:
            value = estimate_poc(df.iloc[i - 119 : i + 1])
            if value is not None:
                poc[i] = value

    vol = pd.Series(atr, index=df.index) / close
    edge = vol.shift(1).rolling(120).quantile(q)
    regime = daily_regime(df.index, daily)

    c = close.to_numpy(dtype=float)
    o = open_.to_numpy(dtype=float)
    ok = (
        (ev != 0)
        & np.isfinite(atr)
        & np.isfinite(poc)
        & ((c - poc) * ev > 0)
        & (vol.to_numpy(dtype=float) < edge.to_numpy(dtype=float))
        & ((c - o) * ev > 0)
        & (ev == -regime)
    )
    return dict(ev=ev, allowed=ok, atr=atr, poc=poc, regime=regime, vol=vol.to_numpy(), edge=edge.to_numpy())


def quad_profile(symbol: str, majors: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")) -> dict:
    """Risk multipliers and warm-up used by the QUAD 30m profile."""
    major = symbol in majors
    return dict(sl=3.0 if major else 6.0, tp=15.0, warmup=2400 if major else 600)

# === end QUAD engine ===

# ---------------------------------------------------------------------------
# Настройки из переменных Railway.
# TFS — список таймфреймов через запятую: 15m,30m,1h,4h.
# Если старая переменная TF задана одна, поддерживаем её как fallback.
# ---------------------------------------------------------------------------
STRATEGY = (os.getenv("STRATEGY") or "quad").strip().lower()
assert STRATEGY in ("quad", "d55"), "STRATEGY must be quad or d55"
_default_tfs = "30m" if STRATEGY == "quad" else "15m,30m,1h,4h"
_raw_tfs = os.getenv("TFS") or os.getenv("TF") or _default_tfs
TFS = list(dict.fromkeys(x.strip().lower() for x in _raw_tfs.split(",") if x.strip()))
TF_MIN = {"15m": 15, "30m": 30, "1h": 60, "4h": 240}
assert TFS and all(t in TF_MIN for t in TFS), "TFS must be from: 15m,30m,1h,4h"
if STRATEGY == "quad" and any(t != "30m" for t in TFS):
    print("WARNING: QUAD v1.1 uses only 30m; ignoring other TFS", flush=True)
    TFS = ["30m"]
STEP_MS = {t: TF_MIN[t] * 60_000 for t in TF_MIN}

BYBIT = "https://api.bybit.com"
CG = "https://api.coingecko.com/api/v3/coins/markets"
MAJORS = ("BTCUSDT", "ETHUSDT")
STABLES = {
    "USDT", "USDC", "USDE", "DAI", "FDUSD", "TUSD", "USDS", "BUSD",
    "PYUSD", "USDD", "USDP", "GUSD", "FRAX", "LUSD", "USTC", "USD1",
    "USDT0", "EURC", "EURT",
}

_last_request = 0.0


def _get(url, params, timeout=20):
    """HTTP-запрос через общий лимитер Bybit (~2 запроса/с + пауза при 429)."""
    return net.get(url, params=params, timeout=timeout, bybit="api.bybit.com" in url)


def _bybit_symbols():
    """Линейные USDT-контракты Bybit, которые сейчас торгуются."""
    out = []
    cursor = None
    while True:
        p = {"category": "linear", "limit": 1000}
        if cursor:
            p["cursor"] = cursor
        r = _get(BYBIT + "/v5/market/instruments-info", p)
        r.raise_for_status()
        j = r.json()
        if j.get("retCode") != 0:
            raise RuntimeError("Bybit instruments: " + str(j.get("retMsg")))
        data = j.get("result", {})
        for it in data.get("list", []):
            if it.get("quoteCoin") == "USDT" and it.get("status") == "Trading":
                out.append(it["symbol"])
        cursor = data.get("nextPageCursor")
        if not cursor:
            break
    return out


def _top100_rank():
    """Топ-100 CoinGecko по капитализации: {тикер: место}."""
    r = _get(CG, {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": 100,
        "page": 1,
        "sparkline": "false",
    }, timeout=25)
    r.raise_for_status()
    rows = r.json()
    if not isinstance(rows, list):
        raise RuntimeError("CoinGecko: unexpected response")
    rank = {}
    for row in rows:
        sym = str(row.get("symbol", "")).upper()
        if not sym or sym in STABLES:
            continue
        rank.setdefault(sym, int(row.get("market_cap_rank") or 9999))
    return rank


def build_universe(rank, instruments):
    """BTC/ETH + альты из топ-100, у которых есть USDT-контракт Bybit."""
    out = list(MAJORS)
    ranked = []
    for sym in instruments:
        if not sym.endswith("USDT"):
            continue
        base = sym[:-4]
        candidates = {base}
        # Bybit иногда называет контракт 1000PEPEUSDT вместо PEPEUSDT.
        for prefix in ("10000", "1000"):
            if base.startswith(prefix) and len(base) > len(prefix):
                candidates.add(base[len(prefix):])
        if candidates & STABLES:
            continue
        ranks = [rank[c] for c in candidates if c in rank]
        if ranks:
            ranked.append((min(ranks), sym))
    for _, sym in sorted(ranked):
        if sym not in out:
            out.append(sym)
    return out


def _parse_symbols(text):
    syms = [x.strip().upper() for x in text.split(",") if x.strip()]
    if not syms or any(not re.fullmatch(r"[A-Z0-9]+USDT", s) for s in syms):
        raise ValueError("SYMBOLS must be comma-separated Bybit USDT symbols")
    return list(dict.fromkeys(syms))


def load_universe(db):
    """Вернёт (список пар, удалось ли обновить топ-100)."""
    explicit = os.getenv("SYMBOLS", "").strip()
    if explicit:
        return _parse_symbols(explicit), True

    cached, cached_ts = None, 0
    row = db.execute("select v from meta where k='universe'").fetchone()
    if row:
        try:
            cached = json.loads(row[0])
            ts = db.execute("select v from meta where k='universe_ts'").fetchone()
            cached_ts = int(ts[0]) if ts else 0
        except Exception:
            cached = None

    # Кэш на 6 часов: CoinGecko не нужно дёргать каждую минуту.
    if cached and time.time() - cached_ts < 6 * 3600:
        return cached, True

    try:
        rank = _top100_rank()
        instruments = _bybit_symbols()
        syms = build_universe(rank, instruments)
        if len(syms) <= len(MAJORS):
            raise RuntimeError("top-100 did not match Bybit instruments")
        with db:
            db.execute("insert or replace into meta values('universe',?)", (json.dumps(syms),))
            db.execute("insert or replace into meta values('universe_ts',?)", (str(int(time.time())),))
        print(f"UNIVERSE updated: {len(syms)} pairs (top-100 matched, majors included)", flush=True)
        return syms, True
    except Exception as e:
        if cached:
            print("UNIVERSE ERROR:", str(e)[:200], "- using cached list", flush=True)
            return cached, False
        print("UNIVERSE ERROR:", str(e)[:200], "- majors only until retry", flush=True)
        return list(MAJORS), False


def profile_for(sym, tf):
    kind = "BTC/ETH" if sym in MAJORS else "Альткоины"
    return PROFILES[f"{kind} {tf.upper()}"]


def advance(st, side, hi, lo, close, atr, prof):
    """Как v16: новый противоположный сигнал разворачивает, тот же — повтор."""
    pos, tp, sl = st
    if (pos == 1 and (hi >= tp or lo <= sl)) or (pos == -1 and (lo <= tp or hi >= sl)):
        pos = 0
    action = None
    if side:
        action = "Повтор (без ордера)" if pos == side else "Разворот" if pos else "Вход"
        if pos != side:
            pos = side
            tp = close + side * prof["tp"] * atr
            sl = close - side * prof["sl"] * atr
    return [pos, tp, sl], action


def fetch_candles(sym, tf, end, n):
    """Последние n закрытых свечей. Возвращает {timestamp_ms: [o,h,l,c]}."""
    rows = {}
    interval = str(TF_MIN[tf])
    while len(rows) < n:
        lim = min(1000, n - len(rows))
        r = _get(BYBIT + "/v5/market/kline", {
            "category": "linear",
            "symbol": sym,
            "interval": interval,
            "end": end,
            "limit": lim,
        })
        r.raise_for_status()
        j = r.json()
        if j.get("retCode") != 0:
            raise RuntimeError("Bybit kline: " + str(j.get("retMsg")))
        batch = j.get("result", {}).get("list", [])
        if not batch:
            break
        before = len(rows)
        for row in batch:
            rows[int(row[0])] = [float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])]
        if len(batch) < lim or len(rows) == before:
            break
        end = min(rows) - 1
    return rows


def fetch_daily(sym, end, n=160):
    """Last n daily Bybit candles; current partial day is harmless for previous-day lookup."""
    rows = {}
    while len(rows) < n:
        lim = min(1000, n - len(rows))
        r = _get(BYBIT + "/v5/market/kline", {
            "category": "linear", "symbol": sym, "interval": "D",
            "end": end, "limit": lim,
        })
        r.raise_for_status()
        j = r.json()
        if j.get("retCode") != 0:
            raise RuntimeError("Bybit daily kline: " + str(j.get("retMsg")))
        batch = j.get("result", {}).get("list", [])
        if not batch:
            break
        before = len(rows)
        for row in batch:
            rows[int(row[0])] = [float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])]
        if len(batch) < lim or len(rows) == before:
            break
        end = min(rows) - 1
    return rows


DAILY_CACHE = {}


def daily_frame(sym, end):
    """Cache daily candles for a UTC day to avoid one extra request per 30m pass."""
    day_key = int(end // 86_400_000)
    item = DAILY_CACHE.get(sym)
    if item and item[0] == day_key and time.time() - item[1] < 21600:
        rows = item[2]
    else:
        rows = fetch_daily(sym, end, 160)
        DAILY_CACHE[sym] = (day_key, time.time(), rows)
    if not rows:
        raise RuntimeError("daily history empty")
    keys = sorted(rows)
    return pd.DataFrame(
        [rows[k] for k in keys],
        columns=["open", "high", "low", "close", "volume"],
        index=pd.to_datetime(keys, unit="ms", utc=True),
    )


def advance_quad(st, side, hi, lo, close, atr, prof):
    """QUAD exits only by TP/SL; an opposite signal never reverses a position."""
    pos, tp, sl = st
    if (pos == 1 and (hi >= tp or lo <= sl)) or (pos == -1 and (lo <= tp or hi >= sl)):
        pos = 0
        tp = 0.0
        sl = 0.0
    action = None
    if side:
        if pos == 0:
            pos = side
            tp = close + side * prof["tp"] * atr
            sl = close - side * prof["sl"] * atr
            action = "Вход"
        elif pos == side:
            action = "Повтор (без ордера)"
        # opposite side while a position is open: ignore, never reverse
    return [pos, tp, sl], action


def _settle_quad(db, k, o, h, l, c, side, ts, barstart):
    """QUAD settlement: only TP/SL; no reversal close. Independent of reports.py version."""
    t = db.execute("select id,side,tp,sl,posted from trades where k=? and closed is null", (k,)).fetchone()
    if not t:
        return
    ident, pos, tp, sl, posted = t
    take = h >= tp if pos == 1 else l <= tp
    stop = l <= sl if pos == 1 else h >= sl
    if (take or stop) and (posted is None or barstart < posted + 1000):
        why, price = "GAP", None
    elif (o - tp) * pos >= 0:
        why, price = "TP", tp
    elif (o - sl) * pos <= 0:
        why, price = "SL", o
    elif take and stop:
        why, price = "BOTH", None
    elif take:
        why, price = "TP", tp
    elif stop:
        why, price = "SL", sl
    else:
        return
    reports.close(db, ident, ts, why, price)


def _scan_one_quad(db, store, sym, tf, last):
    """QUAD 30m scanner: independent key suffix :Q keeps legacy D55 state untouched."""
    step = STEP_MS[tf]
    key = f"{sym}:{tf}:Q"
    prof = quad_profile(sym, MAJORS)
    rec = db.execute("select stamp,state from cursors where k=?", (key,)).fetchone()
    old = rec[0] if rec else None
    if old is not None and old >= last:
        return 0
    gap = 0 if old is None else max(0, (last - old) // step)
    reset = old is not None and gap > 4000
    if reset:
        print(f"RESET {key}: gap {gap} bars - bootstrap without historical alerts", flush=True)
        old = None
        gap = 0

    warm = int(prof["warmup"])
    if key not in store or old is None or gap == 0:
        store[key] = fetch_candles(sym, tf, last + step - 1, warm + 30)
    else:
        store[key].update(fetch_candles(sym, tf, last + step - 1, gap + 25))

    keys = sorted(store[key])
    if not keys or keys[-1] != last:
        raise RuntimeError("last closed candle not received")
    if len(keys) < max(warm, 400):
        raise RuntimeError("not enough history")
    if any(b - a != step for a, b in zip(keys, keys[1:])):
        raise RuntimeError("gap in candles")
    if old is not None and old not in store[key]:
        store[key] = fetch_candles(sym, tf, last + step - 1, warm + gap + 30)
        keys = sorted(store[key])
        if old not in store[key]:
            raise RuntimeError("cursor bar not found in history")

    df = pd.DataFrame(
        [store[key][k] for k in keys],
        columns=["open", "high", "low", "close", "volume"],
        index=pd.to_datetime(keys, unit="ms", utc=True),
    )
    daily = daily_frame(sym, last + step - 1)
    q = quad_signals(df, daily, q=0.75, warmup=warm)
    ev, allowed, atr = q["ev"], q["allowed"], q["atr"]
    o = df["open"].to_numpy(dtype=float)
    h = df["high"].to_numpy(dtype=float)
    l = df["low"].to_numpy(dtype=float)
    c = df["close"].to_numpy(dtype=float)

    send_events = rec is not None and old is not None and not reset
    start = keys.index(old) + 1 if send_events else 1
    st = json.loads(rec[1]) if send_events else [0, 0, 0]
    added = 0
    with db:
        db.execute("begin immediate")
        if reset:
            for (ident,) in db.execute("select id from trades where k=? and closed is null", (key,)).fetchall():
                reports.close(db, ident, last + step, "GAP", None)
        for i in range(start, len(keys)):
            side = int(ev[i])
            if send_events:
                _settle_quad(db, key, o[i], h[i], l[i], c[i], side, keys[i] + step, keys[i])
            action = None
            if side and not allowed[i]:
                st, _ = advance_quad(st, 0, h[i], l[i], c[i], atr[i], prof)
                if send_events:
                    print(f"QUAD BLOCK {key}: side={side} regime={q['regime'][i]} vol={q['vol'][i]:.8g} edge={q['edge'][i]:.8g}", flush=True)
            else:
                st, action = advance_quad(st, side, h[i], l[i], c[i], atr[i], prof)
            if send_events and action and sym in CURRENT:
                direction = "LONG" if side == 1 else "SHORT"
                if action == "Вход":
                    head = ("🟢" if side == 1 else "🔴") + f" Вход: {direction}"
                else:
                    head = f"🔁 Повтор (без ордера): {direction}"
                msg = (
                    f"📊 {sym} {tf} · QUAD\n"
                    f"{head}\n"
                    f"💵 Текущая цена - {c[i]:.8g}\n"
                    f"🎯 TP - {st[1]:.8g}\n"
                    f"🛑 SL - {st[2]:.8g}"
                )
                db.execute("insert or ignore into queue values(?,?)", (f"{key}:{keys[i]}", msg))
                if action == "Вход":
                    reports.open_trade(db, f"{key}:{keys[i]}", key, side, c[i], st[1], st[2], keys[i] + step, msg)
                added += 1
        db.execute("insert or replace into cursors values(?,?,?)", (key, last, json.dumps(st)))

    keep = warm + 200
    if len(keys) > keep:
        for k in keys[:-keep]:
            store[key].pop(k, None)
    return added


def scan_one(db, store, sym, tf, last):
    if STRATEGY == "quad" and tf == "30m":
        return _scan_one_quad(db, store, sym, tf, last)
    return _scan_one_d55(db, store, sym, tf, last)


def _scan_one_d55(db, store, sym, tf, last):
    """Обновляет свечи и курсор одной пары/ТФ; ставит новые события в очередь."""
    step = STEP_MS[tf]
    key = f"{sym}:{tf}"
    prof = profile_for(sym, tf)
    rec = db.execute("select stamp,state from cursors where k=?", (key,)).fetchone()
    old = rec[0] if rec else None
    if old is not None and old >= last:
        return

    gap = 0 if old is None else max(0, (last - old) // step)
    reset = old is not None and gap > 4000
    if reset:
        print(f"RESET {key}: gap {gap} bars - bootstrap without historical alerts", flush=True)
        old = None
        gap = 0

    if key not in store or old is None or gap == 0:
        n = warmup_bars(prof) + 30
        rows = fetch_candles(sym, tf, last + step - 1, n)
        store[key] = rows
    else:
        # На обычном шаге нужно всего несколько свечей; историю не перекачиваем.
        rows = fetch_candles(sym, tf, last + step - 1, gap + 25)
        store[key].update(rows)

    keys = sorted(store[key])
    if not keys or keys[-1] != last:
        raise RuntimeError("last closed candle not received")
    if len(keys) < max(prof["ema"], 400):
        raise RuntimeError("not enough history")
    if any(b - a != step for a, b in zip(keys, keys[1:])):
        raise RuntimeError("gap in candles")
    if old is not None and old not in store[key]:
        # После перезапуска или обрезки истории: один раз качаем с запасом.
        n = warmup_bars(prof) + gap + 30
        store[key] = fetch_candles(sym, tf, last + step - 1, n)
        keys = sorted(store[key])
        if old not in store[key]:
            raise RuntimeError("cursor bar not found in history")

    df = pd.DataFrame([store[key][k] for k in keys], columns=["open", "high", "low", "close", "volume"],
                      index=pd.to_datetime(keys, unit="ms", utc=True))
    P = prepare(df, prof["donch"], prof["ema"])
    L, S = signals(P, prof)

    send_events = rec is not None and old is not None and not reset
    start = keys.index(old) + 1 if send_events else 1
    st = json.loads(rec[1]) if send_events else [0, 0, 0]
    added = 0
    with db:
        db.execute('begin immediate')
        if reset:
            for (ident,) in db.execute('select id from trades where k=? and closed is null',(key,)).fetchall(): reports.close(db,ident,last+step,'GAP',None)
        for i in range(start, len(keys)):
            side = 1 if L[i] and not L[i - 1] else -1 if S[i] and not S[i - 1] else 0
            if send_events: reports.settle(db,key,P["o"][i],P["h"][i],P["l"][i],P["c"][i],side,keys[i]+step,keys[i])
            # Always evaluate the original signal first. A blocked opposite
            # signal closes the tracked position, but never opens a new one.
            value = estimate_poc(df.iloc[i-119:i+1]) if side and i >= 119 else None
            permitted = bool(side and value is not None and (P["c"][i] - value) * side > 0)
            if side and value is None:
                raise RuntimeError("POC unavailable; refusing to advance cursor")
            previous = st[0]
            if side and not permitted:
                st, _ = advance(st, 0, P["h"][i], P["l"][i], P["c"][i], P["atr"][i], prof)
                if st[0] == -side:
                    st = [0, 0, 0]
                    if send_events:
                        msg = f"📊 {sym} {tf}\n🔄 Противоположный сигнал: позиция закрыта; новый вход отклонён POC."
                        db.execute("insert or ignore into queue values(?,?)", (f"{key}:{keys[i]}:poc-close", msg))
                action = None
                print(f"POC BLOCK {key}: side={side} poc={value:.8g}", flush=True)
            else:
                st, action = advance(st, side, P["h"][i], P["l"][i], P["c"][i], P["atr"][i], prof)
            if send_events and action and sym in CURRENT:
                direction = "LONG" if side == 1 else "SHORT"
                if action == "Вход":
                    head = ("🟢" if side == 1 else "🔴") + f" Вход: {direction}"
                elif action == "Разворот":
                    head = f"🔄 Разворот: {direction}"
                else:
                    head = f"🔁 Повтор (без ордера): {direction}"
                msg = (
                    f"📊 {sym} {tf}\n"
                    f"{head}\n"
                    f"💰 Текущая цена - {P['c'][i]:.8g}\n"
                    f"🎯 TP - {st[1]:.8g}\n"
                    f"🛑 SL - {st[2]:.8g}"
                )
                db.execute("insert or ignore into queue values(?,?)", (f"{key}:{keys[i]}", msg))
                if action in ("Вход","Разворот"): reports.open_trade(db,f"{key}:{keys[i]}",key,side,P["c"][i],st[1],st[2],keys[i]+step,msg)
                added += 1
        db.execute("insert or replace into cursors values(?,?,?)",
                   (key, last, json.dumps(st)))

    # Не держим в памяти всю историю: только окно для индикаторов.
    keep = warmup_bars(prof) + 200
    if len(keys) > keep:
        for k in keys[:-keep]:
            store[key].pop(k, None)
    return added


def send(text):
    try:
        r = requests.post(
            "https://api.telegram.org/bot" + os.environ["TG_TOKEN"] + "/sendMessage",
            json={"chat_id": os.environ["TG_CHAT"], "text": text},
            timeout=15,
        )
    except requests.RequestException:
        raise RuntimeError("Telegram network error") from None
    try:
        ok = r.json().get("ok")
    except Exception:
        ok = False
    if not r.ok or not ok:
        raise RuntimeError("Telegram HTTP " + str(r.status_code))


def drain(db): pass  # dedicated Telegram delivery thread

CURRENT=set()

def main():
    for name in ("TG_TOKEN", "TG_CHAT"):
        assert os.environ.get(name), name + " missing"

    path = Path(os.getenv("DATA_DIR", "/data"))
    path.mkdir(exist_ok=True, parents=True)
    db = sqlite3.connect(path / "d55.sqlite")
    db.executescript(
        "create table if not exists cursors(k text primary key,stamp integer,state text);"
        "create table if not exists queue(id text primary key,msg text);"
        "create table if not exists meta(k text primary key,v text);"
    )

    db.execute('pragma journal_mode=WAL');db.execute('pragma busy_timeout=30000')
    reports.init(db)
    if not os.getenv('ADMIN_ID','').isdigit() or int(os.environ['ADMIN_ID'])<=0: raise ValueError('ADMIN_ID must be your positive personal Telegram user ID')
    threading.Thread(target=reports.admin,args=(path/'d55.sqlite',),daemon=True).start()
    live.start(path/'d55.sqlite')
    universe, ok = load_universe(db)
    print(f"START {'QUAD 30m v1.1' if STRATEGY == 'quad' else 'D55 legacy'} · strategy={STRATEGY} · Bybit · TFs={','.join(TFS)} · pairs={len(universe)}", flush=True)
    print("PAIRS:", ",".join(universe[:20]) + (" ..." if len(universe) > 20 else ""), flush=True)

    store = {}
    last_done = {tf: None for tf in TFS}
    announced = False
    next_universe = time.time() + (6 * 3600 if ok else 600)

    while True:
        now = time.time()
        if now >= next_universe:
            universe, ok = load_universe(db)
            print(f"UNIVERSE: {len(universe)} pairs", flush=True)
            next_universe = time.time() + (6 * 3600 if ok else 600)

        CURRENT.clear();CURRENT.update(universe)
        for tf in TFS:
            step = STEP_MS[tf]
            last = ((int(time.time() * 1000) - 15000) // step - 1) * step
            if last_done[tf] is not None and last <= last_done[tf]:
                continue

            t0 = time.time()
            good = err = sig = 0
            active=[k.split(":")[0] for (k,) in db.execute("select k from trades where closed is null") if k.split(":")[1] == tf]
            for i, sym in enumerate(dict.fromkeys([*universe,*active]), 1):
                try:
                    sig += scan_one(db, store, sym, tf, last) or 0
                    good += 1
                except Exception as e:
                    err += 1
                    print(f"SCAN ERROR {sym}:{tf}: {type(e).__name__}: {str(e)[:180]}", flush=True)
                if i % 20 == 0:
                    print(f"  {tf} {i}/{len(universe)} ok={good} err={err} signals={sig} {time.time()-t0:.0f}c", flush=True)
            if err == 0:
                last_done[tf] = last
            else:
                print(f"RETRY {tf}: failed pairs will be scanned again on next pass", flush=True)
            print(f"DONE {tf}: ok={good} err={err} signals={sig} {time.time()-t0:.0f}c", flush=True)

            try:
                drain(db)
            except Exception as e:
                print("SEND ERROR:", type(e).__name__, str(e)[:200], "- will retry", flush=True)

        try:
            if not announced:
                send(
                    f"{'QUAD 30m v1.1' if STRATEGY == 'quad' else 'D55 legacy'}: процесс запущен · Bybit · ТФ: {', '.join(TFS)} · пар: {len(universe)}. "
                    "Статус свечей — в Railway Logs."
                )
                announced = True
            drain(db)
        except Exception as e:
            print("SEND ERROR:", type(e).__name__, str(e)[:200], "- will retry", flush=True)

        time.sleep(20)


if __name__ == "__main__":
    main()
