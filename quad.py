"""QUAD 30m (v1.1) signal engine.

Rules are intentionally independent from the legacy D55 core:
  * Bollinger(20, 2, ddof=0) + RSI(14) return inside the band;
  * POC 120 bars / 40 bins;
  * body in the trade direction;
  * previous completed UTC day close vs daily EMA(50), counter-trend;
  * ATR(14)/close below the 75th percentile of the previous 120 bars.
Only closed bars are evaluated. The caller decides entry/exit tracking.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from poc import estimate_poc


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
