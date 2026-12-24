import numpy as np
import pandas as pd


# ============ ПРОФИЛИ (совпадают с Pine) ============
# ключ: (канал, EMA, порог ADX, потолок ADX, стоп ATR, тейк ATR, буфер ATR, инверсия, OB, уровни)
PROFILES = {
    "BTC/ETH 1H":    dict(donch=120, ema=400,  adx_max=30.0, adx_cap=0.0,  sl=8.0, tp=15.0, buf=3.0, inv=True,  ob=False, lvl=True),
    "BTC/ETH 30M":   dict(donch=220, ema=800,  adx_max=30.0, adx_cap=50.0, sl=3.0, tp=15.0, buf=1.0, inv=True,  ob=True,  lvl=True),
    "BTC/ETH 15M":   dict(donch=440, ema=1600, adx_max=30.0, adx_cap=0.0,  sl=4.0, tp=20.0, buf=1.0, inv=True,  ob=True,  lvl=False),
    "BTC/ETH 4H":    dict(donch=55,  ema=200,  adx_max=30.0, adx_cap=0.0,  sl=3.0, tp=7.5,  buf=3.0, inv=True,  ob=True,  lvl=True),
    "Альткоины 4H":  dict(donch=55,  ema=200,  adx_max=25.0, adx_cap=50.0, sl=4.0, tp=10.0, buf=1.0, inv=False, ob=True,  lvl=True),
    "Альткоины 1H":  dict(donch=120, ema=400,  adx_max=30.0, adx_cap=50.0, sl=4.0, tp=7.5,  buf=1.0, inv=False, ob=True,  lvl=False),
    "Альткоины 30M": dict(donch=55,  ema=200,  adx_max=20.0, adx_cap=50.0, sl=6.0, tp=15.0, buf=1.0, inv=True,  ob=True,  lvl=True),
    "Альткоины 15M": dict(donch=440, ema=1600, adx_max=30.0, adx_cap=50.0, sl=4.0, tp=15.0, buf=3.0, inv=True,  ob=True,  lvl=True),
}


def rma(s, n):
    return pd.Series(s).ewm(alpha=1.0 / n, adjust=False).mean()



def _pivots(h, l, swing):
    n = len(h)
    ph = np.full(n, np.nan)
    pl = np.full(n, np.nan)
    for i in range(swing, n - swing):
        vh = h[i]; vl = l[i]
        okh = True; okl = True
        for k in range(i - swing, i + swing + 1):
            if k == i:
                continue
            if np.isnan(h[k]) or np.isnan(l[k]):
                okh = False; okl = False; break
            if h[k] >= vh:
                okh = False
            if l[k] <= vl:
                okl = False
        if okh:
            ph[i + swing] = vh
        if okl:
            pl[i + swing] = vl
    return ph, pl



def _orderblocks(c, o, h, l, bbr, sbr, oblb):
    n = len(c)
    obH = np.full(n, np.nan); obL = np.full(n, np.nan)
    oeH = np.full(n, np.nan); oeL = np.full(n, np.nan)
    cbH = np.nan; cbL = np.nan; ceH = np.nan; ceL = np.nan
    lbH = np.nan; lbL = np.nan; lbB = -10**9
    luH = np.nan; luL = np.nan; luB = -10**9
    for j in range(n):
        if bbr[j] and not np.isnan(lbH) and (j - lbB) <= oblb:
            cbH = lbH; cbL = lbL
        if sbr[j] and not np.isnan(luH) and (j - luB) <= oblb:
            ceH = luH; ceL = luL
        if c[j] < o[j]:
            lbH = h[j]; lbL = l[j]; lbB = j
        if c[j] > o[j]:
            luH = h[j]; luL = l[j]; luB = j
        if not np.isnan(cbL) and c[j] < cbL:
            cbH = np.nan; cbL = np.nan
        if not np.isnan(ceH) and c[j] > ceH:
            ceH = np.nan; ceL = np.nan
        obH[j] = cbH; obL[j] = cbL; oeH[j] = ceH; oeL[j] = ceL
    return obH, obL, oeH, oeL


def prepare(df, donch=55, ema_len=200, swing=3, oblb=12, obrb=12):
    """df: DataFrame с колонками open/high/low/close, индекс — DatetimeIndex (UTC, восходящий)."""
    T = df.copy()
    trv = pd.concat([T["high"] - T["low"],
                     (T["high"] - T["close"].shift()).abs(),
                     (T["low"] - T["close"].shift()).abs()], axis=1).max(axis=1)
    T["atr"] = rma(trv, 14)
    T["ema"] = T["close"].ewm(span=ema_len, adjust=False).mean()

    up = T["high"].diff(); dn = -T["low"].diff()
    pDM = pd.Series(np.where((up > dn) & (up > 0), up, 0.0), index=T.index)
    mDM = pd.Series(np.where((dn > up) & (dn > 0), dn, 0.0), index=T.index)
    tu = rma(trv, 14)
    T["pDI"] = 100 * rma(pDM, 14) / tu
    T["mDI"] = 100 * rma(mDM, 14) / tu
    ss = T["pDI"] + T["mDI"]
    T["adx"] = rma((100 * (T["pDI"] - T["mDI"]).abs() / ss.replace(0, np.nan)).fillna(0), 14)
    T["dHi"] = T["high"].shift(1).rolling(donch).max()
    T["dLo"] = T["low"].shift(1).rolling(donch).min()

    c_ = T["close"].values; o_ = T["open"].values
    h_ = T["high"].values; l_ = T["low"].values

    ph, pl = _pivots(h_, l_, swing)
    lsh = pd.Series(ph, index=T.index).ffill().values
    lsl = pd.Series(pl, index=T.index).ffill().values
    prev_c = np.roll(c_, 1); prev_c[0] = np.nan
    prev_sh = np.roll(lsh, 1); prev_sh[0] = np.nan
    prev_sl = np.roll(lsl, 1); prev_sl[0] = np.nan
    bbr = np.nan_to_num((c_ > lsh) & (prev_c <= prev_sh)).astype(np.bool_)
    sbr = np.nan_to_num((c_ < lsl) & (prev_c >= prev_sl)).astype(np.bool_)

    obH, obL, oeH, oeL = _orderblocks(c_, o_, h_, l_, bbr, sbr, oblb)

    bT = (~np.isnan(obL)) & (l_ <= obH) & (h_ >= obL) & (c_ >= obL)
    sT = (~np.isnan(oeL)) & (h_ >= oeL) & (l_ <= oeH) & (c_ <= oeH)
    ar = np.arange(len(T))

    def ago(mask):
        f = pd.Series(np.where(mask, ar, np.nan)).ffill().values
        return ar - f

    touchL = ago(bT) <= obrb
    touchS = ago(sT) <= obrb

    dz = T.resample("D").agg({"high": "max", "low": "min"})
    wz = T.resample("W-MON", label="left", closed="left").agg({"high": "max", "low": "min"})

    def Sh(x, k):
        return x.shift(k).reindex(T.index, method="ffill").values

    BIG = 1e20
    hs = [Sh(dz["high"], k) for k in (1, 2)] + [Sh(wz["high"], k) for k in (1,)]
    ls_ = [Sh(dz["low"], k) for k in (1, 2)] + [Sh(wz["low"], k) for k in (1,)]
    nearR = np.full(len(T), BIG); nearS = np.full(len(T), -BIG)
    for a in hs:
        a = np.nan_to_num(a, nan=BIG)
        nearR = np.minimum(nearR, np.where(a > c_, a, BIG))
    for a in ls_:
        a = np.nan_to_num(a, nan=-BIG)
        nearS = np.maximum(nearS, np.where(a < c_, a, -BIG))

    return dict(idx=T.index, o=o_, h=h_, l=l_, c=c_,
                atr=T["atr"].values, ema=T["ema"].values, adx=T["adx"].values,
                pDI=T["pDI"].values, mDI=T["mDI"].values,
                dHi=T["dHi"].values, dLo=T["dLo"].values,
                touchL=touchL, touchS=touchS, nearR=nearR, nearS=nearS)


def signals(P, prof):
    """Возвращает (L, S) — массивы 0/1. Логика 1:1 с make_signals из бэктеста."""
    c_ = P["c"]; adx = P["adx"]
    lo = adx < prof["adx_max"]; hi = adx >= prof["adx_max"]
    bUp = c_ > P["dHi"]; bDn = c_ < P["dLo"]
    tUp = c_ > P["ema"]; tDn = c_ < P["ema"]
    pDI, mDI = P["pDI"], P["mDI"]

    fadeUp = lo & bUp & tUp
    fadeDn = lo & bDn & tDn
    trendUp = hi & bUp & tUp & (pDI > mDI)
    trendDn = hi & bDn & tDn & (mDI > pDI)

    if prof["inv"]:
        L = fadeDn | trendUp
        S = fadeUp | trendDn
    else:
        L = fadeUp | trendDn
        S = fadeDn | trendUp

    capOk = (prof["adx_cap"] <= 0) | (adx <= prof["adx_cap"])
    L = L & capOk; S = S & capOk
    if prof["ob"]:
        L = L & P["touchL"]; S = S & P["touchS"]
    if prof["lvl"]:
        bf = prof["buf"] * P["atr"]
        L = L & ~((P["nearR"] < 1e19) & ((P["nearR"] - c_) <= bf))
        S = S & ~((P["nearS"] > -1e19) & ((c_ - P["nearS"]) <= bf))
    return L.astype(np.int8), S.astype(np.int8)


def warmup_bars(prof):
    """Сколько баров нужно, чтобы EMA и индикаторы устоялись."""
    return int(max(600, prof["ema"] * 3, prof["donch"] * 6))
