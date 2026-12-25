"""POC approximation: uniform volume across each candle's high-low range."""
import math
import numpy as np

def estimate_poc(window, bins=40):
    if len(window) != 120:
        return None
    lo = window['low'].to_numpy(dtype=float)
    hi = window['high'].to_numpy(dtype=float)
    vol = window['volume'].to_numpy(dtype=float)
    if not (np.isfinite(lo).all() and np.isfinite(hi).all() and np.isfinite(vol).all()) or (vol < 0).any() or np.sum(vol) <= 0 or (hi < lo).any():
        return None
    bottom, top = float(lo.min()), float(hi.max())
    if top == bottom:
        return float(window['close'].iloc[-1])
    width = (top-bottom)/bins
    weights = np.zeros(bins)
    for a,b,v in zip(lo,hi,vol):
        k0=max(0,min(bins-1,math.floor((a-bottom)/width)))
        k1=max(0,min(bins-1,math.floor((b-bottom)/width)))
        if b <= a or k0 == k1:
            weights[k0] += v
        else:
            density=v/(b-a)
            weights[k0] += density*max(0.,bottom+(k0+1)*width-a)
            weights[k1] += density*max(0.,b-(bottom+k1*width))
            for k in range(k0+1,k1): weights[k] += density*width
    return bottom+(int(np.argmax(weights))+.5)*width
