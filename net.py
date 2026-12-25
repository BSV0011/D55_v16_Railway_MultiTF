"""Общий ограничитель запросов к Bybit для сканера и мониторинга сделок."""
import os
import random
import threading
import time

import requests

_LOCK = threading.Lock()
_NEXT = 0.0
_COOLDOWN = 0.0
# По умолчанию ~2 запроса/с. При лимите Bybit все потоки ждут общий cooldown.
MIN_INTERVAL = float(os.getenv("BYBIT_MIN_INTERVAL", "0.5"))


def _pace():
    global _NEXT
    while True:
        with _LOCK:
            now = time.time()
            wait = max(_NEXT, _COOLDOWN) - now
            if wait <= 0:
                _NEXT = now + MIN_INTERVAL
                return
        time.sleep(min(wait, 1.0))


def pause(seconds):
    global _COOLDOWN
    with _LOCK:
        _COOLDOWN = max(_COOLDOWN, time.time() + seconds)


def _rate_limited(r, bybit):
    if r.status_code == 429:
        return True
    if not bybit or not r.ok:
        return False
    try:
        j = r.json()
    except Exception:
        return False
    msg = str(j.get("retMsg", ""))
    return j.get("retCode") == 10006 or "too many visits" in msg.lower()


def get(url, params=None, timeout=20, bybit=False, tries=4):
    """GET с общим темпом и повтором после ответа Too many visits."""
    last = None
    for i in range(tries):
        _pace()
        try:
            r = requests.get(url, params=params, timeout=timeout)
        except requests.RequestException as e:
            last = RuntimeError("network: " + type(e).__name__)
            if i + 1 < tries:
                time.sleep(min(8, 1 + i * 2))
                continue
            raise last from None
        if _rate_limited(r, bybit):
            pause(min(60, 4 * (2 ** i)) + random.uniform(0, 0.5))
            last = RuntimeError("Bybit rate limit (HTTP 429 / Too many visits)")
            continue
        return r
    raise last
