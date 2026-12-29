"""Optional indicator helpers (pure Python, no dependencies). Inputs are lists of floats or candle dicts."""
import math


def closes(c): return [x["c"] for x in c]
def highs(c): return [x["h"] for x in c]
def lows(c): return [x["l"] for x in c]


def sma(v, n):
    out = [None] * len(v)
    s = 0.0
    for i, x in enumerate(v):
        s += x
        if i >= n:
            s -= v[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def ema(v, n):
    out = [None] * len(v)
    if len(v) < n:
        return out
    k = 2.0 / (n + 1)
    e = sum(v[:n]) / n
    out[n - 1] = e
    for i in range(n, len(v)):
        e = v[i] * k + e * (1 - k)
        out[i] = e
    return out


def rsi(v, n=14):
    out = [None] * len(v)
    if len(v) <= n:
        return out
    g = l = 0.0
    for i in range(1, n + 1):
        d = v[i] - v[i - 1]
        g += max(d, 0)
        l += max(-d, 0)
    g, l = g / n, l / n
    out[n] = 100 - 100 / (1 + (g / l if l else math.inf))
    for i in range(n + 1, len(v)):
        d = v[i] - v[i - 1]
        g = (g * (n - 1) + max(d, 0)) / n
        l = (l * (n - 1) + max(-d, 0)) / n
        out[i] = 100 - 100 / (1 + (g / l if l else math.inf))
    return out


def true_range(c):
    out = []
    for i, x in enumerate(c):
        if i == 0:
            out.append(x["h"] - x["l"])
        else:
            pc = c[i - 1]["c"]
            out.append(max(x["h"] - x["l"], abs(x["h"] - pc), abs(x["l"] - pc)))
    return out


def atr(c, n=14):
    tr = true_range(c)
    out = [None] * len(c)
    if len(c) < n:
        return out
    a = sum(tr[:n]) / n
    out[n - 1] = a
    for i in range(n, len(c)):
        a = (a * (n - 1) + tr[i]) / n
        out[i] = a
    return out


def bollinger(v, n=20, k=2.0):
    mid = sma(v, n)
    up, lo = [None] * len(v), [None] * len(v)
    for i in range(n - 1, len(v)):
        w = v[i - n + 1:i + 1]
        sd = math.sqrt(sum((x - mid[i]) ** 2 for x in w) / n)
        up[i], lo[i] = mid[i] + k * sd, mid[i] - k * sd
    return lo, mid, up


def crossed_up(a, b):
    """True if series a crossed above series b on the last bar."""
    return len(a) > 1 and None not in (a[-1], b[-1], a[-2], b[-2]) and a[-2] <= b[-2] and a[-1] > b[-1]


def crossed_down(a, b):
    return len(a) > 1 and None not in (a[-1], b[-1], a[-2], b[-2]) and a[-2] >= b[-2] and a[-1] < b[-1]
