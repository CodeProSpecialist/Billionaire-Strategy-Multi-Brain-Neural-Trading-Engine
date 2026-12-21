"""Floor / ceiling (support / resistance) for the NYSE Trading Floor's buys.

Same cz_resistance() math as floor_ceiling.py in the Kalshi-Metals-Momentum-Trader repo:
the last 20 completed 1-minute bars with their MACD histogram.

  BUY VOTE      the price dipped to or below the floor: one extra BUY vote. Anywhere
                else in the range it adds nothing (it never votes WAIT).
  CEILING SKIP  the ask is in the top 10% of the floor-to-ceiling range, or above the
                ceiling: too expensive, right under resistance, so the buy is skipped.
Missing or too-short bar data adds no vote and skips nothing.
"""
import datetime as dt
import math

FLOOR_DIP_POINTS = 0.15
BUY_SKIP_BUFFER = 0.10
MIN_BARS = 25


# ---- cz_resistance, unchanged from ml_sideways_core.py ----------------------------
def clamp(x, a, b):
    return max(a, min(b, x))


def fin(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def cz_calc_bands(closes, i):
    w = closes[max(0, i - 19):i + 1]
    if len(w) < 5:
        return None, None
    m = sum(w) / len(w)
    sd = math.sqrt(sum((b - m) ** 2 for b in w) / len(w))
    return m - 2 * sd, m + 2 * sd


def cz_calc_vwap(rows, i):
    pv = vv = 0.0
    day = lambda t: dt.datetime.fromtimestamp(t, dt.timezone.utc).day
    for k in range(i + 1):
        r = rows[k]
        if k > 0 and day(r["t"]) != day(rows[k - 1]["t"]):
            pv = vv = 0.0
        v = r["v"] if fin(r.get("v")) and r["v"] > 0 else 1
        pv += (r["h"] + r["l"] + r["c"]) / 3 * v
        vv += v
    return pv / vv


def cz_resistance(rows, pr=None, bb=None, vwap=None):
    """rows: dicts {t,o,h,l,c,v,hist}; last row is current. pr: {"pct","impulse"}."""
    pr = pr or {}
    i = len(rows) - 1
    price = rows[i]["c"] if rows else None
    if not fin(price) or price <= 0:
        return None
    recent = [r for r in rows[-20:] if all(fin(r.get(k)) for k in "hlc") and r["h"] >= r["l"]]
    if not recent:
        return None
    mean = lambda a: sum(a) / len(a)
    tp = lambda r: (r["h"] + r["l"] + r["c"]) / 3
    real = [r for r in recent if fin(r.get("v")) and r["v"] > 0]
    full_volume = len(real) >= 5 and len(real) == len(recent)
    book = fin(pr.get("pct")) and 0 <= pr["pct"] <= 100
    lo, up = bb if bb else cz_calc_bands([r["c"] for r in rows], i)
    bands = fin(lo) and fin(up) and up >= lo
    hist = [r["hist"] for r in recent if fin(r.get("hist"))]
    hs = max(mean([abs(h) for h in hist]), price * 1e-8) if hist else 1
    momentum = math.tanh(rows[i]["hist"] / hs) if fin(rows[i].get("hist")) else 0
    atr = max(mean([r["h"] - r["l"] for r in recent]), price * 1e-5)
    typical = [tp(r) for r in recent]
    avg = mean(typical)
    vol_mean = mean([r["v"] for r in real]) if real else 0
    weights = [clamp(r["v"] / vol_mean, .05, 20) if fin(r.get("v")) and r["v"] > 0 and vol_mean > 0
               else clamp(1 + .5 * abs(r["hist"] / hs if fin(r.get("hist")) else 0) + .5 * (r["h"] - r["l"]) / atr, .25, 5)
               for r in recent]
    total = sum(weights)
    cw = sum(tp(r) * w for r, w in zip(recent, weights)) / total
    sd = math.sqrt(sum((tp(r) - cw) ** 2 * w for r, w in zip(recent, weights)) / total)
    price_sd = math.sqrt(mean([(p - avg) ** 2 for p in typical]))
    lower = lo if bands else avg - 2 * price_sd
    upper = up if bands else avg + 2 * price_sd
    if vwap is None and full_volume:
        vwap = cz_calc_vwap(rows, i)
    vw = vwap if full_volume and fin(vwap) else cw
    center = .5 * cw + .3 * vw + .2 * (lower + upper) / 2
    width = max(sd, (upper - lower) / 4, atr * .5, price * 1e-5)
    cp = sum(w * clamp((2 * r["c"] - r["h"] - r["l"]) / max(r["h"] - r["l"], price * 1e-8), -1, 1)
             for r, w in zip(recent, weights)) / total
    inferred = clamp(.65 * cp + .35 * momentum, -1, 1)
    pressure = pr["pct"] / 50 - 1 if book else inferred
    buy = (1 + pressure) / 2
    sell = 1 - buy
    base_floor = max(0, min(price - width * .1, ((center - width) + lower) / 2 + (buy - .5) * width))
    base_ceiling = max(price + width * .1, ((center + width) + upper) / 2 - (sell - .5) * width)
    impulse = clamp(pr["impulse"], -1, 1) if book and fin(pr.get("impulse")) else 0
    shift = .35 * width * impulse
    fg = max(price - base_floor, width * .1)
    cg = max(base_ceiling - price, width * .1)
    return dict(floor=max(0, price - fg * math.exp(-shift / fg)), ceiling=price + cg * math.exp(shift / cg),
                impulse=impulse, shift=shift, center=center, width=width, pressure=pressure, momentum=momentum)
# ---- end of copied code -----------------------------------------------------------


def _macd_hist(closes):
    def ema(x, n):
        a, out = 2.0 / (n + 1), []
        for k, v in enumerate(x):
            out.append(v if k == 0 else a * v + (1 - a) * out[-1])
        return out
    f, s = ema(closes, 12), ema(closes, 26)
    m = [a - b for a, b in zip(f, s)]
    sg = ema(m, 9)
    return [a - b for a, b in zip(m, sg)]


def levels_from_bars(bars):
    """bars: [(t, h, l, c, v), ...] completed 1-minute candles, oldest first."""
    bars = bars[-60:]
    if len(bars) < MIN_BARS:
        return None
    hist = _macd_hist([b[3] for b in bars])
    rows = [dict(t=b[0], o=b[3], h=b[1], l=b[2], c=b[3], v=b[4], hist=h) for b, h in zip(bars, hist)]
    r = cz_resistance(rows[-20:])
    if not r or not (r["ceiling"] > r["floor"] > 0):
        return None
    return {"floor": r["floor"], "ceiling": r["ceiling"], "last_close": bars[-1][3]}


def dipped(lv, price):
    return bool(lv) and price is not None and float(price) <= lv["floor"]


def buy_points(lv, price):
    """(points, reason): FLOOR_DIP_POINTS when price is at or below the floor, else 0."""
    if dipped(lv, price):
        return FLOOR_DIP_POINTS, f"dipped to the floor ({float(price):.6g} <= {lv['floor']:.6g}): +{FLOOR_DIP_POINTS:g} buy points"
    return 0.0, None


def near_ceiling(lv, ask):
    """(skip, reason): True when the ask is in the top BUY_SKIP_BUFFER of the range or above
    the ceiling. Missing data never skips."""
    if not lv or ask is None:
        return False, None
    line = lv["ceiling"] - BUY_SKIP_BUFFER * (lv["ceiling"] - lv["floor"])
    if float(ask) >= line:
        return True, (f"ask {float(ask):.6g} is near the resistance ceiling {lv['ceiling']:.6g} "
                      f"(skip line {line:.6g}): too expensive")
    return False, None
