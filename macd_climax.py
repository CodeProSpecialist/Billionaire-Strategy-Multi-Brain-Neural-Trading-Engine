"""MACD green-bar climax exit (dashboard switches "1st / 2nd MACD climax").

Same math as macd_climax.py in the Kalshi-Metals-Momentum-Trader repo, used here by
the NYSE Trading Floor on 1-minute stock bars.

Uses completed 1-minute candles and the MACD(12,26,9) histogram.
A green wave is a run of histogram bars above zero. Its climax is confirmed on the
first completed bar that is lower than the wave's highest bar (the top of the
upward pendulum swing, before it falls back toward the next red trough).

  * Bought in a red trough: the next green wave is wave 1.
  * Bought in the middle of a green wave: that wave does not count; the green wave
    after the next red trough is wave 1.
Mode 1 sells at wave 1's climax, mode 2 at wave 2's climax.

Dashboard switch "Sell during current green wave" (sell_current=True): bought mid
green wave? That wave is NOT skipped -- it is the wave we sell profit at. It counts
as wave 1 and its climax sells (the Exit Desk checks the sale is at a profit; if not,
it falls back to skipping that wave).

Dashboard switch "Buy only at rock bottom": rock_bottom() is True only in the middle
of a red trough at its deepest bar -- the histogram is negative, the previous bar is
the lowest of the whole red run, the newest bar has just turned up, and the price is
within 0.1% of the lowest close of that red run.
"""
FAST, SLOW, SIGNAL = 12, 26, 9


def _ema(v, n):
    out, a = [], 2 / (n + 1)
    for x in v:
        out.append(x if not out else out[-1] + a * (x - out[-1]))
    return out


def histogram(closes):
    line = [f - s for f, s in zip(_ema(closes, FAST), _ema(closes, SLOW))]
    return [m - s for m, s in zip(line, _ema(line, SIGNAL))]


def climax_reached(bars, bought_at, mode, live=None, sell_current=False):
    """bars: [(end_ts, close)] completed 1-minute bars, oldest first.
    live: closes of the completed 5-second candles in the minute now forming.
    Once the target green wave is under way (we are approaching its peak), the
    histogram is re-computed on every 5 s close so the top is caught in seconds,
    not a minute late. Returns (sell?, reason, waves_seen)."""
    if mode not in (1, 2) or len(bars) < SLOW + SIGNAL + 2:
        return False, None, 0
    hist = histogram([c for _, c in bars])
    i0 = max((i for i, (ts, _) in enumerate(bars) if ts <= bought_at), default=None)
    if i0 is None:
        return False, None, 0
    skip = hist[i0] > 0          # bought mid green wave: ignore the rest of it
    wave, peak = 0, None
    if skip and sell_current:    # ... unless the switch says this is the wave we sell at
        skip, wave, peak = False, 1, hist[i0]
    for j in range(i0 + 1, len(hist)):
        h = hist[j]
        if h <= 0:
            skip, peak = False, None
            continue
        if skip:
            continue
        if peak is None:         # a fresh green wave starts
            wave += 1
            peak = h
            continue
        if h > peak:
            peak = h
        elif h < peak and peak != float("inf"):
            if wave >= mode:
                return True, (f"MACD green-bar climax #{wave} reached (histogram peak {peak:.6g}, "
                              f"now {h:.6g}); force sell before the next red trough"), wave
            peak = float("inf")  # this wave's climax passed; wait for the next red trough
    # Approaching the target peak: switch to 5-second candles.
    closes = [c for _, c in bars]
    target_live = (not skip and peak is not None and peak != float("inf") and wave >= mode) or \
                  (not skip and peak is None and wave == mode - 1)   # target wave may start this minute
    if target_live and live and len(live) >= 3:
        hs = [_live_h(closes, c) for c in live[-3:]]
        top = max([peak or 0.0] + hs)
        if hs[-1] > 0 and hs[-1] < hs[-2] < hs[-3] and hs[-1] < top:
            n = wave if peak is not None else wave + 1
            return True, (f"MACD green-bar climax #{n} caught on 5 s candles (histogram {hs[-3]:.6g} -> "
                          f"{hs[-1]:.6g}, falling from peak {top:.6g}); force sell before the next red trough"), n
    return False, None, wave


def live_closes(second_bars, now, back=20):
    """Completed 5 s candle closes from the last `back` seconds, as (in_current_minute, close).
    Crossing into a new minute no longer leaves a 15 s blind spot at the peak."""
    minute = int(now // 60) * 60
    cur = int(now // 5) * 5
    out = {}
    for b in second_bars:
        sec = int(b[0])
        if cur - back <= sec < cur:
            out[sec // 5] = (sec >= minute, b[4])   # last trade in each 5 s slot is its close
    return [out[k] for k in sorted(out)]


def _live_h(closes, pt):
    """Histogram with a 5 s close: appended as the forming minute, or replacing the
    just-completed minute's close if the 5 s bar belongs to that minute."""
    cur, c = pt if isinstance(pt, tuple) else (True, pt)
    return histogram(closes + [c])[-1] if cur else histogram(closes[:-1] + [c])[-1]


ROCK_NEAR_LOW = 0.001   # price within 0.1% of the red run's lowest close


def rock_bottom(bars):
    """Buy only in mid red trough at rock bottom. Returns (ok?, reason)."""
    if len(bars) < SLOW + SIGNAL + 3:
        return False, "not enough 1-minute candles for MACD"
    closes = [c for _, c in bars]
    h = histogram(closes)
    if h[-1] >= 0:
        return False, "MACD histogram is not red"
    i = len(h) - 1
    while i > 0 and h[i - 1] < 0:
        i -= 1                       # start of the current red run
    run = h[i:]
    if len(run) < 3:
        return False, "red trough too young"
    if not (h[-2] == min(run) and h[-1] > h[-2]):
        return False, "not at the bottom of the red trough (deepest bar must be the last one, then turn up)"
    low = min(closes[i:])
    if closes[-1] > low * (1 + ROCK_NEAR_LOW):
        return False, f"price {closes[-1]} is above the trough low {low}"
    return True, f"rock bottom: deepest red bar {h[-2]:.6g} turned up to {h[-1]:.6g}, price {closes[-1]} at trough low {low}"
