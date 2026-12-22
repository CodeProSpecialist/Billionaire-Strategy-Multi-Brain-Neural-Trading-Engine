"""NYSE Trading Floor: a room of brains that discuss the next stock buy once a
minute, shown on the dashboard's "NYSE Trading Floor Dialogue" tile, and buy
when they agree. The Exit Desk sells every floor buy for profit.

Brains at the table:
  Momentum Brain      - RSI above 65, Chandelier Exit on BUY, MACD red trough turning green
  Order Book Brain    - share of size on the bid in the live quote, share of buying in
                        the last 3 minutes of prints (tick rule, C++23 engine)
  XGBoost Brain       - gradient-boosted trees trained on 1-minute history (train_stock_models.py)
  TensorFlow Brain    - neural network trained on the same history
  scikit-learn Brain  - histogram gradient boosting trained on the same history
  Floor/Ceiling Brain - adds a BUY vote when the price dipped to its floor (floor_ceiling.py)
  Rock Bottom Brain   - with its switch ON, banks BUY votes until the next MACD red trough
  Risk Manager        - buying hours, pattern-day-trader limit, cash reserve, open floor
                        positions, daily loss, thin markets
  Floor Chair         - counts the votes and decides BUY or WAIT
  Execution Desk      - sends the dollar (fractional) market order
  Exit Desk           - with a MACD climax switch ON, sells only at the 1st / 2nd green-bar
                        climax (macd_climax.py) or the 1% stop loss; with both OFF,
                        momentum fade, take profit, stop loss, time cut

A model brain whose model is missing, or failed its test on unseen data, says so
and does not vote. The floor buys only when the Order Book Brain agrees, at least
one voting model brain agrees (or the Momentum Brain when no model can vote), a
majority of voting brains agree, the Risk Manager approves, and BUYING is ON.

Strategy switches (dashboard, saved in nyse_floor_state.json) follow the stock rules of
the Kalshi metals robot: buying hours 10:00 AM - 3:15 PM Eastern, 1st / 2nd MACD climax,
1% stop loss, sell during current green wave, buy only at rock bottom. Only the rules are
shared: all market data here is stock data, from Alpaca (IEX) first and yfinance second.
"""
import json
import logging
import os
import subprocess
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import floor_ceiling
import macd_climax
import stock_ml as ml

LOG = logging.getLogger("nyse_floor")
HERE = Path(__file__).resolve().parent
STATE_PATH = HERE / "nyse_floor_state.json"


def _env(name, default):
    try:
        return type(default)(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


FLOOR_DOLLARS = _env("NYSE_FLOOR_DOLLARS", 1.0)         # default per buy; the dashboard box overrides it
MIN_DOLLARS, MAX_DOLLARS = 1.0, 10000.0              # Alpaca fractional orders start at $1
MAX_OPEN = _env("NYSE_FLOOR_MAX_OPEN", 3)
MAX_DAILY_LOSS = _env("NYSE_FLOOR_MAX_DAILY_LOSS", 50.0)
CASH_RESERVE = _env("NYSE_FLOOR_CASH_RESERVE", 5.0)
TAKE_PROFIT = _env("NYSE_FLOOR_TAKE_PROFIT_PCT", 0.6) / 100
STOP_LOSS = _env("NYSE_FLOOR_STOP_LOSS_PCT", 0.6) / 100
FADE_ARM = _env("NYSE_FLOOR_FADE_ARM_PCT", 0.25) / 100    # fade watch starts once up this much
FADE_GIVEBACK = _env("NYSE_FLOOR_FADE_GIVEBACK_PCT", 0.20) / 100
TIME_CUT = _env("NYSE_FLOOR_TIME_CUT_MIN", 15) * 60
SCAN_PER_ROUND = _env("NYSE_FLOOR_SCAN", 12)
BOOK_MIN, FLOW_MIN = 0.60, 0.55
MOMENTUM_RSI = 65
MIN_PRINTS = 20            # prints in the last 3 minutes, else "thin market"
MAX_SPREAD = 0.003         # 0.30% of price
OPEN_WAIT, CLOSE_STOP = 5, 20   # minutes after the open / before the close with no new buys
BUY_START, BUY_END = (10, 0), (15, 15)   # Eastern; "Buying hours" switch
CLIMAX_STOP = 0.01         # 1% stop loss, only while a MACD climax switch is ON
MIN_PROFIT = 0.01          # dollars on the whole position: the least a MACD climax sells for
BANK_TTL = 4 * 3600        # a banked BUY vote waits up to 4 hours for its red trough
BARS_EVERY = 20            # seconds between 1-minute bar refreshes for held / banked stocks
SWITCH_DEFAULTS = {"buy_hours": True, "climax_mode": 1, "stop": True, "green_wave": True, "rock_bottom": False}
STALE_BARS = 180           # Alpaca's newest 1-minute bar older than this: ask yfinance for that stock
YF_KEEP = 45               # seconds a yfinance answer is reused
YF_TIMEOUT = 12            # seconds a round or the Exit Desk waits for yfinance, never longer
MIN_BARS = (ml.WARMUP + 1) * ml.BAR_MINUTES   # 1-minute bars needed to score a stock
MODEL_NAMES = ("XGBoost Brain", "TensorFlow Brain", "scikit-learn Brain")


# ============================================================ buying hours
_NYSE_DAY = {}   # date -> (open_et, close_et), or None when the market is closed


def nyse_session(day):
    """NYSE open/close (Eastern) for a date from pandas_market_calendars; None on holidays.
    Falls back to Mon-Fri 9:30-16:00 if the library is missing or fails (Alpaca's own
    market clock still blocks holidays and early closes in that case)."""
    if day in _NYSE_DAY:
        return _NYSE_DAY[day]
    from datetime import time as dtime
    from zoneinfo import ZoneInfo
    et = ZoneInfo("America/New_York")
    try:
        import pandas_market_calendars as mcal
        sched = mcal.get_calendar("NYSE").schedule(start_date=day, end_date=day)
        sess = None if sched.empty else tuple(
            sched.iloc[0][k].to_pydatetime().astimezone(et) for k in ("market_open", "market_close"))
    except Exception as exc:
        LOG.warning("pandas_market_calendars unavailable (%s); using plain weekday hours", exc)
        sess = None if day.weekday() >= 5 else (datetime.combine(day, dtime(9, 30), et),
                                                datetime.combine(day, dtime(16, 0), et))
    if len(_NYSE_DAY) > 30:
        _NYSE_DAY.clear()
    _NYSE_DAY[day] = sess
    return sess


def buy_hours_open(ts=None):
    """True from 10:00 AM up to 3:15 PM Eastern on NYSE trading days, never after an early close."""
    from zoneinfo import ZoneInfo
    et = datetime.fromtimestamp(time.time() if ts is None else ts, ZoneInfo("America/New_York"))
    sess = nyse_session(et.date())
    return sess is not None and BUY_START <= (et.hour, et.minute) < BUY_END and sess[0] <= et < sess[1]


# =========================================================== Alpaca adapter
class AlpacaBroker:
    """Everything the floor needs from Alpaca. `api` is the robot's tradeapi.REST,
    `data` its alpaca-py StockHistoricalDataClient. `yf_fn(symbols)` is the stock-bar
    backup: {symbol: DataFrame of 5 days of 1-minute yfinance bars}; None = no backup."""

    def __init__(self, api, data, to_alpaca=lambda s: s.replace("-", "."), yf_fn=None):
        from alpaca.data.enums import DataFeed
        from alpaca.data.requests import StockBarsRequest, StockLatestQuoteRequest, StockTradesRequest
        from alpaca.data.timeframe import TimeFrame
        self.api, self.data, self.sym = api, data, to_alpaca
        self._Bars, self._Quote, self._Trades = StockBarsRequest, StockLatestQuoteRequest, StockTradesRequest
        self._TF, self._feed = TimeFrame, DataFeed.IEX
        self._bars = {}   # symbol -> list of 1-minute bars (ts_end, h, l, c, v), Alpaca only
        self.yf_fn, self._yf, self._yf_job = yf_fn, {}, None   # _yf: symbol -> (asked at, bars)
        self._yf_pool = ThreadPoolExecutor(1, thread_name_prefix="nyse-floor-yf")
        self.source = {}  # symbol -> "Alpaca" / "yfinance" / None, from the last bars() call

    def clock(self):
        c = self.api.get_clock()
        now = c.timestamp
        if not c.is_open:
            return False, None, None
        to_close = (c.next_close - now).total_seconds() / 60
        import pytz
        n = now.astimezone(pytz.timezone("America/New_York"))
        since = (n.hour * 60 + n.minute) - 570
        return True, to_close, since

    def account(self):
        a = self.api.get_account()
        return {"cash": float(a.cash), "buying_power": float(getattr(a, "non_marginable_buying_power", a.cash) or a.cash),
                "equity": float(a.equity), "daytrade_count": int(getattr(a, "daytrade_count", 0) or 0),
                "pdt": bool(getattr(a, "pattern_day_trader", False)),
                "blocked": bool(getattr(a, "trading_blocked", False) or getattr(a, "account_blocked", False))}

    def positions(self):
        out = {}
        for p in self.api.list_positions():
            out[p.symbol] = {"qty": float(p.qty), "avg": float(p.avg_entry_price), "price": float(p.current_price)}
        return out

    def bars(self, symbols):
        """Session 1-minute stock bars per symbol: Alpaca first; yfinance for every stock
        Alpaca has no current bars for. One stock's bars never mix the two sources,
        because IEX volume is only a slice of the full-market volume yfinance reports."""
        try:
            out = self._alpaca_bars(symbols)
        except Exception as exc:
            LOG.warning("Alpaca bars failed (%s: %s); asking yfinance", type(exc).__name__, str(exc)[:200])
            out = {s: self._bars.get(s, []) for s in symbols}
        now = time.time()
        weak = [s for s in symbols if len(out[s]) < MIN_BARS or now - out[s][-1][0] > STALE_BARS]
        backup = self._yf_bars(weak) if weak else {}
        for s in symbols:
            b = backup.get(s)
            if b and (len(out[s]) < MIN_BARS or b[-1][0] > out[s][-1][0]):
                out[s], self.source[s] = b, "yfinance"
            else:
                self.source[s] = "Alpaca" if out[s] else None
        return out

    def _yf_bars(self, symbols):
        """yfinance 1-minute bars, fetched on a side thread so that a slow or rate-limited
        Yahoo can never hold up the Exit Desk's stop loss."""
        if self.yf_fn is None:
            return {}
        now = time.time()
        due = [s for s in symbols if now - self._yf.get(s, (0, []))[0] >= YF_KEEP]
        if due and (self._yf_job is None or self._yf_job.done()):
            self._yf_job = self._yf_pool.submit(self._yf_fetch, due)
            try:
                self._yf_job.result(timeout=YF_TIMEOUT)
            except Exception as exc:
                LOG.warning("yfinance bars: %s %s", type(exc).__name__, str(exc)[:200])
        return {s: self._yf[s][1] for s in symbols if s in self._yf}

    def _yf_fetch(self, symbols):
        got = self.yf_fn(list(symbols)) or {}
        now = time.time()
        for s in symbols:
            self._yf[s] = (now, _session_only(_frame_bars(got.get(s), now))[-(ml.LIVE_MINUTES + 50):])

    def _alpaca_bars(self, symbols):
        now = datetime.now(timezone.utc)
        need_full = [s for s in symbols if s not in self._bars]
        groups = []
        if need_full:
            groups.append((need_full, now - timedelta(days=5)))
        have = [s for s in symbols if s in self._bars and self._bars[s]]
        if have:
            oldest = min(self._bars[s][-1][0] for s in have)
            groups.append((have, datetime.fromtimestamp(oldest - 120, timezone.utc)))
        for syms, start in groups:
            req = self._Bars(symbol_or_symbols=[self.sym(s) for s in syms], timeframe=self._TF.Minute,
                             start=start, end=now, feed=self._feed)
            data = self.data.get_stock_bars(req).data
            for s in syms:
                rows = data.get(self.sym(s)) or []
                merged = {b[0]: b for b in self._bars.get(s, [])}
                for b in rows:
                    t = b.timestamp
                    merged[int(t.timestamp()) + 60] = (int(t.timestamp()) + 60, float(b.high), float(b.low),
                                                      float(b.close), float(b.volume or 0))
                bars = [merged[k] for k in sorted(merged)]
                self._bars[s] = _session_only(bars)[-(ml.LIVE_MINUTES + 50):]
        return {s: self._bars.get(s, []) for s in symbols}

    def quotes(self, symbols):
        q = self.data.get_stock_latest_quote(self._Quote(symbol_or_symbols=[self.sym(s) for s in symbols],
                                                         feed=self._feed))
        out = {}
        for s in symbols:
            r = q.get(self.sym(s))
            if r is not None:
                out[s] = (float(r.bid_price or 0), float(r.bid_size or 0), float(r.ask_price or 0), float(r.ask_size or 0))
        return out

    def trades(self, symbol, seconds=180):
        now = datetime.now(timezone.utc)
        req = self._Trades(symbol_or_symbols=self.sym(symbol), start=now - timedelta(seconds=seconds),
                           end=now, feed=self._feed, limit=2000)
        rows = self.data.get_stock_trades(req).data.get(self.sym(symbol)) or []
        return [float(t.price) for t in rows], [float(t.size) for t in rows]

    def prints(self, symbol, seconds=25):
        """[(unix time, price)] of the last trades, for 5-second candles near a MACD peak."""
        now = datetime.now(timezone.utc)
        req = self._Trades(symbol_or_symbols=self.sym(symbol), start=now - timedelta(seconds=seconds),
                           end=now, feed=self._feed, limit=2000)
        rows = self.data.get_stock_trades(req).data.get(self.sym(symbol)) or []
        return [(t.timestamp.timestamp(), float(t.price)) for t in rows]

    def buy_notional(self, symbol, dollars):
        o = self.api.submit_order(symbol=self.sym(symbol), notional=round(float(dollars), 2), side="buy",
                                  type="market", time_in_force="day")
        return True, f"Bought ${dollars:.2f} of {symbol} (order {str(o.id)[:8]})"

    def sell_all(self, symbol):
        for o in self.api.list_orders(status="open", symbols=[self.sym(symbol)]):
            try:
                self.api.cancel_order(o.id)
            except Exception:
                pass
        time.sleep(0.5)
        o = self.api.close_position(self.sym(symbol))
        return True, f"Sold all {symbol} (order {str(getattr(o, 'id', ''))[:8]})"


def _frame_bars(df, now):
    """Finished (ts_end, h, l, c, v) bars from a yfinance 1-minute DataFrame."""
    if df is None or not len(df):
        return []
    if getattr(df.columns, "nlevels", 1) > 1:      # (price, ticker) columns of a one-stock download
        df = df.copy()
        lv = 0 if "Close" in df.columns.get_level_values(0) else 1
        df.columns = df.columns.get_level_values(lv)
    out = []
    for t, h, l, c, v in zip(df.index, df["High"], df["Low"], df["Close"], df["Volume"]):
        end = int(t.timestamp()) + 60
        if end <= now and h > 0 and l > 0 and c > 0:     # NaN rows fail these tests too
            out.append((end, float(h), float(l), float(c), float(v) if v > 0 else 0.0))
    return out


def _session_only(bars):
    """Keep bars whose END falls in 09:31-16:00 New York time."""
    try:
        import pytz
        et = pytz.timezone("America/New_York")
    except Exception:
        return bars
    out = []
    for b in bars:
        t = datetime.fromtimestamp(b[0], et)
        m = t.hour * 60 + t.minute
        if 570 < m <= 960 and t.weekday() < 5:
            out.append(b)
    return out


def _closes(bars):
    """(end_ts, close) pairs for macd_climax from (ts, h, l, c, v) bars."""
    return [(b[0], b[3]) for b in bars or []]


def momentum_vote(x):
    """Metals-robot rule: RSI above 65, Chandelier Exit on BUY, and the MACD histogram in a
    red trough turning toward green (below zero, rising two bars). x: stock_ml.live_features()."""
    rsi, hist, d1, d2, ce = x[0], x[4], x[5], x[6], x[7]
    note = (f"RSI {rsi:.1f} CE {'BUY' if ce > 0 else 'SELL' if ce < 0 else '-'} "
            f"hist {hist - d1 - d2:+.3g}>{hist - d1:+.3g}>{hist:+.3g}")
    if not rsi > MOMENTUM_RSI:
        return False, note + f" (RSI not above {MOMENTUM_RSI})"
    if not ce > 0:
        return False, note + " (Chandelier Exit not BUY)"
    if not (hist < 0 and d1 > 0 and d2 > 0):
        return False, note + " (MACD not a red trough turning green)"
    return True, note


# ============================================================= the floor
class NYSETradingFloor:
    def __init__(self, broker, symbols_fn, blocked_fn=None, state_path=STATE_PATH, clock=time.time, kelly_fn=None,
                 dialogue_log=None, order_note=None):
        self.broker, self.symbols_fn, self.blocked_fn = broker, symbols_fn, blocked_fn or (lambda s: False)
        self.dialogue_log = dialogue_log  # nyse-trading-floor.log, or None
        self.order_note = order_note or (lambda symbol, source, why: None)     # order history: who orders, and why
        self.kelly_fn = kelly_fn          # symbol -> Kelly fraction of equity, None/0 when no edge or history
        self.state_path, self.now = Path(state_path), clock
        self.lines = deque(maxlen=120)
        self.lock = threading.RLock()
        self.models_stamp = None
        self.brains = {n: None for n in MODEL_NAMES}
        self.day, self.day_pnl, self.rotation = time.strftime("%Y-%m-%d"), 0.0, 0
        self.market_open = None
        st = self._load_state()
        self.buying = bool(st.get("buying", False))
        self.kelly = bool(st.get("kelly", False))
        try:
            self.dollars = min(max(float(st.get("dollars", FLOOR_DOLLARS)), MIN_DOLLARS), MAX_DOLLARS)
        except (TypeError, ValueError):
            self.dollars = FLOOR_DOLLARS
        self.open = st.get("open", {})          # symbol -> {t, avg, qty, peak, dollars}
        self.sw = dict(SWITCH_DEFAULTS)
        saved = st.get("switches") if isinstance(st.get("switches"), dict) else {}
        if "stop5" in saved:                    # the switch's name when the stop was 5%
            saved.setdefault("stop", saved["stop5"])
        for k, dflt in SWITCH_DEFAULTS.items():
            v = saved.get(k)
            if type(v) is type(dflt) and (k != "climax_mode" or v in (0, 1, 2)):
                self.sw[k] = v
        self.bank = {}                          # symbol -> time its BUY vote was banked
        self._bars, self._bars_at, self._last_hunt = {}, {}, 0.0
        self._exit_ok = 0.0                     # last time the Exit Desk read live positions
        self._clock_at, self._is_open = 0.0, True
        self._hours_said = None
        self._feed_said = None
        self._thread = None
        self.say("Floor Chair", "NYSE trading floor open. Brains take their seats. "
                 f"Engine: {ml.native().why}.")

    # ---- state & dialogue ----------------------------------------------
    def _load_state(self):
        try:
            return json.loads(self.state_path.read_text())
        except (OSError, ValueError):
            return {}

    def _save_state(self):
        try:
            tmp = self.state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps({"buying": self.buying, "dollars": self.dollars, "kelly": self.kelly, "open": self.open,
                                       "switches": self.sw}))
            os.replace(tmp, self.state_path)
        except OSError as exc:
            LOG.warning("floor state not saved: %s", exc)

    def say(self, who, text):
        with self.lock:
            self.lines.append({"t": int(self.now()), "who": who, "text": text})
        LOG.info("[nyse floor] %s: %s", who, text)
        if self.dialogue_log is not None:
            self.dialogue_log.info("%s: %s", who, text)

    def set_buying(self, on):
        with self.lock:
            self.buying = bool(on)
            self._save_state()
        self.say("Floor Chair", "Buying switched ON from the dashboard." if on else
                 "Buying switched OFF from the dashboard. Exit Desk still manages open positions.")
        return self.buying

    def set_dollars(self, value):
        """Dollar amount per floor buy order, from the dashboard box ($1 to $10,000)."""
        v = round(float(value), 2)
        if not (MIN_DOLLARS <= v <= MAX_DOLLARS):
            raise ValueError(f"order amount must be ${MIN_DOLLARS:.0f} to ${MAX_DOLLARS:,.0f}")
        with self.lock:
            self.dollars = v
            self._save_state()
        self.say("Floor Chair", f"Buy order amount set to ${v:,.2f} per order from the dashboard.")
        return v

    def set_kelly(self, on):
        with self.lock:
            self.kelly = bool(on)
            self._save_state()
        self.say("Floor Chair", "Kelly sizing ON: each buy is sized from that stock's own trade record (one-third Kelly, "
                 "capped per position); stocks without enough history use the dollar box." if on else
                 f"Kelly sizing OFF: every buy uses the dollar box (${self.dollars:,.2f}).")
        return self.kelly

    SWITCH_TEXT = {
        "buy_hours": ("Buying hours ON: buys only 10:00 AM - 3:15 PM Eastern on market days.",
                      f"Buying hours OFF: buys from {OPEN_WAIT} minutes after the open until {CLOSE_STOP} minutes before the close."),
        "climax1": ("Exit Desk sells at the 1st MACD green-bar climax.", None),
        "climax2": ("Exit Desk sells at the 2nd MACD green-bar climax.", None),
        "stop": ("1% stop loss ON.", "1% stop loss OFF."),
        "green_wave": ("Sell during current green wave ON.", "Sell during current green wave OFF."),
        "rock_bottom": ("Buy only at rock bottom ON: BUY votes are banked for the next MACD red trough.",
                        "Buy only at rock bottom OFF: BUY votes are bought right away."),
    }

    def set_switch(self, name, on):
        """One dashboard strategy switch. The two climax switches exclude each other."""
        if name not in self.SWITCH_TEXT or not isinstance(on, bool):
            raise ValueError(f"unknown floor switch {name!r} or value {on!r}")
        with self.lock:
            if name in ("climax1", "climax2"):
                n = int(name[-1])
                if on:
                    self.sw["climax_mode"] = n
                elif self.sw["climax_mode"] == n:
                    self.sw["climax_mode"] = 0
            else:
                self.sw[name] = on
            if name == "rock_bottom" and not on:
                self.bank.clear()
            if name == "buy_hours":
                self._hours_said = None
            self._save_state()
        text = self.SWITCH_TEXT[name][0 if on else 1]
        if text is None:
            text = ("Exit Desk keeps the other MACD climax switch." if self.sw["climax_mode"] else
                    f"Both MACD climax switches OFF: Exit Desk is back on momentum fade, +{TAKE_PROFIT:.1%} take profit, "
                    f"-{STOP_LOSS:.1%} stop, {TIME_CUT // 60} min cut.")
        self.say("Floor Chair", text)

    def exit_rule_text(self):
        if self.sw["climax_mode"]:
            return (f"MACD climax #{self.sw['climax_mode']} at ${MIN_PROFIT:.2f}+ profit" + (", 1% stop loss" if self.sw["stop"] else ", no stop loss"))
        return f"momentum fade, +{TAKE_PROFIT:.1%} take profit, -{STOP_LOSS:.1%} stop, {TIME_CUT // 60} min cut"

    def hours_ok(self):
        return not self.sw["buy_hours"] or buy_hours_open(self.now())

    def manages(self, symbol, qty=None, avg=None):
        """True when the floor alone decides this position's sale (a MACD climax switch is ON),
        so the main strategy's own exits leave it alone. False again if the Exit Desk has
        stopped checking, or the position is bigger than the floor's own buy."""
        sym = symbol.replace("-", ".")
        with self.lock:
            rec = self.open.get(sym) or self.open.get(sym.replace(".", "-"))
            if not self.sw["climax_mode"] or not rec or self.now() - self._exit_ok > 90:
                return False
            dollars = rec.get("dollars")
        if not dollars:
            return False
        return qty is None or avg is None or qty * avg <= dollars * 1.02 + 0.05

    def order_size(self, sym, equity):
        """(dollars, note) for one buy: Kelly fraction of equity when the switch is ON and the
        stock has an edge on record, otherwise the dashboard dollar box."""
        if not self.kelly:
            return self.dollars, f"dollar box ${self.dollars:,.2f}"
        kf = None
        if self.kelly_fn is not None:
            try:
                kf = self.kelly_fn(sym)
            except Exception as exc:
                LOG.debug("kelly %s: %s", sym, exc)
        if kf is None:
            return self.dollars, f"Kelly: not enough {sym} trade history yet, using dollar box ${self.dollars:,.2f}"
        if kf <= 0:
            return self.dollars, f"Kelly: no edge on record for {sym}, using dollar box ${self.dollars:,.2f}"
        d = round(min(max(kf * equity, MIN_DOLLARS), MAX_DOLLARS), 2)
        return d, f"Kelly {kf:.2%} of ${equity:,.0f} equity = ${d:,.2f}"

    def snapshot(self):
        with self.lock:
            return {"enabled": self.buying, "kelly": self.kelly, "lines": list(self.lines), "open": dict(self.open),
                    "switches": {"buy_hours": self.sw["buy_hours"], "climax1": self.sw["climax_mode"] == 1,
                                 "climax2": self.sw["climax_mode"] == 2, "stop": self.sw["stop"],
                                 "green_wave": self.sw["green_wave"], "rock_bottom": self.sw["rock_bottom"]},
                    "hours_open": buy_hours_open(self.now()), "exit_rule": self.exit_rule_text(),
                    "banked": sorted(self.bank),
                    "day_pnl": round(self.day_pnl, 2), "engine": ml.native().why,
                    "models": {n: (b is not None and bool(b.meta.get("useful"))) for n, b in self.brains.items()},
                    "settings": {"dollars": self.dollars, "take_profit_pct": TAKE_PROFIT * 100,
                                 "stop_loss_pct": STOP_LOSS * 100, "time_cut_min": TIME_CUT // 60,
                                 "max_open": MAX_OPEN}}

    # ---- models ----------------------------------------------------------
    def load_models(self):
        stamp = tuple(p.stat().st_mtime if p.exists() else 0 for p in ml.META_PATHS)
        if stamp == self.models_stamp:
            return
        self.models_stamp = stamp
        for name, cls in zip(MODEL_NAMES, (ml.XGBBrain, ml.TFBrain, ml.SKBrain)):
            try:
                b = cls()
                self.brains[name] = b if b.ready else None
            except Exception as exc:
                self.brains[name] = None
                LOG.warning("%s not loaded: %s", name, exc)
            b = self.brains[name]
            if b is None:
                self.say(name, "No trained model yet; I sit this round out until training finishes.")
            else:
                m = b.meta
                self.say(name, f"Model loaded (unseen-data AUC {m.get('test_auc', float('nan')):.3f}, top-10% win rate "
                               f"{100 * (m['report']['top10pct']['win_rate'] or 0):.0f}% vs base "
                               f"{100 * m.get('test_base_rate', 0):.0f}%)"
                         + ("." if m.get("useful") else "; it did NOT beat the base rate, so I will not vote."))

    # ---- one buying round -------------------------------------------------
    def round(self):
        self.load_models()
        today = time.strftime("%Y-%m-%d")
        if today != self.day:
            self.day, self.day_pnl = today, 0.0
        is_open, to_close, since = self.broker.clock()
        if not is_open:
            if self.market_open is not False:
                self.say("Floor Chair", "NYSE is closed. The floor reconvenes at the opening bell.")
            self.market_open = False
            return
        if self.market_open is not True:
            self.say("Floor Chair", "Opening bell. The floor is in session.")
        self.market_open = True
        hours = self.hours_ok()
        if hours != self._hours_said:
            self._hours_said = hours
            if not hours:
                self.say("Risk Manager", "Outside buying hours (10:00 AM - 3:15 PM Eastern); no buys. Exit Desk keeps selling.")
            elif self.sw["buy_hours"]:
                self.say("Risk Manager", "Buying hours are open: 10:00 AM - 3:15 PM Eastern.")
        if not hours:
            return
        if since is not None and since < OPEN_WAIT:
            return self.say("Risk Manager", f"First {OPEN_WAIT} minutes after the open are too wild; no buys yet.")
        if to_close is not None and to_close < CLOSE_STOP:
            return self.say("Risk Manager", f"{to_close:.0f} minutes to the close; no new buys today.")

        universe = [s for s in dict.fromkeys(self.symbols_fn() or []) if s]
        if not universe:
            return self.say("Floor Chair", "No symbols on the buy list yet; waiting for the scanner.")
        k = self.rotation % len(universe)
        scan = (universe[k:] + universe[:k])[:SCAN_PER_ROUND]
        self.rotation += SCAN_PER_ROUND
        bars = self.broker.bars(scan)
        try:
            quotes = self.broker.quotes(scan)
        except Exception as exc:
            quotes = {}
            LOG.warning("Alpaca quotes failed: %s", exc)
        self._say_feed(scan)
        candidates, skipped = [], {}
        for sym in scan:
            if self.blocked_fn(sym):
                skipped.setdefault("on the blacklist", []).append(sym)
                continue
            b = bars.get(sym) or []
            x = ml.live_features(b)
            if x is None:
                skipped.setdefault("no 1-minute bars from Alpaca or yfinance" if not b else
                                   "not enough 1-minute bars yet", []).append(sym)
                continue
            q = quotes.get(sym)
            if not q or q[0] <= 0 or q[2] <= 0:      # yfinance has no order book, so no stand-in
                skipped.setdefault("no live Alpaca bid/ask", []).append(sym)
                continue
            bid, bsz, ask, asz = q
            mid = (bid + ask) / 2 if bid > 0 and ask > 0 else 0
            if (ask - bid) / mid > MAX_SPREAD:
                skipped.setdefault("thin market", []).append(sym)
                self.say("Risk Manager", f"{sym}: thin market right now (wide spread), skipping (no buy).")
                continue
            try:
                prices, sizes = self.broker.trades(sym)
            except Exception as exc:
                LOG.warning("Alpaca trades %s: %s", sym, exc)
                skipped.setdefault("Alpaca trade feed error", []).append(sym)
                continue
            flow, prints = ml.flow_share(prices, sizes)
            if prints < MIN_PRINTS:
                skipped.setdefault("thin market", []).append(sym)
                self.say("Risk Manager", f"{sym}: thin market right now ({prints} prints in 3 min), skipping (no buy).")
                continue
            votes, notes = {}, {}
            votes["Momentum Brain"], notes["Momentum Brain"] = momentum_vote(x)
            book = bsz / (bsz + asz) if bsz + asz > 0 else 0
            votes["Order Book Brain"] = book >= BOOK_MIN and flow >= FLOW_MIN
            notes["Order Book Brain"] = f"quote {book:.0%} size on bid, last 3 min {flow:.0%} buying ({prints} prints)"
            for name, b in self.brains.items():
                if b is None:
                    continue
                try:
                    p = b.score(x)
                except Exception as exc:
                    LOG.warning("%s score %s: %s", name, sym, exc)
                    continue
                thr = float(b.meta.get("suggested_threshold", 0.5))
                notes[name] = f"profit chance score {p:.2f} (needs {thr:.2f})"
                if b.meta.get("useful"):
                    votes[name] = p >= thr
                else:
                    notes[name] += ", advisory only"
            # Floor/ceiling only ever ADDS a BUY vote, when the price dipped to the floor.
            lv = floor_ceiling.levels_from_bars(bars[sym])
            pts, fwhy = floor_ceiling.buy_points(lv, mid)
            if pts:
                votes["Floor/Ceiling Brain"], notes["Floor/Ceiling Brain"] = True, fwhy
            score = sum(votes.values()) / max(len(votes), 1)
            candidates.append((score, sym, votes, notes))
        if not candidates:
            return self.say("Floor Chair", f"None of the {len(scan)} stocks could be scored this round. " + "; ".join(
                f"{why}: {', '.join(syms)}" for why, syms in skipped.items()) + ".")
        candidates.sort(key=lambda c: -c[0])
        for score, sym, votes, notes in candidates[:2]:
            for who in ("Momentum Brain", "Order Book Brain") + MODEL_NAMES + ("Floor/Ceiling Brain",):
                if who in notes:
                    verdict = "BUY" if votes.get(who) else ("no vote" if who not in votes else "WAIT")
                    self.say(who, f"{sym}: {notes[who]} -> {verdict}")
        score, sym, votes, notes = candidates[0]
        models = [v for k2, v in votes.items() if k2 in MODEL_NAMES]
        model_ok = any(models) if models else votes["Momentum Brain"]
        n_yes = sum(votes.values())
        if not (votes["Order Book Brain"] and model_ok and n_yes > len(votes) / 2):
            return self.say("Floor Chair", f"Best is {sym} with {n_yes}/{len(votes)} votes. WAIT for a stronger setup.")
        if self.sw["rock_bottom"]:
            rb, rwhy = macd_climax.rock_bottom(_closes(bars[sym]))
            self.say("Rock Bottom Brain", f"{sym}: {rwhy}")
            if not rb:
                self.bank.setdefault(sym, self.now())
                return self.say("Floor Chair", f"BUY vote for {sym} banked. Waiting for the middle of the next MACD red trough to buy it.")
        yes = ", ".join(k2.replace(" Brain", "") for k2, v in votes.items() if v)
        self._buy(sym, f"{n_yes}/{len(votes)} brains agree ({yes})", bars[sym], quotes[sym][2])

    def _say_feed(self, scan):
        """Name the stock feed in the dialogue, whenever it changes."""
        src = getattr(self.broker, "source", None)
        if not src:
            return
        n = {k: sum(src.get(s) == k for s in scan) for k in ("Alpaca", "yfinance")}
        used = tuple(k for k in n if n[k])
        if used != self._feed_said:
            self._feed_said = used
            self.say("Floor Chair", "Stock feed: " + (" and ".join(f"{k} ({n[k]} stocks)" for k in used) or
                                                      "nothing from Alpaca or yfinance") + ".")

    def _buy(self, sym, why, bars, ask):
        """Last checks, then the order. Shared by brain votes and banked rock-bottom buys."""
        skip, cwhy = floor_ceiling.near_ceiling(floor_ceiling.levels_from_bars(bars), ask)
        if skip:
            self.say("Floor/Ceiling Brain", f"{sym}: {cwhy}")
            return self.say("Floor Chair", f"{sym} has the votes but sits under its ceiling. WAIT.")
        ok, reason, size = self.risk_check(sym)
        self.say("Risk Manager", reason)
        if not ok:
            return self.say("Floor Chair", f"{sym} has the votes but risk says no. WAIT.")
        if not self.buying:
            return self.say("Floor Chair", f"{sym} gets a BUY vote, but floor buying is switched OFF on the dashboard.")
        if not self.hours_ok():      # the round can start at 3:14 and finish after 3:15
            return self.say("Risk Manager", f"Buying hours ended at 3:15 PM Eastern; {sym} not bought.")
        self.say("Floor Chair", f"BUY {sym}: {why}. Sending ${size[0]:,.2f} order ({size[1]}).")
        self.order_note(sym, "NYSE trading floor", why)
        try:
            done, line = self.broker.buy_notional(sym, size[0])
        except Exception as exc:
            done, line = False, str(exc)[:200]
        self.bank.pop(sym, None)
        if done:
            with self.lock:
                self.open[sym] = {"t": int(self.now()), "avg": None, "qty": None, "peak": 0.0, "dollars": size[0]}
                self._save_state()
            self.say("Execution Desk", line + f". Exit Desk now watching it ({self.exit_rule_text()}).")
        else:
            self.say("Execution Desk", "Order not placed: " + line)

    def _fresh_bars(self, symbols):
        """1-minute bars for held / banked stocks, refreshed at most every BARS_EVERY seconds."""
        now = self.now()
        due = [s for s in symbols if now - self._bars_at.get(s, 0) >= BARS_EVERY or s not in self._bars]
        if due:
            got = self.broker.bars(due)
            for s in due:
                self._bars[s], self._bars_at[s] = [b for b in got.get(s) or [] if b[0] <= now], now
        return {s: self._bars[s] for s in symbols}

    def hunt(self):
        """"Buy only at rock bottom" ON: buy each banked vote in the middle of its next red trough."""
        now = self.now()
        self.bank = {s: t for s, t in self.bank.items() if now - t <= BANK_TTL}
        if not (self.bank and self.sw["rock_bottom"] and self.buying and self.hours_ok()):
            return
        is_open, to_close, _ = self.broker.clock()
        if not is_open or (to_close is not None and to_close < CLOSE_STOP):
            return
        for sym, bars in self._fresh_bars(list(self.bank)).items():
            ok, why = macd_climax.rock_bottom(_closes(bars))
            if not ok or now - bars[-1][0] > 90 or self.blocked_fn(sym):
                continue
            q = self.broker.quotes([sym]).get(sym)
            if not q or q[0] <= 0 or q[2] <= 0 or (q[2] - q[0]) / ((q[0] + q[2]) / 2) > MAX_SPREAD:
                continue
            self.bank.pop(sym, None)
            self.say("Rock Bottom Brain", f"{sym}: {why}")
            return self._buy(sym, "banked brain vote reached its red trough", bars, q[2])   # one at a time

    def risk_check(self, sym):
        try:
            acct, held = self.broker.account(), self.broker.positions()
        except Exception as exc:
            return False, f"Could not read the account ({type(exc).__name__}).", None
        size = self.order_size(sym, acct["equity"])
        room = max(0.0, min(acct["cash"], acct["buying_power"]) - CASH_RESERVE)
        if size[0] > room:   # Kelly or dollar box: never past cash/buying power minus the reserve
            capped = int(room * 100) / 100
            size = (capped, f"{size[1]}, trimmed to ${capped:,.2f} = cash/buying power minus ${CASH_RESERVE:.0f} reserve")
        ok, why = self._risk(sym, acct, held, size[0])
        return ok, why, size

    def _risk(self, sym, acct, held, dollars):
        if acct["blocked"]:
            return False, "Alpaca says trading is blocked on this account."
        if self.day_pnl <= -MAX_DAILY_LOSS:
            return False, f"Floor lost ${-self.day_pnl:.2f} today; daily limit ${MAX_DAILY_LOSS:.2f} reached."
        if sym in held or sym.replace("-", ".") in held:
            return False, f"We already hold {sym}."
        if len(self.open) >= MAX_OPEN:
            return False, f"{len(self.open)} floor positions already open (max {MAX_OPEN})."
        if acct["equity"] < 25000 and acct["daytrade_count"] >= 3:
            return False, (f"Pattern-day-trader guard: {acct['daytrade_count']} day trades in 5 days with equity "
                           f"${acct['equity']:,.0f} (< $25,000). A same-day exit would be a 4th.")
        if dollars < MIN_DOLLARS:
            return False, (f"Cash ${acct['cash']:,.2f} / buying power ${acct['buying_power']:,.2f} leaves under "
                           f"${MIN_DOLLARS:.0f} above the ${CASH_RESERVE:.0f} reserve.")
        return True, (f"Approved: cash ${acct['cash']:,.2f}, floor positions {len(self.open)}/{MAX_OPEN}, "
                      f"today ${self.day_pnl:+.2f}.")

    # ---- Exit Desk ---------------------------------------------------------
    def exits(self):
        if not self.open:
            return
        if not self._market_open():      # no sells into a closed market; positions wait for the bell
            return
        try:
            held = self.broker.positions()
        except Exception as exc:
            LOG.warning("exit desk positions: %s", exc)
            return
        now = self._exit_ok = self.now()
        climax = self.sw["climax_mode"]
        for sym, rec in list(self.open.items()):
            pos = held.get(sym) or held.get(sym.replace("-", "."))
            if pos is None:
                if now - rec["t"] > 120:            # filled-and-gone, or never filled
                    if rec.get("avg"):
                        pnl = (rec.get("last", rec["avg"]) - rec["avg"]) * (rec.get("qty") or 0)
                        self.day_pnl += pnl
                        self.say("Exit Desk", f"{sym} left the book outside the floor; about ${pnl:+.2f}.")
                    else:
                        self.say("Execution Desk", f"{sym} order never filled; dropping it.")
                    del self.open[sym]
                continue
            rec.update(avg=pos["avg"], qty=pos["qty"], last=pos["price"])
            pct = pos["price"] / pos["avg"] - 1
            rec["peak"] = max(rec.get("peak") or 0.0, pct)
            age = now - rec["t"]
            why = None
            if climax:                   # a climax switch is ON: it alone decides (plus its 1% stop)
                try:
                    why = self._climax_exit(sym, rec, pos, pct, now)
                except Exception as exc:
                    LOG.warning("MACD climax check %s: %s", sym, exc)
            elif pct >= TAKE_PROFIT:
                why = f"Take profit at {pct:+.2%}"
            elif pct <= -STOP_LOSS:
                why = f"Stop loss at {pct:+.2%}"
            elif rec["peak"] >= FADE_ARM and pct <= rec["peak"] - FADE_GIVEBACK and pct > 0:
                why = f"Momentum fade: peaked {rec['peak']:+.2%}, now {pct:+.2%}"
            elif age >= TIME_CUT:
                why = f"{TIME_CUT // 60}-minute cut at {pct:+.2%}"
            if not why:
                continue
            self.order_note(sym, "NYSE trading floor", why)
            try:
                ok, line = self.broker.sell_all(sym)
            except Exception as exc:
                ok, line = False, str(exc)[:200]
            if ok:
                pnl = (pos["price"] - pos["avg"]) * pos["qty"]
                self.day_pnl += pnl
                del self.open[sym]
                self.say("Exit Desk", f"{why}. {line}; about ${pnl:+.2f}, floor today ${self.day_pnl:+.2f}.")
            else:
                self.say("Exit Desk", f"{why}, but the sell failed: {line}")
        with self.lock:
            self._save_state()   # peaks and fills survive a restart

    def _market_open(self):
        """Alpaca's clock, asked at most every 30 s; keeps the last answer if a call fails."""
        now = self.now()
        if now - self._clock_at >= 30:
            try:
                self._is_open = bool(self.broker.clock()[0])
                self._clock_at = now
            except Exception as exc:
                LOG.warning("exit desk clock: %s", exc)
        return self._is_open

    def _climax_exit(self, sym, rec, pos, pct, now):
        """Reason to sell now under the MACD climax switches, or None."""
        if self.sw["stop"] and pct <= -CLIMAX_STOP:
            return f"1% stop loss at {pct:+.2%}"
        bars = _closes(self._fresh_bars([sym])[sym])
        if not bars:
            return None
        live = None
        if macd_climax.histogram([c for _, c in bars] + [pos["price"]])[-1] > 0:
            # Green wave under way: watch its peak on 5-second candles.
            try:
                live = macd_climax.live_closes([(t, 0, 0, 0, p) for t, p in self.broker.prints(sym)], now)
            except Exception as exc:
                LOG.debug("5 s candles %s: %s", sym, exc)
        # Count waves from the buy, or from the red trough after a climax that had no profit.
        since = max(rec.get("wait") or rec["t"], bars[0][0])      # (or from the start of the bar history)
        mode = 1 if rec.get("wait") else self.sw["climax_mode"]
        go, why, _ = macd_climax.climax_reached(bars, since, mode, live, sell_current=self.sw["green_wave"])
        if not go:
            return None
        profit = (self._sell_price(sym, pos["price"]) - pos["avg"]) * pos["qty"]
        if profit >= MIN_PROFIT - 1e-9:
            return f"{why}, {pct:+.2%}"
        # Under $0.01: keep trying while this green wave lasts, then wait for the next climax.
        if macd_climax.histogram([c for _, c in bars])[-1] <= 0:
            rec["wait"] = bars[-1][0]
            self.say("Exit Desk", f"{sym}: MACD climax passed without ${MIN_PROFIT:.2f} profit ({pct:+.2%}); waiting for the next one"
                     + (", 1% stop loss on." if self.sw["stop"] else "."))
        return None

    def _sell_price(self, sym, last):
        """The live bid when it is sane, else the last price."""
        try:
            bid = self.broker.quotes([sym])[sym][0]
            return bid if abs(bid / last - 1) <= MAX_SPREAD else last
        except Exception:
            return last

    # ---- background loop ----------------------------------------------------
    def start(self, round_every=60, exit_every=10):
        if self._thread and self._thread.is_alive():
            return self

        def loop():
            last_round = 0.0
            while True:
                try:
                    self.exits()
                except Exception as exc:
                    LOG.exception("exit desk failed")
                    self.say("Exit Desk", f"Check skipped after an error: {type(exc).__name__}")
                try:
                    if self.bank and time.time() - self._last_hunt >= 15:
                        self._last_hunt = time.time()
                        self.hunt()
                except Exception as exc:
                    LOG.warning("rock bottom hunt: %s", exc)
                if time.time() - last_round >= round_every:
                    last_round = time.time()
                    try:
                        self.round()
                    except Exception as exc:
                        LOG.exception("floor round failed")
                        self.say("Floor Chair", f"Round skipped after an error: {type(exc).__name__}: {str(exc)[:120]}")
                # 5-second candles near a MACD peak need a check every 5 seconds.
                time.sleep(min(exit_every, 5) if self.open and self.sw["climax_mode"] and self._is_open else exit_every)

        self._thread = threading.Thread(target=loop, name="nyse-trading-floor", daemon=True)
        self._thread.start()
        threading.Thread(target=self._trainer, name="nyse-floor-trainer", daemon=True).start()
        return self

    def _trainer(self):
        """Train once if no models exist, then every weekday after the close."""
        last = None
        while True:
            try:
                import pytz
                n = datetime.now(pytz.timezone("America/New_York"))
                missing = not any(p.exists() for p in ml.META_PATHS)
                due = n.weekday() < 5 and (n.hour, n.minute) >= (16, 20) and last != n.date()
                if missing or due:
                    last = n.date()
                    self.say("Floor Chair", "Training the XGBoost, TensorFlow and scikit-learn brains on recent history...")
                    r = subprocess.run([sys.executable, str(HERE / "train_stock_models.py")], cwd=str(HERE),
                                       capture_output=True, text=True, timeout=3 * 3600)
                    out = [l for l in (r.stdout or "").splitlines() if "AUC" in l]
                    for line in out:
                        self.say("Floor Chair", "Training result: " + line)
                    if r.returncode != 0 or not out:
                        self.say("Floor Chair", "Training did not finish: " + ((r.stderr or "").strip().splitlines() or ["no output"])[-1][:200])
                        if missing:
                            time.sleep(3600)
            except Exception as exc:
                LOG.warning("floor trainer: %s", exc)
            time.sleep(300)
