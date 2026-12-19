"""NYSE Trading Floor: a room of brains that discuss the next stock buy once a
minute, shown on the dashboard's "NYSE Trading Floor Dialogue" tile, and buy
when they agree. The Exit Desk sells every floor buy for profit.

Brains at the table:
  Momentum Brain      - RSI, MACD histogram turning up, Chandelier Exit long, above EMA20
  Order Book Brain    - share of size on the bid in the live quote, share of buying in
                        the last 3 minutes of prints (tick rule, C++23 engine)
  XGBoost Brain       - gradient-boosted trees trained on 1-minute history (train_stock_models.py)
  TensorFlow Brain    - neural network trained on the same history
  scikit-learn Brain  - histogram gradient boosting trained on the same history
  Risk Manager        - market hours, pattern-day-trader limit, cash reserve, open floor
                        positions, daily loss, thin markets
  Floor Chair         - counts the votes and decides BUY or WAIT
  Execution Desk      - sends the dollar (fractional) market order
  Exit Desk           - momentum fade, take profit, stop loss, time cut

A model brain whose model is missing, or failed its test on unseen data, says so
and does not vote. The floor buys only when the Order Book Brain agrees, at least
one voting model brain agrees (or the Momentum Brain when no model can vote), a
majority of voting brains agree, the Risk Manager approves, and BUYING is ON.
"""
import json
import logging
import os
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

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
BOOK_MIN, FLOW_MIN = 0.55, 0.55
MIN_PRINTS = 20            # prints in the last 3 minutes, else "thin market"
MAX_SPREAD = 0.003         # 0.30% of price
OPEN_WAIT, CLOSE_STOP = 5, 20   # minutes after the open / before the close with no new buys
MODEL_NAMES = ("XGBoost Brain", "TensorFlow Brain", "scikit-learn Brain")


# =========================================================== Alpaca adapter
class AlpacaBroker:
    """Everything the floor needs from Alpaca. `api` is the robot's tradeapi.REST,
    `data` its alpaca-py StockHistoricalDataClient."""

    def __init__(self, api, data, to_alpaca=lambda s: s.replace("-", ".")):
        from alpaca.data.enums import DataFeed
        from alpaca.data.requests import StockBarsRequest, StockLatestQuoteRequest, StockTradesRequest
        from alpaca.data.timeframe import TimeFrame
        self.api, self.data, self.sym = api, data, to_alpaca
        self._Bars, self._Quote, self._Trades = StockBarsRequest, StockLatestQuoteRequest, StockTradesRequest
        self._TF, self._feed = TimeFrame, DataFeed.IEX
        self._bars = {}   # symbol -> list of 1-minute bars (ts_end, h, l, c, v)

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
        """Session 1-minute bars per symbol, kept in a cache and topped up each call."""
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


# ============================================================= the floor
class NYSETradingFloor:
    def __init__(self, broker, symbols_fn, blocked_fn=None, state_path=STATE_PATH, clock=time.time, kelly_fn=None):
        self.broker, self.symbols_fn, self.blocked_fn = broker, symbols_fn, blocked_fn or (lambda s: False)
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
        self.open = st.get("open", {})          # symbol -> {t, avg, qty, peak}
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
            tmp.write_text(json.dumps({"buying": self.buying, "dollars": self.dollars, "kelly": self.kelly, "open": self.open}))
            os.replace(tmp, self.state_path)
        except OSError as exc:
            LOG.warning("floor state not saved: %s", exc)

    def say(self, who, text):
        with self.lock:
            self.lines.append({"t": int(self.now()), "who": who, "text": text})
        LOG.info("[nyse floor] %s: %s", who, text)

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
        quotes = self.broker.quotes(scan)
        candidates = []
        for sym in scan:
            if self.blocked_fn(sym):
                continue
            x = ml.live_features(bars.get(sym) or [])
            q = quotes.get(sym)
            if x is None or not q:
                continue
            bid, bsz, ask, asz = q
            mid = (bid + ask) / 2 if bid > 0 and ask > 0 else 0
            if not mid or (ask - bid) / mid > MAX_SPREAD:
                self.say("Risk Manager", f"{sym}: thin market right now (wide spread), skipping (no buy).")
                continue
            prices, sizes = self.broker.trades(sym)
            flow, prints = ml.flow_share(prices, sizes)
            if prints < MIN_PRINTS:
                self.say("Risk Manager", f"{sym}: thin market right now ({prints} prints in 3 min), skipping (no buy).")
                continue
            votes, notes = {}, {}
            rsi, hist_d1, hist_d2, ce, d20 = x[0], x[5], x[6], x[7], x[14]
            ok = 45 <= rsi <= 70 and hist_d1 > 0 and hist_d2 > 0 and ce > 0 and d20 > 0
            votes["Momentum Brain"] = ok
            notes["Momentum Brain"] = (f"RSI {rsi:.0f}, MACD hist {'rising' if hist_d1 > 0 and hist_d2 > 0 else 'not rising'}, "
                                       f"Chandelier {'long' if ce > 0 else 'not long'}, {d20:+.2%} vs EMA20")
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
            score = sum(votes.values()) / max(len(votes), 1)
            candidates.append((score, sym, votes, notes))
        if not candidates:
            return self.say("Floor Chair", "No live NYSE data this round.")
        candidates.sort(key=lambda c: -c[0])
        for score, sym, votes, notes in candidates[:2]:
            for who in ("Momentum Brain", "Order Book Brain") + MODEL_NAMES:
                if who in notes:
                    verdict = "BUY" if votes.get(who) else ("no vote" if who not in votes else "WAIT")
                    self.say(who, f"{sym}: {notes[who]} -> {verdict}")
        score, sym, votes, notes = candidates[0]
        models = [v for k2, v in votes.items() if k2 in MODEL_NAMES]
        model_ok = any(models) if models else votes["Momentum Brain"]
        n_yes = sum(votes.values())
        if not (votes["Order Book Brain"] and model_ok and n_yes > len(votes) / 2):
            return self.say("Floor Chair", f"Best is {sym} with {n_yes}/{len(votes)} votes. WAIT for a stronger setup.")
        ok, reason, size = self.risk_check(sym)
        self.say("Risk Manager", reason)
        if not ok:
            return self.say("Floor Chair", f"{sym} has the votes but risk says no. WAIT.")
        if not self.buying:
            return self.say("Floor Chair", f"{sym} gets a BUY vote, but floor buying is switched OFF on the dashboard.")
        self.say("Floor Chair", f"BUY {sym}: {n_yes}/{len(votes)} brains agree. Sending ${size[0]:,.2f} order ({size[1]}).")
        try:
            done, line = self.broker.buy_notional(sym, size[0])
        except Exception as exc:
            done, line = False, str(exc)[:200]
        if done:
            with self.lock:
                self.open[sym] = {"t": int(self.now()), "avg": None, "qty": None, "peak": 0.0}
                self._save_state()
            self.say("Execution Desk", line + f". Exit Desk now watching it (momentum fade, +{TAKE_PROFIT:.1%} take profit, "
                                              f"-{STOP_LOSS:.1%} stop, {TIME_CUT // 60} min cut).")
        else:
            self.say("Execution Desk", "Order not placed: " + line)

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
        try:
            held = self.broker.positions()
        except Exception as exc:
            LOG.warning("exit desk positions: %s", exc)
            return
        now = self.now()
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
            if pct >= TAKE_PROFIT:
                why = f"Take profit at {pct:+.2%}"
            elif pct <= -STOP_LOSS:
                why = f"Stop loss at {pct:+.2%}"
            elif rec["peak"] >= FADE_ARM and pct <= rec["peak"] - FADE_GIVEBACK and pct > 0:
                why = f"Momentum fade: peaked {rec['peak']:+.2%}, now {pct:+.2%}"
            elif age >= TIME_CUT:
                why = f"{TIME_CUT // 60}-minute cut at {pct:+.2%}"
            if not why:
                continue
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
                if time.time() - last_round >= round_every:
                    last_round = time.time()
                    try:
                        self.round()
                    except Exception as exc:
                        LOG.exception("floor round failed")
                        self.say("Floor Chair", f"Round skipped after an error: {type(exc).__name__}: {str(exc)[:120]}")
                time.sleep(exit_every)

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
