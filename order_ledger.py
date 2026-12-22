"""Order history: every order the robot sends to Alpaca, and the win / loss count.

wrap(api) puts this ledger between the robot and Alpaca, so an order cannot be missed, no
matter which brain sent it: the NYSE Trading Floor, the main strategy, the Brain Room's order
desk, trailing stops, scale-outs, sweeps or SELL ALL. For each order it records who sent it and
why, then watches it at Alpaca until it is finished and records the real filled quantity and
price. Alpaca's fills are the truth here, not the price the robot hoped for.

Win / loss. A trade is counted once, when its last shares are sold: a win if all its sales
together made money, a loss if they did not. A partial sale (scale-out) shows its own profit
and is counted with the final sale. The leftover sliver sold after a close is added to the total
but is not a second trade. Orders from before this ledger existed are imported from Alpaca's own
order history on the first start, and orders filled while the robot was off on each later start.

Files (next to the robot): order_history.sqlite3, trade-orders.log (one line per event),
nyse-trading-floor.log (the floor's dialogue). The .log files start a new file every day and
keep 7 days; the database keeps everything.
"""
import logging
import logging.handlers
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

LOG = logging.getLogger("order_ledger")
HERE = Path(__file__).resolve().parent
DONE = ("filled", "canceled", "expired", "rejected", "replaced", "done_for_day")
NOTE_TTL = 180           # seconds a "why" note may wait for its order
SLIVER = 0.01            # this share or less of a position left over = the position is closed
MAIN, FLOOR = "Main strategy", "NYSE trading floor"


def daily_log(name, path):
    """A logger with its own file: a new file every day, 7 days kept."""
    log = logging.getLogger(name)
    if not log.handlers:
        h = logging.handlers.TimedRotatingFileHandler(path, when="midnight", backupCount=7, encoding="utf-8", delay=True)
        h.setFormatter(logging.Formatter("%(asctime)s %(message)s", "%Y-%m-%d %H:%M:%S"))
        log.addHandler(h)
        log.setLevel(logging.INFO)
        log.propagate = False
    return log


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _epoch(v):
    if v is None:
        return None
    if hasattr(v, "timestamp"):
        return float(v.timestamp())
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _sym(s):
    return str(s or "").upper().replace("-", ".")


class OrderLedger:
    COLS = ("id", "ts", "symbol", "side", "type", "source", "why", "status", "qty", "price", "order_id",
            "pos_qty", "entry", "pnl", "counted", "trade_pnl", "filled_ts")

    def __init__(self, path=HERE / "order_history.sqlite3", log=None):
        self.path, self.lock, self.notes, self.api = str(path), threading.RLock(), {}, None
        self.log = log or daily_log("trade_orders", HERE / "trade-orders.log")
        self.on_close = lambda row: None        # called once per finished trade
        self.ready_at = time.time()
        with self._db() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL, symbol TEXT, side TEXT, type TEXT, source TEXT, why TEXT,
                status TEXT, qty REAL DEFAULT 0, price REAL, order_id TEXT UNIQUE, pos_qty REAL, entry REAL, pnl REAL,
                counted INTEGER DEFAULT 0, trade_pnl REAL, filled_ts REAL)""")
            db.execute("CREATE INDEX IF NOT EXISTS by_symbol ON orders (symbol, id)")

    def _db(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        return _Closing(db)

    # ---- who and why --------------------------------------------------------
    def note(self, symbol, source, why):
        """Say who is about to order this symbol, and why. Used by its next order."""
        with self.lock:
            self.notes[_sym(symbol)] = (time.time(), source, str(why or "")[:300])

    def explain(self, symbol, why):
        """The reason became known only after the sale: add it to that symbol's newest sell."""
        with self.lock, self._db() as db:
            r = db.execute("SELECT id FROM orders WHERE symbol=? AND side='sell' AND ts>? AND why='' ORDER BY id DESC LIMIT 1",
                           (_sym(symbol), time.time() - 600)).fetchone()
            if r:
                db.execute("UPDATE orders SET why=? WHERE id=?", (str(why or "")[:300], r["id"]))

    def _who(self, symbol, source):
        with self.lock:
            at, who, why = self.notes.pop(_sym(symbol), (0, None, ""))
        if who and time.time() - at <= NOTE_TTL:
            return who, why
        return (FLOOR if threading.current_thread().name == "nyse-trading-floor" else source), ""

    # ---- recording ------------------------------------------------------------
    def wrap(self, api):
        """Every order through this Alpaca client is recorded. Returns the same client."""
        if getattr(api, "_order_ledger", None) is self:
            return api
        self.api, submit, close = api, api.submit_order, api.close_position

        def submit_order(*a, **kw):
            symbol = kw.get("symbol", a[0] if a else None)
            side = str(kw.get("side", a[2] if len(a) > 2 else "buy")).lower()
            return self._send(lambda: submit(*a, **kw), symbol, side, str(kw.get("type", "market")))

        def close_position(symbol, *a, **kw):
            return self._send(lambda: close(symbol, *a, **kw), symbol, "sell", "market")

        api.submit_order, api.close_position, api._order_ledger = submit_order, close_position, self
        return api

    def _send(self, call, symbol, side, kind):
        """Book-keeping never stops an order: any failure here is only logged."""
        try:
            source, why = self._who(symbol, MAIN)
            pos = self._position(symbol) if side == "sell" else (None, None)
        except Exception as exc:
            LOG.warning("order note %s: %s", symbol, exc)
            source, why, pos = MAIN, "", (None, None)
        try:
            order = call()
        except Exception as exc:
            self._add(symbol, side, kind, source, (why + " | " if why else "") + "Alpaca refused it: " + str(exc)[:160], "rejected", None, pos)
            raise
        self._add(symbol, side, kind, source, why, "sent", getattr(order, "id", None), pos)
        return order

    def _position(self, symbol):
        try:
            p = self.api.get_position(symbol)
            return abs(float(p.qty)), float(p.avg_entry_price)
        except Exception:
            return self._held(_sym(symbol))

    def _held(self, symbol):
        """(shares, average cost) of a symbol from this ledger alone; (None, None) when unknown."""
        with self._db() as db:
            rows = db.execute("SELECT side,qty,price FROM orders WHERE symbol=? AND qty>0 ORDER BY COALESCE(filled_ts,ts), id", (symbol,)).fetchall()
        q = cost = 0.0
        for r in rows:
            if r["side"] == "buy":
                q, cost = q + r["qty"], cost + r["qty"] * (r["price"] or 0)
            elif q > 0:
                left = max(0.0, q - r["qty"])
                q, cost = (0.0, 0.0) if left <= q * SLIVER else (left, cost * left / q)
        return (q, cost / q) if q > 0 else (None, None)

    def _add(self, symbol, side, kind, source, why, status, order_id, pos):
        try:
            with self.lock, self._db() as db:
                db.execute("INSERT OR IGNORE INTO orders (ts,symbol,side,type,source,why,status,order_id,pos_qty,entry) VALUES (?,?,?,?,?,?,?,?,?,?)",
                           (time.time(), _sym(symbol), side, kind, source, why, status, str(order_id) if order_id else None, *pos))
            self.log.info("%s %s %s (%s) by %s%s", status.upper(), side.upper(), _sym(symbol), kind, source, ": " + why if why else "")
        except Exception as exc:
            LOG.error("order history could not be written: %s", exc, exc_info=True)

    # ---- watching orders until they are finished ----------------------------
    def poll(self):
        """Look up every unfinished order at Alpaca. Returns how many are still working."""
        with self._db() as db:
            rows = db.execute("SELECT * FROM orders WHERE status NOT IN (%s) AND order_id IS NOT NULL ORDER BY id" %
                              ",".join("?" * len(DONE)), DONE).fetchall()
        busy = 0
        for r in rows:
            try:
                o = self.api.get_order(r["order_id"])
            except Exception as exc:
                LOG.warning("order %s of %s could not be read: %s", r["order_id"], r["symbol"], exc)
                busy += 1
                continue
            busy += not self.update(r, o)
        return busy

    def update(self, r, o):
        status = str(getattr(o, "status", "") or r["status"]).lower()
        qty, price = _f(getattr(o, "filled_qty", 0)) or 0.0, _f(getattr(o, "filled_avg_price", None))
        done = status in DONE
        if status == r["status"] and qty == r["qty"]:
            return done
        at = _epoch(getattr(o, "filled_at", None)) or time.time()
        with self.lock:
            with self._db() as db:
                db.execute("UPDATE orders SET status=?, qty=?, price=?, filled_ts=? WHERE id=?",
                           (status, qty, price if price is not None else r["price"], at if qty else None, r["id"]))
            row = self._settle(r["id"]) if done and qty > 0 and r["side"] == "sell" else None
        if done:
            self.log.info("%s %s %s: %s shares at $%s%s", status.upper(), r["side"].upper(), r["symbol"], f"{qty:g}", price,
                          "" if not row or row["pnl"] is None else f", profit ${row['pnl']:+.4f}" +
                          (f". {'WIN' if row['trade_pnl'] > 0 else 'LOSS'}: the whole trade made ${row['trade_pnl']:+.4f}" if row["counted"] else ""))
        if row and row["counted"]:
            try:
                self.on_close(dict(row))
            except Exception as exc:
                LOG.error("win/loss hook for %s: %s", r["symbol"], exc, exc_info=True)
        return done

    def _settle(self, row_id):
        """Profit of one finished sale, and whether it closed the trade."""
        with self._db() as db:
            r = db.execute("SELECT * FROM orders WHERE id=?", (row_id,)).fetchone()
            last = db.execute("SELECT MAX(id) FROM orders WHERE symbol=? AND counted=1 AND id<?", (r["symbol"], row_id)).fetchone()[0] or 0
            if r["entry"] is None:
                return r                        # bought before any record: no honest profit to show
            pnl = (r["price"] - r["entry"]) * r["qty"]
            bought = db.execute("SELECT source FROM orders WHERE symbol=? AND side='buy' AND qty>0 AND id<? ORDER BY id DESC LIMIT 1", (r["symbol"], row_id)).fetchone()
            again = last == 0 or db.execute("SELECT 1 FROM orders WHERE symbol=? AND side='buy' AND qty>0 AND id>? AND id<?",
                                            (r["symbol"], last, row_id)).fetchone()
            # Shares left over after this sale? Then it was a partial sale.
            closed = not r["pos_qty"] or r["pos_qty"] - r["qty"] <= r["pos_qty"] * SLIVER
            prev = db.execute("SELECT qty*price AS v FROM orders WHERE id=?", (last,)).fetchone() if last else None
            sliver = not again and prev is not None and r["qty"] * r["price"] <= (prev["v"] or 0) * SLIVER
            counted = int(closed and not sliver)
            total = None
            if counted:
                total = pnl + (db.execute("SELECT SUM(pnl) FROM orders WHERE symbol=? AND side='sell' AND id>? AND id<?",
                                          (r["symbol"], last, row_id)).fetchone()[0] or 0.0)
            db.execute("UPDATE orders SET pnl=?, counted=?, trade_pnl=? WHERE id=?", (pnl, counted, total, row_id))
            out = dict(db.execute("SELECT * FROM orders WHERE id=?", (row_id,)).fetchone())
        out["bought_by"] = bought["source"] if bought else r["source"]
        return out

    # ---- history from before this ledger, or filled while the robot was off --------
    def import_history(self, limit=500):
        """Add filled Alpaca orders this ledger has not seen. Returns how many were added."""
        with self._db() as db:
            known = {r[0] for r in db.execute("SELECT order_id FROM orders WHERE order_id IS NOT NULL")}
            newest = db.execute("SELECT MAX(filled_ts) FROM orders").fetchone()[0]
        got = self.api.list_orders(status="closed", limit=limit, direction="desc", nested=False)
        new = [o for o in got if str(getattr(o, "id", "")) not in known and (_f(getattr(o, "filled_qty", 0)) or 0) > 0
               and (_epoch(getattr(o, "filled_at", None)) or 0) >= (newest or 0) - 60
               and (_epoch(getattr(o, "filled_at", None)) or 0) < self.ready_at]
        new.sort(key=lambda o: _epoch(o.filled_at))
        for o in new:
            symbol, side, at = _sym(o.symbol), str(o.side).lower(), _epoch(o.filled_at)
            pos = self._held(symbol) if side == "sell" else (None, None)
            if pos[0] is None or pos[0] < _f(o.filled_qty) * (1 - SLIVER):
                pos = (None, None)              # its buy is older than the history: profit unknown
            with self.lock:
                with self._db() as db:
                    cur = db.execute("""INSERT OR IGNORE INTO orders (ts,symbol,side,type,source,why,status,qty,price,order_id,pos_qty,entry,filled_ts)
                                     VALUES (?,?,?,?,?,?,'filled',?,?,?,?,?,?)""",
                                     (at, symbol, side, str(getattr(o, "type", "") or "market"), "Alpaca history", "imported from Alpaca's order history",
                                      _f(o.filled_qty), _f(o.filled_avg_price), str(o.id), *pos, at))
                    row_id = cur.lastrowid
                if side == "sell":
                    self._settle(row_id)
        if new:
            self.log.info("IMPORTED %d filled orders from Alpaca's order history", len(new))
        return len(new)

    def start(self):
        def loop():
            try:
                self.import_history()
            except Exception as exc:
                LOG.warning("Alpaca order history not imported: %s", exc)
            while True:
                busy = 1
                try:
                    busy = self.poll()
                except Exception as exc:
                    LOG.warning("order watch: %s", exc)
                time.sleep(3 if busy else 2)
        threading.Thread(target=loop, name="order-ledger", daemon=True).start()
        return self

    # ---- the dashboard ------------------------------------------------------
    def snapshot(self, limit=60):
        """Cached for 2 seconds: the dashboard asks once a second."""
        hit = self.__dict__.get("_snap")
        if hit is None or time.time() - hit[0] > 2:
            hit = self._snap = (time.time(), self._snapshot(limit))
        return hit[1]

    def _snapshot(self, limit):
        try:
            from zoneinfo import ZoneInfo
            et = datetime.now(ZoneInfo("America/New_York"))
            midnight = et.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        except Exception:
            midnight = time.time() - 86400
        with self._db() as db:
            rows = db.execute("SELECT * FROM orders ORDER BY COALESCE(filled_ts,ts) DESC, id DESC LIMIT ?", (limit,)).fetchall()
            sells = db.execute("SELECT * FROM orders WHERE side='sell' AND pnl IS NOT NULL").fetchall()
            last_buy = {}
            by_source = {}
            for r in db.execute("SELECT id,symbol,side,source,counted,trade_pnl FROM orders WHERE qty>0 ORDER BY COALESCE(filled_ts,ts), id"):
                if r["side"] == "buy":
                    last_buy[r["symbol"]] = r["source"]
                elif r["counted"]:
                    self._tally(by_source.setdefault(last_buy.get(r["symbol"], r["source"]), _blank()), r["trade_pnl"])
        total, today = _blank(), _blank()
        for r in sells:
            for box in (total,) + ((today,) if (r["filled_ts"] or 0) >= midnight else ()):
                box["pnl"] += r["pnl"]
                if r["counted"]:
                    self._tally(box, r["trade_pnl"], money=False)
        return {"orders": [{k: r[k] for k in ("ts", "symbol", "side", "type", "source", "why", "status", "qty", "price", "pnl",
                                              "counted", "trade_pnl", "filled_ts")} for r in rows],
                "total": total, "today": today, "by_source": by_source}

    @staticmethod
    def _tally(box, pnl, money=True):
        box["wins" if pnl > 0 else "losses"] += 1
        if money:
            box["pnl"] += pnl


def _blank():
    return {"wins": 0, "losses": 0, "pnl": 0.0}


class _Closing:
    """A sqlite connection that commits and closes at the end of the with block."""
    def __init__(self, db):
        self.db = db

    def __enter__(self):
        return self.db

    def __exit__(self, kind, *rest):
        try:
            if kind is None:
                self.db.commit()
        finally:
            self.db.close()
