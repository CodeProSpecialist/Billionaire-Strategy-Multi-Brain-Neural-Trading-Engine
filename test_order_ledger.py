"""Order history: every order is recorded with its real fill, and each trade counts once."""
import ast
import threading
import time
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

import order_ledger as ol

HERE = Path(__file__).resolve().parent


class Alpaca:
    """Market orders fill at `px` when `fill` is on; positions follow the fills."""
    def __init__(self):
        self.px, self.fill, self.orders, self.pos, self.closed = 100.0, True, {}, {}, []

    def submit_order(self, symbol, qty=None, side="buy", type="market", time_in_force="day", notional=None):
        if symbol == "BAD":
            raise ValueError("not tradable")
        o = NS(id=f"o{len(self.orders)}", symbol=symbol, side=side, type=type, status="new", filled_qty=0, filled_avg_price=None,
               filled_at=None, want=float(qty) if qty else notional / self.px)
        self.orders[o.id] = o
        if self.fill and type == "market":
            self.done(o)
        return o

    def done(self, o):
        o.status, o.filled_qty, o.filled_avg_price, o.filled_at = "filled", str(o.want), str(self.px), None
        q, avg = self.pos.get(o.symbol, (0.0, 0.0))
        if o.side == "buy":
            self.pos[o.symbol] = (q + o.want, (q * avg + o.want * self.px) / (q + o.want))
        else:
            q -= o.want
            self.pos.pop(o.symbol) if q <= 1e-9 else self.pos.__setitem__(o.symbol, (q, avg))

    def close_position(self, symbol):
        return Alpaca.submit_order(self, symbol, qty=self.pos[symbol][0], side="sell")     # the real client does not call submit_order here

    def get_order(self, oid): return self.orders[oid]

    def get_position(self, symbol):
        q, avg = self.pos[symbol]
        return NS(qty=str(q), avg_entry_price=str(avg))

    def list_orders(self, **kw): return self.closed


@pytest.fixture
def desk(tmp_path):
    a = Alpaca()
    led = ol.OrderLedger(tmp_path / "o.sqlite3", log=ol.daily_log(f"t{tmp_path}", tmp_path / "t.log"))
    led.wrap(a)
    led.closes = []
    led.on_close = led.closes.append
    return a, led


def snap(led):
    return led._snapshot(60)


def test_win_loss_source_and_reason(desk, tmp_path):
    a, led = desk
    led.note("AAPL", ol.FLOOR, "4/5 brains agree (Momentum, Order Book)")
    a.submit_order(symbol="AAPL", notional=1.0, side="buy"); led.poll()
    a.px = 101
    led.note("AAPL", ol.FLOOR, "MACD climax #1")
    a.close_position("AAPL"); led.poll()
    a.px = 100; a.submit_order(symbol="MSFT", notional=50, side="buy"); led.poll()
    a.px = 99; a.submit_order(symbol="MSFT", qty="0.5", side="sell"); led.poll()
    led.explain("MSFT", "hard stop")
    s = snap(led)
    assert (s["total"]["wins"], s["total"]["losses"]) == (1, 1)
    assert s["total"]["pnl"] == pytest.approx(0.01 - 0.5) and s["today"] == s["total"]
    assert s["by_source"][ol.FLOOR]["wins"] == 1 and s["by_source"][ol.MAIN]["losses"] == 1
    by = {(o["symbol"], o["side"]): o for o in s["orders"]}
    assert by["AAPL", "buy"]["why"].startswith("4/5") and by["AAPL", "sell"]["why"] == "MACD climax #1"
    assert by["MSFT", "sell"]["why"] == "hard stop" and by["MSFT", "buy"]["price"] == 100
    assert [c["symbol"] for c in led.closes] == ["AAPL", "MSFT"]
    log = (tmp_path / "t.log").read_text()
    assert "SENT BUY AAPL" in log and "WIN" in log and "LOSS" in log


def test_partial_sales_and_leftover_dust_are_one_trade(desk):
    a, led = desk
    a.submit_order(symbol="NVDA", qty="10", side="buy"); led.poll()
    a.px = 102; a.submit_order(symbol="NVDA", qty="5", side="sell"); led.poll()
    assert snap(led)["total"] == {"wins": 0, "losses": 0, "pnl": 10.0}
    a.px = 99; a.submit_order(symbol="NVDA", qty="4.999", side="sell"); led.poll()     # a sliver stays
    a.close_position("NVDA"); led.poll()
    t = snap(led)["total"]
    assert (t["wins"], t["losses"]) == (1, 0) and t["pnl"] == pytest.approx(5)         # +10 and -5: one win
    a.px = 100; a.submit_order(symbol="NVDA", qty="1", side="buy"); led.poll()
    a.px = 98; a.close_position("NVDA"); led.poll()
    assert snap(led)["total"]["losses"] == 1


def test_orders_that_wait_and_orders_refused(desk):
    a, led = desk
    a.submit_order(symbol="AMD", qty="2", side="buy"); led.poll()
    stop = a.submit_order(symbol="AMD", qty="2", side="sell", type="trailing_stop")
    assert led.poll() == 1 and snap(led)["total"]["losses"] == 0
    a.px = 95; a.done(stop)
    assert led.poll() == 0 and snap(led)["total"]["losses"] == 1
    with pytest.raises(ValueError):
        a.submit_order(symbol="BAD", qty="1", side="buy")
    bad = snap(led)["orders"][0]
    assert bad["status"] == "rejected" and "not tradable" in bad["why"]
    assert led.wrap(a) is a and a.submit_order(symbol="AMD", qty="1", side="buy") and len(snap(led)["orders"]) == 4


def test_a_broken_ledger_never_stops_an_order(desk, monkeypatch):
    a, led = desk
    monkeypatch.setattr(led, "_db", lambda: 1 / 0)
    assert a.submit_order(symbol="AAPL", qty="1", side="buy").status == "filled"
    assert a.close_position("AAPL").status == "filled"


def test_past_orders_are_imported_once(desk):
    a, led = desk
    row = lambda i, side, px, t, sym="TSLA", q="1": NS(id=f"h{i}", symbol=sym, side=side, type="market", filled_qty=q, filled_avg_price=str(px), filled_at=t)
    a.closed = [row(4, "sell", 9, "2026-12-03T16:00:00Z", "OLD"), row(3, "sell", 110, "2026-12-02T16:00:00Z"),
                row(2, "buy", 100, "2026-12-01T16:00:00Z")]
    assert led.import_history() == 3 and led.import_history() == 0
    s = snap(led)
    assert (s["total"]["wins"], s["total"]["losses"]) == (1, 0)
    assert next(o for o in s["orders"] if o["symbol"] == "OLD")["pnl"] is None        # its buy is not known
    assert s["today"]["wins"] == 0 and led.closes == []                                 # old trades do not retrain anything


def test_floor_thread_is_recognised_and_floor_writes_its_log(desk, tmp_path):
    import nyse_floor as nf
    from test_nyse_floor import FakeBroker, NOON, YesBrain, make_bars
    a, led = desk
    t = threading.Thread(target=lambda: a.submit_order(symbol="AAPL", qty="1", side="buy"), name="nyse-trading-floor")
    t.start(); t.join()
    assert snap(led)["orders"][0]["source"] == ol.FLOOR
    notes = []
    b = FakeBroker(make_bars())
    f = nf.NYSETradingFloor(b, lambda: ["AAPL"], state_path=tmp_path / "s.json", clock=lambda: NOON,
                            dialogue_log=ol.daily_log(f"f{tmp_path}", tmp_path / "floor.log"), order_note=lambda *x: notes.append(x))
    f.load_models, f.buying = (lambda: None), True
    f.brains = {n: YesBrain() for n in nf.MODEL_NAMES}
    f.sw["climax_mode"] = 0
    f.round()
    b.held["AAPL"]["price"] = 101.0
    f.exits()
    assert [n[:2] for n in notes] == [("AAPL", ol.FLOOR)] * 2 and "Take profit" in notes[1][2] and "XGBoost" in notes[0][2]
    assert "Floor Chair: BUY AAPL" in (tmp_path / "floor.log").read_text()


def test_floor_closes_reach_the_stock_record_once():
    src = next(HERE.glob("billionaire_strategy_*_robot_v*.py")).read_text()
    node = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "_count_brain_close")
    got, cleared = [], []
    query = NS(filter=lambda *a: NS(delete=lambda **k: cleared.append(1)))
    ns = {"PERSYMBOL": NS(record=lambda *a: got.append(a)), "to_yf": lambda s: s.replace(".", "-"), "logging": __import__("logging"),
          "Session": lambda: NS(query=lambda p: query, commit=lambda: None, rollback=lambda: None, close=lambda: None),
          "Position": NS(symbols=NS(in_=lambda x: x))}
    exec(compile(ast.Module([node], []), "x", "exec"), ns)
    ns["_count_brain_close"]({"source": ol.MAIN, "symbol": "AAPL", "trade_pnl": 1.0})      # sell_stocks() counts these
    ns["_count_brain_close"]({"source": ol.FLOOR, "symbol": "BRK.B", "trade_pnl": -0.5})
    assert got == [("BRK-B", False, -0.5)] and cleared == [1]
