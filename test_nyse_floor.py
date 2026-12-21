"""Tests for the NYSE Trading Floor, its C++23 engine and its model brains.
Run: python3 -m pytest -q test_nyse_floor.py   (no Alpaca account needed)"""
import numpy as np
import pytest

import nyse_floor as nf
import stock_ml as ml


def et(y, mo, d, h, mi, s=0):
    from datetime import datetime
    from zoneinfo import ZoneInfo
    return datetime(y, mo, d, h, mi, s, tzinfo=ZoneInfo("America/New_York")).timestamp()


NOON = et(2026, 12, 21, 12, 0)    # a Monday market day, inside buying hours


def make_bars(n=700, drift=0.0005, seed=1, start=1765200000):
    r = np.random.default_rng(seed)
    c = 100 * np.exp(np.cumsum(r.normal(drift, 0.001, n)))
    ts = start - start % 60 + 60 * np.arange(n)
    return [(int(ts[i]), c[i] * 1.001, c[i] * 0.999, float(c[i]), float(r.integers(100, 5000))) for i in range(n)]


def test_native_engine_matches_numpy():
    assert ml.native().lib is not None, ml.native().why
    bars = make_bars()
    _, a = ml.base_matrix(bars)
    _, b = ml._base_matrix_numpy(bars)
    assert a.shape == b.shape and np.abs(a - b).max() < 1e-9


def test_native_flow_matches_numpy():
    r = np.random.default_rng(3)
    p, s = 50 + np.cumsum(r.normal(0, .01, 400)), r.integers(1, 300, 400).astype(float)
    assert ml.flow_share(p, s) == pytest.approx(ml._flow_numpy(list(p), list(s)))


def test_native_rejects_bad_bars():
    bars = make_bars(200)
    bars[100] = (bars[100][0], np.nan, 1, 1, 1)
    with pytest.raises(ValueError):
        ml.native().base_matrix(bars)


def test_live_row_equals_training_row():
    bars = make_bars()
    idx, X = ml.dataset_features(bars)
    assert idx[-1] == len(bars) - 1
    assert np.allclose(ml.live_features(bars), X[-1])


def test_labels_need_take_profit_before_stop():
    t = 1765200000
    flat = [(t + 60 * i, 100.0, 100.0, 100.0, 1.0) for i in range(30)]
    up = list(flat); up[3] = (up[3][0], 101.0, 100.0, 100.0, 1.0)
    dn = list(flat); dn[2] = (dn[2][0], 100.0, 99.0, 100.0, 1.0); dn[3] = up[3]
    assert ml.labels(up, [0])[0] == 1
    assert ml.labels(dn, [0])[0] == 0
    assert ml.labels(flat, [29])[0] == -1


class FakeBroker:
    def __init__(self, bars):
        self.b, self.held, self.orders, self.sold = bars, {}, [], []
        self.acct = {"cash": 1000.0, "buying_power": 1000.0, "equity": 30000.0, "daytrade_count": 0,
                     "pdt": False, "blocked": False}
        self.quote = (99.99, 900, 100.01, 100)
        self.flow = ([100 + 0.01 * i for i in range(60)], [10.0] * 60)

    def clock(self): return True, 200, 60
    def account(self): return dict(self.acct)
    def positions(self): return {k: dict(v) for k, v in self.held.items()}
    def bars(self, syms): return {s: self.b for s in syms}
    def quotes(self, syms): return {s: self.quote for s in syms}
    def trades(self, sym, seconds=180): return self.flow

    def buy_notional(self, sym, dollars):
        self.orders.append((sym, dollars))
        self.held[sym] = {"qty": dollars / 100, "avg": 100.0, "price": 100.0}
        return True, f"Bought ${dollars} of {sym}"

    def sell_all(self, sym):
        self.sold.append(sym)
        self.held.pop(sym, None)
        return True, f"Sold all {sym}"


class YesBrain:
    def __init__(self, p=0.9, useful=True):
        self.p = p
        self.meta = {"suggested_threshold": 0.5, "useful": useful}
    def score(self, x): return self.p


def floor(tmp_path, broker, buying=True, brains=(0.9, 0.9, 0.9), climax=0):
    f = nf.NYSETradingFloor(broker, lambda: ["AAPL", "MSFT"], state_path=tmp_path / "s.json", clock=lambda: NOON)
    f.sw["climax_mode"] = climax          # 0: the percent / time exits
    f.load_models = lambda: None
    f.brains = {n: (YesBrain(p) if p is not None else None) for n, p in zip(nf.MODEL_NAMES, brains)}
    f.buying = buying
    return f


def text(f):
    return "\n".join(f"{l['who']}: {l['text']}" for l in f.lines)


def test_floor_buys_when_brains_agree(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b)
    f.round()
    assert len(b.orders) == 1 and b.orders[0][1] == f.dollars == 1.0
    assert "Floor Chair: BUY" in text(f) and "Execution Desk" in text(f)


def test_floor_respects_buying_off(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b, buying=False)
    f.round()
    assert not b.orders and "switched OFF" in text(f)


def test_models_that_failed_unseen_test_do_not_vote(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b, brains=(0.1, 0.1, 0.1))
    f.round()
    assert not b.orders and "WAIT" in text(f)


def test_thin_market_skips(tmp_path):
    b = FakeBroker(make_bars())
    b.flow = ([100.0] * 5, [1.0] * 5)
    f = floor(tmp_path, b)
    f.round()
    assert not b.orders and "thin market right now" in text(f) and "thin market: AAPL, MSFT" in text(f)


def test_pdt_guard(tmp_path):
    b = FakeBroker(make_bars())
    b.acct.update(equity=5000.0, daytrade_count=3)
    f = floor(tmp_path, b)
    f.round()
    assert not b.orders and "Pattern-day-trader" in text(f)


def test_market_closed_says_once(tmp_path):
    b = FakeBroker(make_bars())
    b.clock = lambda: (False, None, None)
    f = floor(tmp_path, b)
    f.round(); f.round()
    assert text(f).count("NYSE is closed") == 1 and not b.orders


@pytest.mark.parametrize("price,age,expect", [
    (100.7, 10, "Take profit"), (99.3, 10, "Stop loss"), (100.1, 10_000, "minute cut"), (100.05, 10, None)])
def test_exit_desk(tmp_path, price, age, expect):
    b = FakeBroker(make_bars())
    b.held["AAPL"] = {"qty": 1.0, "avg": 100.0, "price": price}
    f = floor(tmp_path, b)
    f.open["AAPL"] = {"t": f.now() - age, "avg": None, "qty": None, "peak": 0.0}
    f.exits()
    if expect:
        assert b.sold == ["AAPL"] and expect in text(f) and "AAPL" not in f.open
    else:
        assert not b.sold and "AAPL" in f.open


def test_momentum_fade(tmp_path):
    b = FakeBroker(make_bars())
    b.held["AAPL"] = {"qty": 1.0, "avg": 100.0, "price": 100.4}
    f = floor(tmp_path, b)
    f.open["AAPL"] = {"t": f.now(), "avg": None, "qty": None, "peak": 0.0}
    f.exits()
    assert not b.sold
    b.held["AAPL"]["price"] = 100.15
    f.exits()
    assert b.sold == ["AAPL"] and "Momentum fade" in text(f)


def test_toggle_persists(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b, buying=False)
    f.set_buying(True)
    g = nf.NYSETradingFloor(b, lambda: [], state_path=tmp_path / "s.json")
    assert g.buying is True and g.snapshot()["enabled"] is True


def test_training_pipeline_writes_loadable_brains(tmp_path, monkeypatch):
    pytest.importorskip("xgboost"); pytest.importorskip("sklearn")
    import train_stock_models as tr
    for name in ("MODEL_DIR", "XGB_PATH", "XGB_META", "TF_PATH", "TF_META", "SK_PATH", "SK_META"):
        monkeypatch.setattr(ml, name, tmp_path / getattr(ml, name).name)
    monkeypatch.setattr(ml, "META_PATHS", (ml.XGB_META, ml.TF_META, ml.SK_META))
    bars = {f"S{i}": make_bars(1500, drift=0.0, seed=i) for i in range(4)}
    X, y, _ = tr.build_dataset(bars)
    res = tr.train(X, y, quiet=True)
    assert "XGBoost" in res and "scikit-learn" in res
    try:
        import tensorflow  # noqa: F401
        assert "TensorFlow" in res
    except ImportError:
        pass
    x = ml.live_features(bars["S0"])
    brains = [ml.XGBBrain, ml.SKBrain] + ([ml.TFBrain] if "TensorFlow" in res else [])
    for cls in brains:
        b = cls()
        assert b.ready and 0.0 <= b.score(x) <= 1.0


def test_order_amount_box_saves_and_validates(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b)
    assert f.snapshot()["settings"]["dollars"] == 1.0
    f.set_dollars(25.5)
    for bad in (0.5, 20000, "abc"):
        with pytest.raises(ValueError):
            f.set_dollars(bad)
    g = nf.NYSETradingFloor(b, lambda: ["AAPL"], state_path=tmp_path / "s.json", clock=lambda: NOON)
    assert g.dollars == 25.5
    g.load_models = lambda: None
    g.brains = {n: YesBrain() for n in nf.MODEL_NAMES}
    g.buying = True
    g.round()
    assert b.orders == [("AAPL", 25.5)]


@pytest.mark.parametrize("kf,expect", [(0.04, 1200.0), (None, 10.0), (0.0, 10.0)])
def test_kelly_switch_sizes_orders(tmp_path, kf, expect):
    b = FakeBroker(make_bars())
    b.acct.update(cash=5000.0, buying_power=5000.0)
    f = floor(tmp_path, b)
    f.kelly_fn = lambda s: kf
    f.set_dollars(10)
    f.round()
    assert b.orders[-1][1] == 10.0          # switch OFF: dollar box
    b.held.clear(); f.open.clear()
    f.set_kelly(True)
    f.round()
    assert b.orders[-1][1] == pytest.approx(expect)   # 4% of $30,000 equity, or the box
    g = nf.NYSETradingFloor(b, lambda: [], state_path=tmp_path / "s.json")
    assert g.kelly is True and g.snapshot()["kelly"] is True


@pytest.mark.parametrize("kelly,cash,bp,expect", [
    (True, 400.0, 400.0, 395.0),      # Kelly wants $1,200 -> cash minus $5
    (False, 30.0, 500.0, 25.0),       # dollar box $100 -> cash minus $5
    (False, 900.0, 60.0, 55.0),       # buying power is the tighter limit
    (False, 5.5, 5.5, None),          # under $1 left above the reserve: no buy
])
def test_cash_minus_reserve_caps_every_size(tmp_path, kelly, cash, bp, expect):
    b = FakeBroker(make_bars())
    b.acct.update(cash=cash, buying_power=bp)
    f = floor(tmp_path, b)
    f.kelly_fn = lambda s: 0.04
    f.dollars, f.kelly = 100.0, kelly
    f.round()
    if expect is None:
        assert not b.orders and "reserve" in text(f)
    else:
        assert b.orders[-1][1] == pytest.approx(expect) and "trimmed" in text(f)


# ------------------------------------------------ metals-robot stock strategy
def test_buy_hours_calendar():
    ok = nf.buy_hours_open
    assert not ok(et(2026, 12, 21, 9, 59, 59)) and ok(et(2026, 12, 21, 10, 0))
    assert ok(et(2026, 12, 21, 15, 14, 59)) and not ok(et(2026, 12, 21, 15, 15))
    assert ok(et(2026, 7, 21, 10, 0)) and not ok(et(2026, 7, 21, 9, 59))      # daylight time
    assert not ok(et(2026, 12, 19, 12, 0)) and not ok(et(2026, 12, 25, 11, 0))   # Saturday, Christmas
    assert ok(et(2026, 11, 27, 12, 30)) and not ok(et(2026, 11, 27, 13, 30))   # half day


@pytest.mark.parametrize("h,m,on,buys", [(9, 45, True, 0), (10, 0, True, 1), (15, 15, True, 0),
                                         (9, 45, False, 1), (15, 15, False, 1)])
def test_buy_hours_switch_gates_floor_buys(tmp_path, h, m, on, buys):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b)
    f.now = lambda: et(2026, 12, 21, h, m)
    f.set_switch("buy_hours", on)
    f.round()
    assert len(b.orders) == buys


def test_round_that_runs_past_315_does_not_buy(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b)
    f.now = lambda: et(2026, 12, 21, 15, 14, 50)
    real = b.trades
    def slow(sym, seconds=180):
        f.now = lambda: et(2026, 12, 21, 15, 15, 2)
        return real(sym)
    b.trades = slow
    f.round()
    assert not b.orders and "ended at 3:15" in text(f)


def test_exits_run_outside_buy_hours(tmp_path):
    b = FakeBroker(make_bars())
    b.held["AAPL"] = {"qty": 1.0, "avg": 100.0, "price": 98.9}
    f = floor(tmp_path, b, climax=1)
    f.now = lambda: et(2026, 12, 21, 15, 40)
    f.open["AAPL"] = {"t": f.now() - 60, "avg": None, "qty": None, "peak": 0.0, "dollars": 100.0}
    f.exits()
    assert b.sold == ["AAPL"] and "1% stop loss" in text(f)


def test_switch_defaults_exclusive_and_saved(tmp_path):
    b = FakeBroker(make_bars())
    f = nf.NYSETradingFloor(b, lambda: [], state_path=tmp_path / "s.json")
    assert f.snapshot()["switches"] == {"buy_hours": True, "climax1": True, "climax2": False, "stop": True,
                                        "green_wave": True, "rock_bottom": False}
    f.set_switch("climax2", True); f.set_switch("climax1", False); f.set_switch("buy_hours", False)
    for bad in (("nope", True), ("stop", "yes"), ("climax_mode", True)):
        with pytest.raises(ValueError):
            f.set_switch(*bad)
    g = nf.NYSETradingFloor(b, lambda: [], state_path=tmp_path / "s.json").snapshot()["switches"]
    assert g["climax2"] and not g["climax1"] and not g["buy_hours"]


def wave(n=300, period=40, end=NOON):
    c = [100 + 2 * np.sin(2 * np.pi * i / period) for i in range(n)]
    return [(int(end) - 60 * (n - 1 - i), c[i] + .01, c[i] - .01, float(c[i]), 1000.0) for i in range(n)]


def replay(tmp_path, bought_in, green_wave=True, mode=1, avg=None):
    """Buy at the first bar after 100 whose histogram is `bought_in`, then walk minute by minute."""
    import macd_climax as mc
    bars = wave()
    h = mc.histogram([x[3] for x in bars])
    i = next(k for k in range(100, 200) if (h[k] > 0) == (bought_in == "green") and h[k] > h[k - 1]
             and (h[k - 1] > 0) == (bought_in == "green"))
    b = FakeBroker(bars)
    f = floor(tmp_path, b, climax=mode)
    f.sw["green_wave"], f.sw["stop"] = green_wave, False      # climax rule only
    b.held["AAPL"] = {"qty": 1.0, "avg": avg or bars[i][3], "price": bars[i][3]}
    f.open["AAPL"] = {"t": bars[i][0], "avg": None, "qty": None, "peak": 0.0, "dollars": 100.0}
    b.quote = (0, 0, 0, 0)
    for k in range(i + 1, len(bars)):
        t = bars[k][0]
        f.now = lambda t=t: t
        b.b, b.held["AAPL"]["price"] = bars[:k + 1], bars[k][3]
        f.exits()
        if b.sold:
            return i, k, h, f
    return i, None, h, f


def test_red_trough_buy_sells_at_first_then_second_climax(tmp_path):
    i, k, h, f = replay(tmp_path, "red")
    assert h[k] > 0 and h[k] < h[k - 1] and "MACD green-bar climax #1" in text(f)
    _, k2, _, _ = replay(tmp_path, "red", mode=2)
    assert k2 > k and any(x <= 0 for x in h[k:k2])


def test_green_wave_switch(tmp_path):
    i, k, h, _ = replay(tmp_path, "green")
    assert all(x > 0 for x in h[i:k + 1])                       # sold at the wave it was bought in
    _, k2, _, _ = replay(tmp_path, "green", green_wave=False)
    assert any(x <= 0 for x in h[i:k2])                         # that wave skipped
    _, k3, _, _ = replay(tmp_path, "green", avg=103.0)
    assert any(x <= 0 for x in h[i:k3])                         # no profit at that climax: skipped too


def test_five_second_candles_catch_the_peak(tmp_path):
    import macd_climax as mc
    bars = wave()
    h = mc.histogram([x[3] for x in bars])
    k = next(k for k in range(150, 250) if h[k] > 0 and h[k - 1] <= 0) + 2
    bars = bars[:k + 1]
    t, last = bars[-1][0], bars[-1][3]
    b = FakeBroker(bars)
    b.held["AAPL"] = {"qty": 1.0, "avg": 90.0, "price": last}
    f = floor(tmp_path, b, climax=1)
    f.now = lambda: t + 21
    f.open["AAPL"] = {"t": t - 600, "avg": None, "qty": None, "peak": 0.0, "dollars": 100.0}
    b.prints = lambda s: [(t + 1, last + .5), (t + 6, last + 1), (t + 11, last + 1.5), (t + 16, last + 2)]
    f.exits()
    assert not b.sold
    b.prints = lambda s: [(t + 1, last + 2), (t + 6, last + 1.5), (t + 11, last + .5), (t + 16, last - .5)]
    f.exits()
    assert b.sold == ["AAPL"] and "5 s candles" in text(f)


def test_no_climax_or_stop_sell_while_market_closed(tmp_path):
    b = FakeBroker(make_bars())
    b.clock = lambda: (False, None, None)
    b.held["AAPL"] = {"qty": 1.0, "avg": 100.0, "price": 80.0}
    f = floor(tmp_path, b, climax=1)
    f.open["AAPL"] = {"t": NOON, "avg": None, "qty": None, "peak": 0.0, "dollars": 100.0}
    f.exits()
    assert not b.sold and "AAPL" in f.open


def test_rock_bottom_banks_then_buys_in_red_trough(tmp_path):
    import macd_climax as mc
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b, climax=1)
    f.sw["rock_bottom"] = True
    f.round()
    assert not b.orders and len(f.bank) == 1 and "banked" in text(f)
    bars, bought = wave(), None
    for k in range(100, 300):
        f.now = lambda t=bars[k][0]: t
        f.bank = {s: bars[k][0] for s in f.bank}
        b.b = bars[:k + 1]
        c = bars[k][3]
        b.quote = (c - .01, 900, c + .01, 100)
        f.hunt()
        if b.orders:
            bought = k
            break
    assert bought and mc.rock_bottom([(x[0], x[3]) for x in bars[:bought + 1]])[0]
    assert not f.bank and len(b.orders) == 1


def test_momentum_rule_is_the_metals_rule():
    x = np.zeros(44)
    x[0], x[4], x[5], x[6], x[7] = 66, -0.001, 0.0002, 0.0001, 1
    assert nf.momentum_vote(x)[0]
    for i, v in ((0, 65), (4, 0.001), (5, -0.1), (6, -0.1), (7, -1)):
        y = x.copy(); y[i] = v
        assert not nf.momentum_vote(y)[0]


def test_floor_ceiling_vote_and_skip(tmp_path, monkeypatch):
    import floor_ceiling as fc
    lv = {"floor": 100.5, "ceiling": 110.0, "last_close": 100.0}
    monkeypatch.setattr(fc, "levels_from_bars", lambda bars: lv)
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b)
    f.round()
    assert "Floor/Ceiling Brain: AAPL: dipped to the floor" in text(f) and len(b.orders) == 1
    lv.update(floor=90.0, ceiling=100.1)
    b2 = FakeBroker(make_bars())
    g = floor(tmp_path / "x", b2)
    g.round()
    assert not b2.orders and "near the resistance ceiling" in text(g)


def test_manages_only_live_floor_positions(tmp_path):
    b = FakeBroker(make_bars())
    f = floor(tmp_path, b, climax=1)
    f.round()
    sym = b.orders[0][0]
    assert not f.manages(sym)                 # Exit Desk has not checked yet
    f.exits()
    assert f.manages(sym, 0.01, 100.0) and not f.manages(sym, 5, 100.0) and not f.manages("TSLA")
    f.now = lambda: NOON + 91
    assert not f.manages(sym)                 # Exit Desk stopped checking: main exits take over
    f.now = lambda: NOON
    f.sw["climax_mode"] = 0
    assert not f.manages(sym)


def test_stop_is_one_percent_and_old_saved_choice_is_kept(tmp_path):
    b = FakeBroker(make_bars())
    b.held["AAPL"] = {"qty": 1.0, "avg": 100.0, "price": 99.05}
    f = floor(tmp_path, b, climax=1)
    f.open["AAPL"] = {"t": NOON, "avg": None, "qty": None, "peak": 0.0, "dollars": 100.0}
    f.exits()
    assert not b.sold
    b.held["AAPL"]["price"] = 98.99
    f.exits()
    assert b.sold == ["AAPL"]
    (tmp_path / "old.json").write_text('{"switches": {"stop5": false}}')
    assert nf.NYSETradingFloor(b, lambda: [], state_path=tmp_path / "old.json").sw["stop"] is False


@pytest.mark.parametrize("gain,sold", [(0.01, True), (0.009, False), (-0.4, False)])
@pytest.mark.parametrize("mode", [1, 2])
def test_climax_captures_one_cent_or_more(tmp_path, monkeypatch, gain, sold, mode):
    import macd_climax as mc
    monkeypatch.setattr(mc, "climax_reached", lambda *a, sell_current=False: (True, "climax", 1))
    b = FakeBroker(make_bars())
    b.quote = (0, 0, 0, 0)
    b.held["AAPL"] = {"qty": 0.5, "avg": 100.0, "price": 100.0 + gain * 2}
    f = floor(tmp_path, b, climax=mode)
    f.open["AAPL"] = {"t": NOON, "avg": None, "qty": None, "peak": 0.0, "dollars": 50.0}
    b.b = [(NOON - 60 * (200 - i), 100, 100, 100.0, 1.0) for i in range(200)]
    f.exits()
    assert bool(b.sold) == sold


@pytest.mark.parametrize("bought_in,mode", [("red", 1), ("red", 2), ("green", 1)])
def test_losing_climax_waits_for_a_profitable_one(tmp_path, bought_in, mode):
    """Entry above every price until the market steps up: no sale at the losing climaxes,
    then a sale in a later green wave, at its climax and not merely when the price recovers."""
    import macd_climax as mc
    bars = [(t, h + d, l + d, c + d, v) for (t, h, l, c, v), d in zip(wave(400), [max(0, k - 230) * .05 for k in range(400)])]
    h = mc.histogram([x[3] for x in bars])
    i = next(k for k in range(100, 200) if (h[k] > 0) == (h[k - 1] > 0) == (bought_in == "green") and h[k] > h[k - 1])
    b = FakeBroker(bars)
    b.quote = (0, 0, 0, 0)
    f = floor(tmp_path, b, climax=mode)
    f.sw["stop"] = False
    b.held["AAPL"] = {"qty": 1.0, "avg": 103.0, "price": bars[i][3]}
    f.open["AAPL"] = {"t": bars[i][0], "avg": None, "qty": None, "peak": 0.0, "dollars": 103.0}
    for k in range(i + 1, len(bars)):
        f.now = lambda t=bars[k][0]: t
        b.b, b.held["AAPL"]["price"] = bars[:k + 1], bars[k][3]
        f.exits()
        if b.sold:
            break
    assert b.sold and bars[k][3] >= 103.01 and 0 < h[k] < max(h[k - 12:k])
    assert "waiting for the next one" in text(f)


# ---- stock feed: Alpaca first, yfinance second ----
def yf_frame(bars):
    import pandas as pd
    idx = pd.to_datetime([b[0] - 60 for b in bars], unit="s", utc=True).tz_convert("America/New_York")
    return pd.DataFrame({"High": [b[1] for b in bars], "Low": [b[2] for b in bars], "Close": [b[3] for b in bars],
                         "Volume": [b[4] for b in bars]}, index=idx)


def feed(monkeypatch, alpaca, yf_fn):
    """AlpacaBroker at Monday noon whose Alpaca side returns (or raises) `alpaca`."""
    pytest.importorskip("alpaca")
    monkeypatch.setattr(nf.time, "time", lambda: NOON)
    monkeypatch.setattr(nf, "_session_only", lambda b: b)
    br = nf.AlpacaBroker(None, None, yf_fn=yf_fn)

    def get(syms):
        if isinstance(alpaca, Exception):
            raise alpaca
        return {s: alpaca.get(s, []) for s in syms}
    br._alpaca_bars = get
    return br


def fresh(n=600, seed=1):
    return make_bars(n, seed=seed, start=int(NOON) - 60 * (n - 1))


def test_feed_uses_alpaca_and_fills_only_missing_from_yfinance(monkeypatch):
    asked, good, other = [], fresh(), fresh(seed=2)
    stale = [(b[0] - 3600,) + b[1:] for b in good]
    br = feed(monkeypatch, {"AAPL": good, "OLD": stale}, lambda s: asked.append(s) or {k: yf_frame(other) for k in s})
    out = br.bars(["AAPL", "MSFT", "OLD"])
    assert asked == [["MSFT", "OLD"]] and out["AAPL"] == good
    assert br.source == {"AAPL": "Alpaca", "MSFT": "yfinance", "OLD": "yfinance"}
    assert out["MSFT"][-1] == pytest.approx(other[-1]) and ml.live_features(out["MSFT"]) is not None
    br.bars(["MSFT"])
    assert len(asked) == 1          # reused, not asked again


def test_feed_survives_alpaca_error_and_yfinance_error(monkeypatch):
    br = feed(monkeypatch, RuntimeError("down"), lambda s: {k: yf_frame(fresh()) for k in s})
    assert len(br.bars(["AAPL"])["AAPL"]) == 550 and br.source["AAPL"] == "yfinance"

    def boom(s): raise RuntimeError("429")
    br = feed(monkeypatch, RuntimeError("down"), boom)
    assert br.bars(["AAPL"]) == {"AAPL": []} and br.source["AAPL"] is None


def test_slow_yfinance_does_not_hold_up_the_floor(monkeypatch):
    import threading, time as t
    gate = threading.Event()
    br = feed(monkeypatch, {}, lambda s: gate.wait(5) and {})
    monkeypatch.setattr(nf, "YF_TIMEOUT", 0.1)
    t0 = t.perf_counter()
    assert br.bars(["AAPL"]) == {"AAPL": []} and br.bars(["AAPL"]) == {"AAPL": []}
    assert t.perf_counter() - t0 < 2
    gate.set()


def test_no_alpaca_quote_never_buys_and_says_why(tmp_path):
    b = FakeBroker(make_bars())
    b.quotes = lambda syms: {}
    f = floor(tmp_path, b)
    f.round()
    assert not b.orders and "no live Alpaca bid/ask: AAPL, MSFT" in text(f)


def test_robot_blacklist_hook_reads_the_flag_not_the_tuple():
    """is_blocked() returns (bool, reason); using the tuple itself blocked every stock."""
    import ast
    from pathlib import Path
    src = next(Path(nf.__file__).parent.glob("billionaire_strategy_*_robot_v*.py")).read_text()
    start = src.index("def start_nyse_trading_floor")
    fn = next(n for n in ast.walk(ast.parse(src[start:src.index("\ndef main(", start)]))
              if isinstance(n, ast.FunctionDef) and n.name == "_blocked")

    class BL:
        def is_blocked(self, s): return (s == "MRNA", "permanent" if s == "MRNA" else "")
    ns = {"BLACKLIST": BL(), "to_yf": lambda s: s.replace(".", "-")}
    exec(compile(ast.Module([fn], []), "hook", "exec"), ns)
    assert ns["_blocked"]("AAPL") is False and ns["_blocked"]("MRNA") is True
