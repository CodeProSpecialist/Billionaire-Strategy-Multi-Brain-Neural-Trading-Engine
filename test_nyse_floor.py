"""Tests for the NYSE Trading Floor, its C++23 engine and its model brains.
Run: python3 -m pytest -q test_nyse_floor.py   (no Alpaca account needed)"""
import numpy as np
import pytest

import nyse_floor as nf
import stock_ml as ml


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


def floor(tmp_path, broker, buying=True, brains=(0.9, 0.9, 0.9)):
    f = nf.NYSETradingFloor(broker, lambda: ["AAPL", "MSFT"], state_path=tmp_path / "s.json")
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
    assert not b.orders and "thin market right now" in text(f) and "No live NYSE data" in text(f)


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
    g = nf.NYSETradingFloor(b, lambda: ["AAPL"], state_path=tmp_path / "s.json")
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
