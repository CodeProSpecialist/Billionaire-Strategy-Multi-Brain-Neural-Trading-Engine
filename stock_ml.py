"""Shared candle features, labels and model loading for the NYSE Trading Floor.

train_stock_models.py trains the XGBoost, TensorFlow and scikit-learn brains on
historical 1-minute stock bars; nyse_floor.py scores live setups with the same
features. Keep both on this one module so the models always see the features
they were trained on.

Feature math runs in the C++23 engine (cpp/stock_engine.cpp, built by
build_cpp.sh) when it is compiled, and in the numpy reference below otherwise.
test_nyse_floor.py checks that both give the same numbers.
"""
import ctypes
import json
import logging
import os
import pickle
import subprocess
from pathlib import Path

os.environ.setdefault("TF_CPP_MIN_LOG_LEVEL", "2")
import numpy as np

LOG = logging.getLogger("nyse_floor")
HERE = Path(__file__).resolve().parent
MODEL_DIR = HERE / "nyse_models"
XGB_PATH, XGB_META = MODEL_DIR / "stock_xgb.json", MODEL_DIR / "stock_xgb_meta.json"
TF_PATH, TF_META = MODEL_DIR / "stock_tf.keras", MODEL_DIR / "stock_tf_meta.json"
SK_PATH, SK_META = MODEL_DIR / "stock_sklearn.pkl", MODEL_DIR / "stock_sklearn_meta.json"
META_PATHS = (XGB_META, TF_META, SK_META)

WARMUP = 60                 # bars needed before the first usable feature row
BAR_MINUTES = 5             # second timeframe built from 1-minute bars
LIVE_MINUTES = (WARMUP + 40) * BAR_MINUTES
HORIZON_MINUTES = 15        # profit must come within the floor's 15-minute time cut
HURDLE = 0.006              # +0.6%: the floor's take-profit

BASE_FEATURES = [
    "rsi", "rsi_d1", "rsi_d3", "macd_n", "hist_n", "hist_d1_n", "hist_d2_n", "ce",
    "ret1", "ret3", "ret5", "ret15", "ret30", "atr_n", "dist_ema20", "dist_ema50",
    "range_n", "vol_ratio", "vol_ratio5", "up_bars10", "hour_sin", "hour_cos",
]
TIMEFRAMES = [1, 5]
FEATURES = ["m1_" + f for f in BASE_FEATURES] + ["m5_" + f for f in BASE_FEATURES]


# ---------------------------------------------------------------- C++23 engine
class _Native:
    def __init__(self):
        self.lib, self.why = None, "not loaded"
        so = HERE / "cpp" / "build" / "libstock_engine.so"
        if os.environ.get("NYSE_FLOOR_NO_NATIVE") == "1":
            self.why = "disabled by NYSE_FLOOR_NO_NATIVE=1"
            return
        try:
            if (HERE / "build_cpp.sh").exists():
                subprocess.run(["bash", str(HERE / "build_cpp.sh")], check=True, timeout=180,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        except Exception as exc:
            self.why = f"C++23 build failed ({exc}); using numpy"
        if not so.exists():
            return
        try:
            lib = ctypes.CDLL(str(so))
            P = ctypes.POINTER(ctypes.c_double)
            lib.se_features.argtypes = [P, P, P, P, P, ctypes.c_int, P, ctypes.c_int]
            lib.se_features.restype = ctypes.c_int
            lib.se_flow.argtypes = [P, P, ctypes.c_int, P]
            lib.se_flow.restype = ctypes.c_int
            lib.se_error.restype = ctypes.c_char_p
            if lib.se_feature_count() != len(BASE_FEATURES) or lib.se_warmup() != WARMUP:
                raise RuntimeError("native engine feature layout differs from stock_ml.py")
            self.lib, self.why = lib, "C++23 engine loaded"
        except Exception as exc:
            self.lib, self.why = None, f"C++23 engine not usable ({exc}); using numpy"

    @staticmethod
    def _p(a):
        return a.ctypes.data_as(ctypes.POINTER(ctypes.c_double))

    def base_matrix(self, bars):
        cols = [np.ascontiguousarray([b[k] for b in bars], dtype=np.float64) for k in range(5)]
        n = len(bars)
        rows = max(n - WARMUP, 0)
        out = np.zeros(max(rows, 1) * len(BASE_FEATURES), dtype=np.float64)
        got = self.lib.se_features(*(self._p(c) for c in cols), n, self._p(out), max(rows, 1))
        if got < 0:
            raise ValueError(self.lib.se_error().decode())
        return np.arange(WARMUP, WARMUP + got), out[:got * len(BASE_FEATURES)].reshape(got, len(BASE_FEATURES))

    def flow(self, prices, sizes):
        p = np.ascontiguousarray(prices, dtype=np.float64)
        s = np.ascontiguousarray(sizes, dtype=np.float64)
        out = np.zeros(2)
        if self.lib.se_flow(self._p(p), self._p(s), len(p), self._p(out)) < 0:
            raise ValueError(self.lib.se_error().decode())
        return float(out[0]), int(out[1])


_NATIVE = None


def native():
    global _NATIVE
    if _NATIVE is None:
        _NATIVE = _Native()
    return _NATIVE


# ------------------------------------------------------------ numpy reference
def _ema(x, n):
    a, out = 2 / (n + 1), np.empty_like(x)
    out[0] = x[0]
    for i in range(1, len(x)):
        out[i] = out[i - 1] + a * (x[i] - out[i - 1])
    return out


def _rsi(c, n=14):
    out = np.full(len(c), np.nan)
    if len(c) <= n:
        return out
    d = np.diff(c)
    up, dn = np.maximum(d, 0), np.maximum(-d, 0)
    ag, al = up[:n].mean(), dn[:n].mean()
    out[n] = 100 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(n + 1, len(c)):
        ag = (ag * (n - 1) + up[i - 1]) / n
        al = (al * (n - 1) + dn[i - 1]) / n
        out[i] = 100 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def _atr(h, l, c, n=14):
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    out = np.empty_like(c)
    out[:n] = tr[:n].mean()
    for i in range(n, len(c)):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out


def _chandelier(h, l, c, n=22, mult=3.0):
    atr = _atr(h, l, c, n)
    d = np.zeros(len(c))
    ls = ss = None
    direction = 0
    for i in range(n, len(c)):
        nls = h[i - n + 1:i + 1].max() - mult * atr[i]
        nss = l[i - n + 1:i + 1].min() + mult * atr[i]
        if ls is not None and c[i - 1] > ls:
            nls = max(nls, ls)
        if ss is not None and c[i - 1] < ss:
            nss = min(nss, ss)
        if ss is not None and c[i] > ss:
            direction = 1
        elif ls is not None and c[i] < ls:
            direction = -1
        ls, ss = nls, nss
        d[i] = direction
    return d


def _base_matrix_numpy(bars):
    if len(bars) <= WARMUP:
        return np.array([], dtype=int), np.empty((0, len(BASE_FEATURES)))
    ts = np.array([b[0] for b in bars], dtype=float)
    h, l, c, v = (np.array([b[k] for b in bars], dtype=float) for k in (1, 2, 3, 4))
    macd = _ema(c, 12) - _ema(c, 26)
    hist = macd - _ema(macd, 9)
    rsi, atr, ce = _rsi(c), _atr(h, l, c), _chandelier(h, l, c)
    e20, e50 = _ema(c, 20), _ema(c, 50)
    vavg20 = np.convolve(v, np.ones(20) / 20, mode="full")[:len(v)]
    vavg5 = np.convolve(v, np.ones(5) / 5, mode="full")[:len(v)]
    up = np.r_[0, (np.diff(c) > 0).astype(float)]
    up10 = np.convolve(up, np.ones(10), mode="full")[:len(up)]
    hours = (ts % 86400) / 3600.0
    idx = np.arange(WARMUP, len(bars))
    rows = []
    for i in idx:
        p = c[i]
        rows.append([
            rsi[i], rsi[i] - rsi[i - 1], rsi[i] - rsi[i - 3],
            macd[i] / p, hist[i] / p, (hist[i] - hist[i - 1]) / p, (hist[i - 1] - hist[i - 2]) / p, ce[i],
            c[i] / c[i - 1] - 1, c[i] / c[i - 3] - 1, c[i] / c[i - 5] - 1, c[i] / c[i - 15] - 1, c[i] / c[i - 30] - 1,
            atr[i] / p, p / e20[i] - 1, p / e50[i] - 1, (h[i] - l[i]) / p,
            v[i] / vavg20[i] if vavg20[i] > 0 else 0.0, vavg5[i] / vavg20[i] if vavg20[i] > 0 else 0.0,
            up10[i], np.sin(2 * np.pi * hours[i] / 24), np.cos(2 * np.pi * hours[i] / 24),
        ])
    return idx, np.nan_to_num(np.array(rows, dtype=float), nan=0.0, posinf=0.0, neginf=0.0)


def _flow_numpy(prices, sizes):
    buy = total = 0.0
    side = prints = 0
    for i, (p, s) in enumerate(zip(prices, sizes)):
        if not (np.isfinite(p) and np.isfinite(s)) or p <= 0 or s <= 0:
            continue
        if i and p > prices[i - 1]:
            side = 1
        elif i and p < prices[i - 1]:
            side = -1
        total += s
        buy += s if side > 0 else 0
        prints += 1
    return (buy / total if total > 0 else 0.0), prints


def base_matrix(bars):
    """Feature rows for every (ts, high, low, close, volume) bar from WARMUP on."""
    eng = native()
    if eng.lib is not None:
        return eng.base_matrix(bars)
    return _base_matrix_numpy(bars)


def flow_share(prices, sizes):
    """(share of traded volume that was buying by the tick rule, number of prints)."""
    eng = native()
    if eng.lib is not None:
        return eng.flow(prices, sizes)
    return _flow_numpy(list(prices), list(sizes))


# ------------------------------------------------------------- bars & labels
def aggregate(bars, minutes=BAR_MINUTES, anchor=0):
    """Combine 1-minute bars into complete `minutes` bars stamped with their end time."""
    if minutes <= 1 or not bars:
        return list(bars)
    span, out, cur, key = minutes * 60, [], None, None
    for ts, h, l, c, v in bars:
        k = (int(ts) - anchor - 1) // span
        if k != key:
            if cur is not None:
                out.append(cur)
            key, cur = k, [(k + 1) * span + anchor, h, l, c, v]
        else:
            cur[1], cur[2], cur[3], cur[4] = max(cur[1], h), min(cur[2], l), c, cur[4] + v
    if cur is not None and cur[0] <= bars[-1][0]:
        out.append(cur)
    return [tuple(b) for b in out]


def dataset_features(bars_1m):
    """Two-timeframe rows for every 1-minute bar that has both histories."""
    i1, X1 = base_matrix(bars_1m)
    if not len(i1):
        return i1, np.empty((0, len(FEATURES)))
    by_end = {}
    for k in range(BAR_MINUTES):
        agg = aggregate(bars_1m, anchor=k * 60)
        i5, X5 = base_matrix(agg)
        for j, row in zip(i5, X5):
            by_end[agg[j][0]] = row
    keep, rows = [], []
    for i, r1 in zip(i1, X1):
        r5 = by_end.get(bars_1m[i][0])
        if r5 is not None:
            keep.append(i)
            rows.append(np.concatenate([r1, r5]))
    return np.array(keep, dtype=int), (np.vstack(rows) if rows else np.empty((0, len(FEATURES))))


def live_features(bars_1m):
    """Score input for the newest 1-minute bar, built exactly like a training row."""
    if not bars_1m:
        return None
    i1, X1 = base_matrix(bars_1m)
    anchor = int(bars_1m[-1][0]) % (BAR_MINUTES * 60)
    agg = aggregate(bars_1m, anchor=anchor)
    i5, X5 = base_matrix(agg)
    if not len(i1) or not len(i5) or i1[-1] != len(bars_1m) - 1 or agg[i5[-1]][0] != bars_1m[-1][0]:
        return None
    return np.concatenate([X1[-1], X5[-1]])


def labels(bars, idx, hurdle=HURDLE, horizon=HORIZON_MINUTES):
    """1 if a high in the next `horizon` bars reaches close*(1+hurdle) before a low
    breaks the floor's stop (close*(1-hurdle)); 0 otherwise; -1 with no future."""
    h = np.array([b[1] for b in bars]); l = np.array([b[2] for b in bars]); c = np.array([b[3] for b in bars])
    ts = np.array([b[0] for b in bars])
    y = np.full(len(idx), -1)
    for k, i in enumerate(idx):
        if i + horizon >= len(bars) or ts[i + horizon] - ts[i] > horizon * 60 * 2:
            continue                                   # no clean future (gap / session end)
        tp, sl, out = c[i] * (1 + hurdle), c[i] * (1 - hurdle), 0
        for j in range(i + 1, i + 1 + horizon):
            if l[j] <= sl:
                break
            if h[j] >= tp:
                out = 1
                break
        y[k] = out
    return y


# --------------------------------------------------------------------- brains
class _Brain:
    keys = (None, None)   # module-level path names, looked up at load time

    def __init__(self):
        self.path, self.meta_path = (globals()[k] for k in self.keys)
        self.model, self.meta = None, {}
        if Path(self.path).exists() and Path(self.meta_path).exists():
            self.meta = json.loads(Path(self.meta_path).read_text())
            if self.meta.get("features") != FEATURES or self.meta.get("timeframes") != TIMEFRAMES:
                raise RuntimeError(f"{self.path.name} was trained on different features; retrain it")
            self.model = self._load()

    @property
    def ready(self):
        return self.model is not None


class XGBBrain(_Brain):
    keys = ("XGB_PATH", "XGB_META")

    def _load(self):
        import xgboost as xgb
        b = xgb.Booster()
        b.load_model(str(self.path))
        return b

    def score(self, x):
        import xgboost as xgb
        return float(self.model.predict(xgb.DMatrix(np.asarray([x]), feature_names=FEATURES))[0])


class TFBrain(_Brain):
    keys = ("TF_PATH", "TF_META")

    def _load(self):
        import tensorflow as tf
        self.mean, self.std = np.array(self.meta["mean"]), np.array(self.meta["std"])
        return tf.keras.models.load_model(str(self.path), compile=False)

    def score(self, x):
        z = (np.asarray([x], dtype=float) - self.mean) / self.std
        return float(np.asarray(self.model(z, training=False)).ravel()[0])


class SKBrain(_Brain):
    keys = ("SK_PATH", "SK_META")

    def _load(self):
        with open(self.path, "rb") as fh:
            return pickle.load(fh)  # our own file, written by train_stock_models.py

    def score(self, x):
        return float(self.model.predict_proba(np.asarray([x]))[0, 1])
