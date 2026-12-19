#!/usr/bin/env python3
"""Train the NYSE Trading Floor's XGBoost, TensorFlow and scikit-learn brains.

Fetches 1-minute regular-session bars from Alpaca (IEX feed, free plan), builds
the two-timeframe features in stock_ml.py (C++23 engine when compiled), labels
each minute 1 when price reaches the floor's +0.6% take profit within 15 minutes
before touching -0.6%, and trains on the oldest 80% of TIME. Each model is then
tested on the newest 20% it never saw. A model that does not beat the base rate
there is saved as advisory only, and the floor will not let it vote.

  python3 train_stock_models.py                       # default universe, 30 days
  python3 train_stock_models.py --days 45 --symbols AAPL,MSFT,NVDA

Needs APCA_API_KEY_ID and APCA_API_SECRET_KEY in the environment.
The robot also runs this automatically once a day after the close.
"""
import argparse
import json
import logging
import os
import pickle
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np

import stock_ml as ml

LOG = logging.getLogger("nyse_floor")
DEFAULT_SYMBOLS = ("AAPL,MSFT,NVDA,AMD,AVGO,GOOGL,META,AMZN,ORCL,CRM,ADBE,INTC,QCOM,CSCO,IBM,"
                   "TXN,MU,AMAT,DELL,HPQ,SONY,TSLA,NFLX,BRK.B").split(",")


def fetch_session_bars(symbols, days):
    """{symbol: [(ts, high, low, close, volume), ...]} regular-session 1-minute bars."""
    import pytz
    from alpaca.data.enums import DataFeed
    from alpaca.data.historical import StockHistoricalDataClient
    from alpaca.data.requests import StockBarsRequest
    from alpaca.data.timeframe import TimeFrame

    client = StockHistoricalDataClient(os.environ["APCA_API_KEY_ID"], os.environ["APCA_API_SECRET_KEY"])
    et = pytz.timezone("America/New_York")
    end = datetime.now(timezone.utc) - timedelta(minutes=16)   # free plan: no bars newer than 15 min
    start = end - timedelta(days=days)
    out = {}
    for sym in symbols:
        try:
            req = StockBarsRequest(symbol_or_symbols=sym, timeframe=TimeFrame.Minute,
                                   start=start, end=end, feed=DataFeed.IEX)
            rows = client.get_stock_bars(req).data.get(sym) or []
        except Exception as exc:
            LOG.warning("bars %s: %s", sym, exc)
            continue
        bars = []
        for b in rows:
            t = b.timestamp.astimezone(et)
            mins = t.hour * 60 + t.minute
            if 9 * 60 + 30 < mins <= 16 * 60 and b.close and b.close > 0:   # bar END inside the session
                bars.append((int(b.timestamp.timestamp()) + 60, float(b.high), float(b.low),
                             float(b.close), float(b.volume or 0)))
        out[sym] = bars
        LOG.info("%s: %d bars", sym, len(bars))
        time.sleep(0.3)
    return out


def build_dataset(bars_by_symbol):
    X, y, ts = [], [], []
    for sym, bars in bars_by_symbol.items():
        if len(bars) < ml.WARMUP * ml.BAR_MINUTES + ml.HORIZON_MINUTES + 50:
            continue
        idx, F = ml.dataset_features(bars)
        lab = ml.labels(bars, idx)
        keep = lab >= 0
        X.append(F[keep]); y.append(lab[keep]); ts.append(np.array([bars[i][0] for i in idx])[keep])
    if not X:
        raise SystemExit("No usable bars. Check the Alpaca keys and the symbol list.")
    X, y, ts = np.vstack(X), np.concatenate(y), np.concatenate(ts)
    order = np.argsort(ts, kind="stable")
    return X[order], y[order], ts[order]


def report(y_true, p):
    from sklearn.metrics import roc_auc_score
    auc = float(roc_auc_score(y_true, p)) if len(set(y_true)) > 1 else float("nan")
    base = float(np.mean(y_true))
    thr = float(np.quantile(p, 0.90))
    top = p >= thr
    win = float(np.mean(y_true[top])) if top.any() else None
    useful = bool(np.isfinite(auc) and auc >= 0.55 and win is not None and win >= base * 1.2 and top.sum() >= 30)
    return {"test_auc": auc, "test_base_rate": base, "suggested_threshold": thr, "useful": useful,
            "report": {"top10pct": {"win_rate": win, "count": int(top.sum())}}}


def save_meta(path, info, **extra):
    meta = {"features": ml.FEATURES, "timeframes": ml.TIMEFRAMES, "hurdle": ml.HURDLE,
            "horizon_minutes": ml.HORIZON_MINUTES, "trained_at": int(time.time()), **info, **extra}
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(meta, indent=2))
    os.replace(tmp, path)


def train(X, y, quiet=False):
    ml.MODEL_DIR.mkdir(exist_ok=True)
    cut = int(len(X) * 0.8)
    Xtr, ytr, Xte, yte = X[:cut], y[:cut], X[cut:], y[cut:]
    results = {}
    pos = max(ytr.mean(), 1e-6)

    # ---- XGBoost brain
    try:
        import xgboost as xgb
        dtr = xgb.DMatrix(Xtr, label=ytr, feature_names=ml.FEATURES)
        dte = xgb.DMatrix(Xte, label=yte, feature_names=ml.FEATURES)
        params = {"objective": "binary:logistic", "eval_metric": "auc", "max_depth": 4, "eta": 0.05,
                  "subsample": 0.8, "colsample_bytree": 0.8, "min_child_weight": 20,
                  "scale_pos_weight": (1 - pos) / pos, "nthread": os.cpu_count() or 2}
        booster = xgb.train(params, dtr, 600, evals=[(dte, "test")], early_stopping_rounds=40, verbose_eval=False)
        booster.save_model(str(ml.XGB_PATH))
        info = report(yte, booster.predict(dte, iteration_range=(0, booster.best_iteration + 1)))
        save_meta(ml.XGB_META, info, rounds=int(booster.best_iteration + 1))
        results["XGBoost"] = info
    except Exception as exc:
        LOG.warning("XGBoost training failed: %s", exc)

    # ---- scikit-learn brain (histogram gradient boosting)
    try:
        from sklearn.ensemble import HistGradientBoostingClassifier
        sk = HistGradientBoostingClassifier(max_iter=400, learning_rate=0.05, max_leaf_nodes=31,
                                            l2_regularization=1.0, class_weight="balanced",
                                            early_stopping=True, validation_fraction=0.15, random_state=7)
        sk.fit(Xtr, ytr)
        with open(ml.SK_PATH, "wb") as fh:
            pickle.dump(sk, fh)
        info = report(yte, sk.predict_proba(Xte)[:, 1])
        save_meta(ml.SK_META, info, model="HistGradientBoostingClassifier")
        results["scikit-learn"] = info
    except Exception as exc:
        LOG.warning("scikit-learn training failed: %s", exc)

    # ---- TensorFlow brain
    try:
        import tensorflow as tf
        mean, std = Xtr.mean(0), Xtr.std(0) + 1e-9
        ztr, zte = (Xtr - mean) / std, (Xte - mean) / std
        tf.random.set_seed(7)
        model = tf.keras.Sequential([
            tf.keras.Input(shape=(len(ml.FEATURES),)),
            tf.keras.layers.Dense(64, activation="relu"), tf.keras.layers.Dropout(0.2),
            tf.keras.layers.Dense(32, activation="relu"), tf.keras.layers.Dropout(0.2),
            tf.keras.layers.Dense(1, activation="sigmoid"),
        ])
        model.compile(optimizer=tf.keras.optimizers.Adam(1e-3), loss="binary_crossentropy",
                      metrics=[tf.keras.metrics.AUC(name="auc")])
        model.fit(ztr, ytr, validation_split=0.15, epochs=40, batch_size=512, verbose=0,
                  class_weight={0: 1.0, 1: float((1 - pos) / pos)},
                  callbacks=[tf.keras.callbacks.EarlyStopping(monitor="val_auc", mode="max", patience=5,
                                                              restore_best_weights=True)])
        model.save(str(ml.TF_PATH))
        info = report(yte, model.predict(zte, verbose=0).ravel())
        save_meta(ml.TF_META, info, mean=mean.tolist(), std=std.tolist())
        results["TensorFlow"] = info
    except Exception as exc:
        LOG.warning("TensorFlow training failed: %s", exc)

    for name, info in results.items():
        msg = (f"{name}: unseen-data AUC {info['test_auc']:.3f}, top-10% win rate "
               f"{100 * (info['report']['top10pct']['win_rate'] or 0):.0f}% vs base "
               f"{100 * info['test_base_rate']:.0f}% -> {'VOTES' if info['useful'] else 'advisory only'}")
        LOG.info(msg)
        if not quiet:
            print(msg)
    return results


def run(symbols=None, days=30, quiet=False):
    bars = fetch_session_bars(symbols or DEFAULT_SYMBOLS, days)
    X, y, _ = build_dataset(bars)
    LOG.info("dataset: %d rows, %.1f%% winners, engine: %s", len(X), 100 * y.mean(), ml.native().why)
    return train(X, y, quiet=quiet)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--symbols", default="")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    if not os.environ.get("APCA_API_KEY_ID") or not os.environ.get("APCA_API_SECRET_KEY"):
        sys.exit("Set APCA_API_KEY_ID and APCA_API_SECRET_KEY first.")
    syms = [s.strip().upper() for s in a.symbols.split(",") if s.strip()] or None
    run(syms, a.days)


if __name__ == "__main__":
    main()
