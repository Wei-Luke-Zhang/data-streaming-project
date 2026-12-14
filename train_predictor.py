"""Early-hit predictor: will a video be in the top 10% by comments at 72 h?

One logistic regression (L2, Newton/IRLS in numpy) per horizon: the stream re-scores a
video at 1 h, 2 h and 6 h after publish, so its probability updates as data arrives.

Each horizon is compared with a volume-only model (log comments so far), which is the
honest baseline: early volume alone already ranks videos well. The full model adds the
shape of early engagement (replies, length, growth in the last third of the horizon,
comments per commenter, danmaku density) and the uploader's track record.

Time split: train on videos published before the replay lookback period, test on videos
published after the replay window; stream videos are in neither set. The label uses
comments only: the danmaku archive is truncated more for popular videos, so danmaku
enter only as a (biased) feature, never as the label.

Writes cache/model.json. Usage: ~/.venvs/psl-streaming/bin/python train_predictor.py
"""
from __future__ import annotations

import json
import math
from pathlib import Path

import duckdb
import numpy as np

from paths import CACHE, DATA  # noqa: E402

HERE = Path(__file__).resolve().parent
TOP_SHARE = 0.10
L2 = 1.0
N_CATS = 6
RAW = ("c", "u", "rep", "len", "last", "d")

NAMES = ["log comments so far", "log commenters so far", "reply share", "log mean comment length",
         "share in last third of horizon", "comments per commenter", "log danmaku per video minute",
         "log duration (min)", "uploader track record", "uploader has history", "evening upload (18-24 h)"]


def features(raw, meta, cats):
    """raw: counts observed up to the horizon (c, u, rep, len, last, d); meta: video attributes.
    The same function runs offline (training) and online (stream scoring)."""
    c, u = raw["c"], raw["u"]
    dur_min = max((meta.get("duration") or 0) / 60, 0.5)
    x = [math.log1p(c), math.log1p(u),
         raw["rep"] / c if c else 0.0,
         math.log1p(raw["len"] / c) if c else 0.0,
         raw["last"] / c if c else 1 / 3,
         c / u if u else 1.0,
         math.log1p(raw["d"] / dur_min),
         math.log1p(dur_min),
         meta.get("author_prior") or 0.0,
         1.0 if (meta.get("author_n") or 0) > 0 else 0.0,
         1.0 if 18 <= (meta.get("pub_hour") or 0) else 0.0]
    x += [1.0 if meta.get("category") == k else 0.0 for k in cats]
    return x


def fit(X, y, l2):
    w = np.zeros(X.shape[1])
    pen = l2 * np.r_[0, np.ones(len(w) - 1)]
    for _ in range(100):
        p = 1 / (1 + np.exp(-X @ w))
        step = np.linalg.solve((X * (p * (1 - p))[:, None]).T @ X + np.diag(pen), X.T @ (p - y) + pen * w)
        w -= step
        if np.abs(step).max() < 1e-9:
            break
    return w


def auc(score, y):
    order = np.argsort(score, kind="mergesort")
    ranks = np.empty(len(score))
    ranks[order] = np.arange(1, len(score) + 1)
    n1 = y.sum()
    return float((ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * (len(y) - n1)))


def metrics(p, y, cut):
    flag = p >= cut
    eps = 1e-12
    return {"auc": round(auc(p, y), 3), "brier": round(float(np.mean((p - y) ** 2)), 4),
            "logloss": round(float(-np.mean(y * np.log(p + eps) + (1 - y) * np.log(1 - p + eps))), 4),
            "flagged": int(flag.sum()),
            "precision": round(float(y[flag].mean()), 3) if flag.any() else None,
            "recall": round(float(flag[y == 1].mean()), 3)}


def standardize(Xtr, *others):
    mu, sd = Xtr.mean(0), Xtr.std(0)
    sd[sd == 0] = 1
    z = lambda X: np.c_[np.ones(len(X)), (X - mu) / sd]  # noqa: E731
    return mu, sd, z(Xtr), [z(X) for X in others]


def main():
    videos = json.loads((DATA / "videos.json").read_text(encoding="utf-8"))
    horizons = videos["horizons_h"]
    lookback = videos["t0"] - videos["lookback_days"] * 86400
    df = duckdb.sql(f"select * from '{DATA / 'train_features.parquet'}'").df()
    train, test = df[df.pub < lookback], df[df.pub >= videos["t1"]]
    thr = float(np.quantile(train.c_72h, 1 - TOP_SHARE))
    cats = list(train.category.value_counts().index[:N_CATS])
    names = NAMES + [f"category = {k}" for k in cats]
    ytr, yte = (train.c_72h >= thr).to_numpy(int), (test.c_72h >= thr).to_numpy(int)

    out = {"label_threshold_c72h": thr, "top_share": TOP_SHARE, "label_s": 72 * 3600, "cats": cats,
           "names": names, "n_train": int(len(train)), "n_test": int(len(test)),
           "pos_rate_train": round(float(ytr.mean()), 3), "pos_rate_test": round(float(yte.mean()), 3),
           "horizons": {}}
    for h in horizons:
        def mat(d):
            return np.array([features({k: getattr(r, f"{k}_{h}h") for k in RAW},
                                      {"duration": r.duration, "category": r.category, "pub_hour": r.pub_hour,
                                       "author_prior": 0 if r.author_prior != r.author_prior else r.author_prior,
                                       "author_n": r.author_n}, cats) for r in d.itertuples()])
        Xtr, Xte = mat(train), mat(test)
        mu, sd, Ztr, (Zte,) = standardize(Xtr, Xte)
        w = fit(Ztr, ytr, L2)
        p_tr, p_te = 1 / (1 + np.exp(-Ztr @ w)), 1 / (1 + np.exp(-Zte @ w))
        cut = float(np.quantile(p_tr, 1 - TOP_SHARE))  # flag the top 10% of training scores
        # volume-only baseline: same procedure on log comments so far
        mu0, sd0, Z0tr, (Z0te,) = standardize(Xtr[:, :1], Xte[:, :1])
        w0 = fit(Z0tr, ytr, L2)
        q_tr, q_te = 1 / (1 + np.exp(-Z0tr @ w0)), 1 / (1 + np.exp(-Z0te @ w0))
        cut0 = float(np.quantile(q_tr, 1 - TOP_SHARE))
        # equal-size comparison: precision of each model's top k test videos, k = true positives
        k = int(yte.sum())
        topk = lambda s: round(float(yte[np.argsort(-s, kind="mergesort")[:k]].mean()), 3)  # noqa: E731
        # calibration on the test set, by decile of predicted probability
        bins = np.quantile(p_te, np.linspace(0, 1, 11))
        idx = np.clip(np.searchsorted(bins, p_te, side="right") - 1, 0, 9)
        calib = [[round(float(p_te[idx == b].mean()), 3), round(float(yte[idx == b].mean()), 3), int((idx == b).sum())]
                 for b in range(10) if (idx == b).any()]
        out["horizons"][str(h)] = {
            "h": h, "mu": mu.tolist(), "sd": sd.tolist(), "w": w.tolist(), "cut": cut,
            "coef": [{"name": "intercept", "b": round(float(w[0]), 3)}] +
                    [{"name": n, "b": round(float(b), 3)} for n, b in zip(names, w[1:])],
            "test": metrics(p_te, yte, cut), "test_volume_only": metrics(q_te, yte, cut0),
            "train_auc": round(auc(p_tr, ytr), 3), "topk_precision": topk(p_te), "topk_precision_volume_only": topk(q_te),
            "topk": k, "calibration": calib}
    CACHE.mkdir(exist_ok=True)
    (CACHE / "model.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"train {out['n_train']} (pos {out['pos_rate_train']}), test {out['n_test']} (pos {out['pos_rate_test']}), "
          f"label c72 >= {thr:.0f}")
    for h, m in out["horizons"].items():
        t, t0 = m["test"], m["test_volume_only"]
        print(f"{h}h  full: AUC {t['auc']} Brier {t['brier']} logloss {t['logloss']} P {t['precision']} R {t['recall']} "
              f"top{m['topk']} P {m['topk_precision']} | volume-only: AUC {t0['auc']} Brier {t0['brier']} "
              f"logloss {t0['logloss']} P {t0['precision']} R {t0['recall']} top{m['topk']} P {m['topk_precision_volume_only']}")
    for c in out["horizons"]["2"]["coef"]:
        print(f"   2h {c['b']:+.3f}  {c['name']}")


def score(hmodel, raw, meta, cats):
    x = (np.array(features(raw, meta, cats)) - hmodel["mu"]) / hmodel["sd"]
    return float(1 / (1 + math.exp(-(hmodel["w"][0] + x @ np.array(hmodel["w"][1:])))))


if __name__ == "__main__":
    main()
