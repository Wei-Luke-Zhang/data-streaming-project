"""Build the public static page (GitHub Pages) from a recorded Spark run.

  RECORD=$PWD/out/recordings/spark_run.json ./run_single.sh 600   # record one real run
  python3 src/build_pages.py                                 # -> docs/single.html

The page plays the recorded Spark frames in order, with play/pause, slider and speed.
Comment and danmaku text is removed (ticker shows only type and time) and the
uploader name is left out; only counts, charts and keywords remain.
"""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

from page_single import HORIZON_S, load
from paths import RECORDINGS, ROOT, WEB
from replay_engine import EngineConfig

HERE = Path(__file__).resolve().parent
KEEP = ["t", "batch_id", "batch_ok", "totals", "prev_totals", "uniq_senders", "last_hour", "growth", "hot",
        "n_alerts", "alerts", "keywords", "ticker", "highlight", "series", "watermark", "late_dropped",
        "dup_dropped", "bad_dropped", "input_rps", "state_rows"]


def main(rec_path: str = str(RECORDINGS / "spark_run.json")):
    frames = json.loads(Path(rec_path).read_text(encoding="utf-8"))
    bvid = frames[-1]["bvid"]
    meta, comments, danmaku = load(bvid)
    title, _author, published_at, duration, category, _play, n_dm_total = meta
    pub = int(published_at.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
    n_events = sum(pub <= int(r[1]) < pub + HORIZON_S for r in comments) + \
        sum(pub <= int(r[1]) < pub + HORIZON_S for r in danmaku)

    clean = []
    for f in frames:
        g = {k: f[k] for k in KEEP}
        g["ticker"] = [{"et": e["et"], "k": e["k"]} for e in f["ticker"]]  # no text
        clean.append(g)

    cfg = EngineConfig(video_duration_s=int(duration or 333))
    payload = {
        "bvid": bvid, "title": title, "author": None, "category": category, "published": pub,
        "duration": cfg.video_duration_s, "bin": cfg.highlight_bin_s,
        "danmaku_total_now": n_dm_total, "n_dm_archived": len(danmaku), "n_events": n_events,
        "cfg": {"trigger": cfg.trigger_s, "window": cfg.window_s, "watermark": cfg.watermark_s,
                "hot": cfg.hot_threshold, "cool": cfg.cool_threshold},
        "masked": True, "snaps": [], "alerts": [], "rec": clean,
    }
    html = (WEB / "template_single.html").read_text(encoding="utf-8")
    html = html.replace("/*__DATA__*/null", json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
    out = ROOT / "docs" / "single.html"
    out.parent.mkdir(exist_ok=True)
    out.write_text(html, encoding="utf-8")
    (out.parent / ".nojekyll").write_text("")
    last = clean[-1]
    print(f"{out}  {out.stat().st_size / 1e6:.2f} MB  frames={len(clean)}")
    print(f"final totals={last['totals']} late={last['late_dropped']} dup={last['dup_dropped']} "
          f"bad={last['bad_dropped']} alerts={last['n_alerts']}")


if __name__ == "__main__":
    main(*sys.argv[1:])
