"""Build a local replay demo page for one video (first 72 h after publish).

Usage: python3 src/page_single.py [BVID]
Output: out/replay_demo.html (local only; contains comment text).
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import duckdb

from replay_engine import EngineConfig, Event, hash_id, run, simulate_arrivals

from paths import CRAWL, MASTER, OUT, SINGLE, WEB  # noqa: E402  (shared data folder, see paths.py)
HORIZON_S = 72 * 3600


def load(bvid: str):
    """meta tuple, comment rows, danmaku rows for one video.

    Reads the shared export data/single_video/<bvid>/ (made by prepare_single.py, user IDs already
    hashed); falls back to the full crawl when BILI_DATA_DIR is set and the export is missing.
    """
    con = duckdb.connect()
    d = SINGLE / bvid
    if (d / "meta.json").exists():
        import datetime as dt
        m = json.loads((d / "meta.json").read_text(encoding="utf-8"))
        meta = (m["title"], m["author"], dt.datetime.fromisoformat(m["published_at"]), m["duration"],
                m["category"], m["play"], m["danmaku_total"])
        comments = con.execute(f"select rpid, ctime, message, commenter from '{d / 'comments.parquet'}'").fetchall()
        danmaku = con.execute(f"select danmaku_id, ctime, content, progress_ms, sender from '{d / 'danmaku.parquet'}'").fetchall()
        return meta, comments, danmaku
    if CRAWL is None:
        raise SystemExit(f"no export at {d} and BILI_DATA_DIR is not set")
    meta = con.execute(
        f"select title, legacy_profile_author, published_at, duration_seconds, profile_category, "
        f"profile_play, profile_danmaku from '{MASTER}' where bvid = ?", [bvid]
    ).fetchone()
    cpath = next(CRAWL.glob(f"full_27912/comments_main_pass/by_bvid/*/{bvid}.parquet"))
    dpath = next(CRAWL.glob(f"pilot_4396/danmaku/by_bvid/*/{bvid}.parquet"))
    comments = con.execute(f"select rpid, ctime, message, commenter_mid from '{cpath}'").fetchall()
    danmaku = con.execute(f"select danmaku_id, ctime, content, progress_ms, sender_hash from '{dpath}'").fetchall()
    return meta, comments, danmaku


def main(bvid: str = "BV15Z4y15751"):
    meta, comments, danmaku = load(bvid)
    title, author, published_at, duration, category, play, n_dm_total = meta
    # published_at is Beijing time (UTC+8)
    import datetime as dt
    pub = int(published_at.replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())

    events = [Event("c" + str(r), "comment", int(t), 0, m or "", None, hash_id(u)) for r, t, m, u in comments]
    events += [Event("d" + str(i), "danmaku", int(t), 0, x or "", int(p) if p is not None else None, hash_id(s))
               for i, t, x, p, s in danmaku]
    events = [e for e in events if pub <= e.event_time < pub + HORIZON_S]
    n_in_horizon = len(events)
    stream = simulate_arrivals(events)

    cfg = EngineConfig(video_duration_s=int(duration or 333))
    snaps = []
    for snap, st in run(stream, pub, pub + HORIZON_S - cfg.trigger_s, cfg):
        w = st.windows.get(snap["t"] - cfg.window_s, {"comment": 0, "danmaku": 0})
        snap["win"] = [w["comment"], w["danmaku"]]
        snaps.append(snap)
    alerts = st.alerts

    payload = {
        "bvid": bvid, "title": title, "author": author, "category": category,
        "published": pub, "duration": cfg.video_duration_s, "bin": cfg.highlight_bin_s,
        "play_now": play, "danmaku_total_now": n_dm_total, "n_dm_archived": len(danmaku),
        "n_events": n_in_horizon, "n_stream": len(stream),
        "cfg": {"trigger": cfg.trigger_s, "window": cfg.window_s, "watermark": cfg.watermark_s,
                "hot": cfg.hot_threshold, "cool": cfg.cool_threshold},
        "snaps": snaps, "alerts": alerts,
    }
    html = (WEB / "template_single.html").read_text(encoding="utf-8")
    html = html.replace("/*__DATA__*/null", json.dumps(payload, ensure_ascii=False))
    OUT.mkdir(exist_ok=True)
    out = OUT / "replay_demo.html"
    out.write_text(html, encoding="utf-8")
    last = snaps[-1]
    print(f"{out}\nsnapshots={len(snaps)} events_in_72h={n_in_horizon} stream_with_dups={len(stream)}")
    print(f"final totals={last['totals']} late={last['late_dropped']} dup={last['dup_dropped']} "
          f"bad={last['bad_dropped']} alerts={len(alerts)}")
    for a in alerts[:8]:
        print(round((a['t'] - pub) / 3600, 2), "h", a["type"], a["n"])


if __name__ == "__main__":
    main(*sys.argv[1:])
