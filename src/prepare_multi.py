"""Batch layer for the heat radar (comments only, music zone).

Reads the shared export in data/music_comments/ (built by prepare_music_comments.py) and writes
data/radar/, the inputs of the streaming job:
  videos.json            stream set: video metadata, uploader ids, "new" vs "late entrant", batch baseline
  stream_events.parquet  comments of the stream set inside the replay window, by event time
  train_features.parquet early features + 72 h label of every music video outside the replay period

Replay window: --start (Beijing date, default 2020-02-01) for --days days (default 29).
Videos published inside the window are "new"; videos published in the 30 days before it are
"late entrants" whose history before the window comes from this batch layer, not from the stream.
Any partner can run this: it needs only the shared data folder.

Usage: python src/prepare_multi.py [--start 2020-02-01] [--days 29]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json

import duckdb

from paths import DATA, RADAR

SRC = DATA / "music_comments"
OUT = RADAR
CST = dt.timezone(dt.timedelta(hours=8))
LOOKBACK_DAYS = 30
HORIZONS_H = [1, 2, 6]  # the predictor re-scores a video at each of these ages
LABEL_S = 72 * 3600  # label: comments in the first 72 h


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2020-02-01", help="first day of the replay window (Beijing time)")
    ap.add_argument("--days", type=int, default=29)
    a = ap.parse_args()
    t0 = int(dt.datetime.fromisoformat(a.start).replace(tzinfo=CST).timestamp())
    t1 = t0 + a.days * 86400
    lb = t0 - LOOKBACK_DAYS * 86400
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"""create table meta as select bvid, title, uploader author, category, coalesce(duration_s, 0) duration,
                    epoch(published_at)::bigint - 8 * 3600 pub, hour(published_at) pub_hour
                    from '{SRC / "videos.parquet"}'""")
    con.execute(f"create table c as select * from '{SRC / 'comments.parquet'}'")
    con.execute(f"create table feat as select * from '{SRC / 'features.parquet'}'")
    span = con.execute("select min(pub), max(pub) from meta").fetchone()
    if t0 < span[0] or t1 > span[1] + 86400:
        print(f"note: the export covers videos published {dt.datetime.fromtimestamp(span[0], CST):%Y-%m-%d} to "
              f"{dt.datetime.fromtimestamp(span[1], CST):%Y-%m-%d}; videos outside it are missing from the window")

    # ---- stream set: published in [t0 - lookback, t1) with at least one comment in the window ----
    con.execute(f"""create table sset as
        select m.*, m.pub < {t0} late, count(*) n_win
        from meta m join c using (bvid)
        where m.pub >= {lb} and m.pub < {t1} and c.ctime >= {t0} and c.ctime < {t1}
        group by all""")
    con.execute(f"""copy (
        select 'c' || rpid eid, 'comment' kind, bvid, ctime event_time, coalesce(message, '') text,
               null::bigint progress_ms, commenter sender, coalesce(root::varchar, '0') not in ('0', '') reply
        from c where bvid in (select bvid from sset) and ctime >= {t0} and ctime < {t1}
        order by event_time, eid) to '{OUT / "stream_events.parquet"}' (format parquet)""")

    # ---- training table: every music video outside the replay period (lookback + window) ----
    con.execute(f"""copy (select * from feat where pub < {lb} or pub >= {t1} order by pub)
                    to '{OUT / "train_features.parquet"}' (format parquet)""")

    # ---- uploaders: short stable ids, track record from videos that matured before the window ----
    ups = con.execute(f"""
        select s.author, min(s.pub) first_pub,
               (select median(ln(1 + f.c_72h)) from feat f where f.author = s.author and f.pub < {t0} - {LABEL_S}) prior,
               (select count(*) from feat f where f.author = s.author and f.pub < {t0} - {LABEL_S}) n_hist
        from sset s where s.author is not null group by s.author order by first_pub, s.author""").fetchall()
    uid = {name: f"u{i + 1:04d}" for i, (name, *_) in enumerate(ups)}
    uploaders = {uid[n]: {"name": n, "prior": None if p is None else round(p, 3), "n_hist": int(k)}
                 for n, _, p, k in ups}

    # ---- per-video payload; late entrants carry their pre-window history from the batch layer ----
    hcols = [f"{k}_{h}h" for h in HORIZONS_H for k in ("c", "u", "rep", "len", "last")]
    rows = con.execute(f"""
        select s.bvid, s.title, s.author, s.category, s.duration, s.pub, s.pub_hour, s.late, s.n_win,
               (select count(*) from c where c.bvid = s.bvid and c.ctime < {t0}) base_c,
               coalesce(f.author_prior, 0), coalesce(f.author_n, 0), {", ".join("f." + x for x in hcols)}
        from sset s left join feat f using (bvid) order by s.pub, s.bvid""").fetchall()
    cols = ["bvid", "title", "author", "category", "duration", "pub", "pub_hour", "late", "n_win", "base_c",
            "author_prior", "author_n"]
    videos = []
    for r in rows:
        v = dict(zip(cols, r[:len(cols)]))
        v["uid"] = uid.get(v["author"], "u0000")
        v["duration"] = int(v["duration"] or 0)
        if v["late"]:  # features at every horizon that ended before the window, from the batch layer
            hv = dict(zip(hcols, r[len(cols):]))
            v["feat"] = {str(h): {k: hv[f"{k}_{h}h"] for k in ("c", "u", "rep", "len", "last")} for h in HORIZONS_H}
        else:
            v["base_c"] = 0
        videos.append(v)
    payload = {"t0": t0, "t1": t1, "days": a.days, "lookback_days": LOOKBACK_DAYS, "horizons_h": HORIZONS_H,
               "uploaders": uploaders, "videos": videos}
    (OUT / "videos.json").write_text(json.dumps(payload, ensure_ascii=False, indent=0), encoding="utf-8")
    n_ev = con.execute(f"select count(*) from '{OUT / 'stream_events.parquet'}'").fetchone()[0]
    n_tr = con.execute(f"select count(*) from '{OUT / 'train_features.parquet'}'").fetchone()[0]
    n_late = sum(v["late"] for v in videos)
    print(f"window {a.start} + {a.days} d: {len(videos)} videos ({len(videos) - n_late} new, {n_late} late), "
          f"{len(uploaders)} uploaders, {n_ev} comments; training table {n_tr} videos; wrote {OUT}")


if __name__ == "__main__":
    main()
