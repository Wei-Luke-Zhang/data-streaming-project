"""Batch layer for the multi-video radar.

Reads the coauthored crawl (BILI_DATA_DIR, see .env.example) and writes the shared input files to the data folder (paths.DATA):
  videos.json          stream set: metadata + "new" vs "late entrant" + batch baseline
  stream_events.parquet comments and danmaku of the stream set inside the replay window
  train_features.parquet early features + 72 h label for every other video (predictor training)

Replay window: 14 days from 2020-02-07 00:00 (Beijing). Videos published inside the window
are "new"; videos published in the 30 days before it are "late entrants" whose history
before the window comes from this batch layer (baseline), not from the stream.

Usage: ~/.venvs/psl-streaming/bin/python prepare_multi.py
"""
from __future__ import annotations

import datetime as dt
import json
import subprocess
from pathlib import Path

import duckdb

from paths import CRAWL, MASTER  # full crawl from BILI_DATA_DIR in .env
from paths import DATA as CACHE  # outputs are the shared inputs in ../data
from replay_engine import hash_id

HERE = Path(__file__).resolve().parent

CST = dt.timezone(dt.timedelta(hours=8))
T0 = int(dt.datetime(2020, 2, 7, tzinfo=CST).timestamp())
DAYS = 14
T1 = T0 + DAYS * 86400
LOOKBACK_DAYS = 30
MIN_WINDOW_EVENTS = 20  # a video must have at least this many events in the window to be streamed
HORIZONS_H = [1, 2, 6]  # the predictor re-scores a video at each of these ages
LABEL_S = 72 * 3600  # label: comments in the first 72 h


def index(sub: str) -> dict[str, str]:
    out = subprocess.run(["find", str(CRAWL / sub), "-name", "*.parquet"], capture_output=True, text=True, check=True)
    return {Path(p).stem: p for p in out.stdout.splitlines()}


def main():
    CACHE.mkdir(exist_ok=True)
    cpaths, dpaths = index("full_27912/comments_main_pass/by_bvid"), index("pilot_4396/danmaku/by_bvid")
    both = sorted(set(cpaths) & set(dpaths))
    con = duckdb.connect()
    con.create_function("hid", hash_id, ["VARCHAR"], "VARCHAR")
    con.execute(f"""create table meta as
        select bvid, arg_max(title, profile_play) title, arg_max(legacy_profile_author, profile_play) author,
               min(published_at) published_at, arg_max(duration_seconds, profile_play) duration,
               arg_max(profile_category, profile_play) category
        from '{MASTER}' where bvid in (select unnest(?)) group by 1""", [both])
    con.execute("alter table meta add column pub bigint")
    con.execute("update meta set pub = epoch(published_at)::bigint - 8*3600")
    have = [r[0] for r in con.execute("select bvid from meta").fetchall()]
    print(f"videos with comments + danmaku + metadata: {len(have)}")

    rx = r"(BV[0-9A-Za-z]+)\.parquet"
    con.execute(f"""create table c as select regexp_extract(filename, '{rx}', 1) bvid, rpid::varchar id,
        ctime::bigint ctime, message text, commenter_mid::varchar uid, null::bigint progress_ms,
        coalesce(root::varchar, '0') not in ('0', '') reply
        from read_parquet(?, filename=true, union_by_name=true)""", [[cpaths[b] for b in have]])
    con.execute(f"""create table d as select regexp_extract(filename, '{rx}', 1) bvid, danmaku_id::varchar id,
        ctime::bigint ctime, content text, sender_hash::varchar uid, progress_ms::bigint progress_ms,
        false reply
        from read_parquet(?, filename=true, union_by_name=true)""", [[dpaths[b] for b in have]])
    print("reply share", round(con.execute("select avg(reply::int) from c").fetchone()[0], 3))
    print("comments", con.execute("select count(*) from c").fetchone()[0],
          "danmaku", con.execute("select count(*) from d").fetchone()[0])

    # ---- stream set -------------------------------------------------------------
    con.execute(f"""create table win as
        select m.bvid, m.pub, m.pub < {T0} late,
               (select count(*) from c where c.bvid = m.bvid and c.ctime >= {T0} and c.ctime < {T1}) +
               (select count(*) from d where d.bvid = m.bvid and d.ctime >= {T0} and d.ctime < {T1}) n_win
        from meta m where m.pub >= {T0 - LOOKBACK_DAYS * 86400} and m.pub < {T1}""")
    con.execute(f"create table sset as select * from win where n_win >= {MIN_WINDOW_EVENTS}")
    n_new, n_late = con.execute("select count(*) filter (not late), count(*) filter (late) from sset").fetchone()
    print(f"stream set: {n_new} new + {n_late} late entrants (>= {MIN_WINDOW_EVENTS} events in window)")

    con.execute(f"""copy (
        select 'c' || id eid, 'comment' kind, bvid, ctime event_time, coalesce(text, '') text, progress_ms, hid(uid) sender, reply
        from c where bvid in (select bvid from sset) and ctime >= {T0} and ctime < {T1}
        union all
        select 'd' || id, 'danmaku', bvid, ctime, coalesce(text, ''), progress_ms, hid(uid), reply
        from d where bvid in (select bvid from sset) and ctime >= {T0} and ctime < {T1}
        order by event_time) to '{CACHE / "stream_events.parquet"}' (format parquet)""")

    # ---- early features at each horizon (training, and batch features of late entrants) ----
    # Everything here is observable at publish + H hours, so the stream can compute it too.
    parts = []
    for h in HORIZONS_H:
        e = f"m.pub + {h * 3600}"
        last = f"m.pub + {h * 3600 * 2 // 3}"
        parts.append(f"""
          count(c.ctime) filter (where c.ctime < {e}) c_{h}h,
          count(distinct c.uid) filter (where c.ctime < {e}) u_{h}h,
          count(c.ctime) filter (where c.ctime < {e} and c.reply) rep_{h}h,
          coalesce(sum(length(c.text)) filter (where c.ctime < {e}), 0) len_{h}h,
          count(c.ctime) filter (where c.ctime >= {last} and c.ctime < {e}) last_{h}h""")
    dparts = ",".join(f"count(d.ctime) filter (where d.ctime < m.pub + {h * 3600}) d_{h}h" for h in HORIZONS_H)
    con.execute(f"""create table feat as
        with cf as (select m.bvid, {",".join(parts)},
                      count(c.ctime) filter (where c.ctime < m.pub + {LABEL_S}) c_72h
                    from meta m left join c on c.bvid = m.bvid group by all),
             df as (select m.bvid, {dparts} from meta m left join d on d.bvid = m.bvid group by all)
        select m.bvid, m.pub, m.author, m.category, coalesce(m.duration, 0) duration,
               hour(m.published_at) pub_hour, cf.*, df.* exclude (bvid)
        from meta m join cf using (bvid) join df using (bvid)""")
    # uploader track record: median log comments at 72 h of the same uploader's earlier,
    # already matured videos (known at prediction time; from the batch layer)
    con.execute(f"""create table prior as
        select a.bvid, median(ln(1 + b.c_72h)) author_prior, count(b.bvid) author_n
        from feat a left join feat b on b.author = a.author and b.pub < a.pub - {LABEL_S}
        group by a.bvid""")
    con.execute("create table feat2 as select * from feat join prior using (bvid)")
    con.execute(f"""copy (select * from feat2 where bvid not in (select bvid from sset)
                 and (pub < {T0 - LOOKBACK_DAYS * 86400} or pub >= {T1}))
                 to '{CACHE / "train_features.parquet"}' (format parquet)""")

    # ---- batch baseline for late entrants -----------------------------------------
    fcols = [r[0] for r in con.execute("describe feat2").fetchall()]
    hcols = [c for c in fcols if c.endswith("h") and c[:1] in "culrd" and c != "pub_hour"]
    rows = con.execute(f"""
        select s.bvid, s.late, s.n_win, m.title, m.author, m.pub, m.duration, m.category,
          (select count(*) from c where c.bvid = s.bvid and c.ctime < {T0}) base_c,
          (select count(*) from d where d.bvid = s.bvid and d.ctime < {T0}) base_d,
          f.pub_hour, coalesce(f.author_prior, 0), f.author_n, {", ".join("f." + c for c in hcols)}
        from sset s join meta m using (bvid) join feat2 f using (bvid) order by m.pub""").fetchall()
    cols = ["bvid", "late", "n_win", "title", "author", "pub", "duration", "category", "base_c", "base_d",
            "pub_hour", "author_prior", "author_n"]
    videos = []
    for r in rows:
        v = dict(zip(cols, r[:len(cols)]))
        v["duration"] = int(v["duration"] or 0)
        if v["late"]:  # history before the window: features at every horizon, from the batch layer
            hv = dict(zip(hcols, r[len(cols):]))
            v["feat"] = {str(h): {k: hv[f"{k}_{h}h"] for k in ("c", "u", "rep", "len", "last", "d")}
                         for h in HORIZONS_H}
        else:  # new videos: everything comes from the stream
            v["base_c"] = v["base_d"] = 0
        videos.append(v)
    payload = {"t0": T0, "t1": T1, "days": DAYS, "lookback_days": LOOKBACK_DAYS, "horizons_h": HORIZONS_H,
               "videos": videos}
    (CACHE / "videos.json").write_text(json.dumps(payload, ensure_ascii=False, indent=0), encoding="utf-8")
    n_ev = con.execute(f"select count(*) from '{CACHE / 'stream_events.parquet'}'").fetchone()[0]
    n_tr = con.execute(f"select count(*) from '{CACHE / 'train_features.parquet'}'").fetchone()[0]
    print(f"stream events: {n_ev}; training videos: {n_tr}; wrote {CACHE}")


if __name__ == "__main__":
    main()
