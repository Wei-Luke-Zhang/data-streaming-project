"""Comments-only music data: raw comments for the replay window plus early features for every music video.

  python3 src/prepare_music_comments.py   # needs BILI_DATA_DIR (the full crawl)

Writes to data/music_comments/:
  videos.parquet     music-zone videos published 2020-01-01 to 2020-03-31 (Beijing time) that have comments
  comments.parquet   every crawled comment of those videos, de-identified
  features.parquet   one row per music-zone video with comments (all years): early features at 1/2/6 h
                     and the 72 h comment count, for training the hit predictor
  README.md          data notes

De-identification: commenter names, sex and IP location are dropped; commenter IDs become a keyed hash
whose random key is discarded after the export.
"""
from __future__ import annotations

import os
import secrets
import subprocess
from pathlib import Path

import duckdb

from paths import CRAWL, DATA, MASTER
from prepare_music import MUSIC

OUT = DATA / "music_comments"
WINDOW = ("2020-01-01", "2020-04-01")  # published_at is Beijing time
HORIZONS_H = [1, 2, 6]
LABEL_S = 72 * 3600


def index(sub: str) -> dict[str, str]:
    out = subprocess.run(["find", str(CRAWL / sub), "-name", "*.parquet"], capture_output=True, text=True, check=True)
    return {Path(p).stem: p for p in out.stdout.splitlines()}


def main():
    if CRAWL is None:
        raise SystemExit("BILI_DATA_DIR is not set; only the data owner can run this")
    if (OUT / "features.parquet").exists():
        raise SystemExit(f"{OUT} already exists; delete it first to re-export")
    cpaths = index("full_27912/comments_main_pass/by_bvid")
    con = duckdb.connect()
    marks = ",".join("?" * len(MUSIC))
    con.execute(f"""create table meta as
        select bvid, any_value(aid) aid, arg_max(title, profile_play) title,
               arg_max(legacy_profile_author, profile_play) uploader, min(published_at) published_at,
               arg_max(duration_seconds, profile_play) duration_s, arg_max(profile_category, profile_play) category,
               max(stats_view) views, max(stats_reply) replies_total, max(stats_like) likes,
               max(stats_favorite) favorites, max(stats_coin) coins, max(stats_share) shares
        from '{MASTER}' where profile_category in ({marks}) and bvid is not null group by bvid""", MUSIC)
    have = [b for (b,) in con.execute("select bvid from meta").fetchall() if b in cpaths]
    rx = r"(BV[0-9A-Za-z]+)\.parquet"
    con.execute(f"""create table c as
        select regexp_extract(filename, '{rx}', 1) bvid, rpid, root, parent, ctime::bigint ctime, "like", rcount,
               message, commenter_mid::varchar uid, commenter_level,
               coalesce(root::varchar, '0') not in ('0', '') reply
        from read_parquet(?, filename = true, union_by_name = true)""", [[cpaths[b] for b in have]])
    con.execute("create table vids as select distinct bvid from c")
    con.execute("alter table meta add column pub bigint")
    con.execute("update meta set pub = epoch(published_at)::bigint - 8 * 3600")
    print("music videos with comments:", con.execute("select count(*) from vids").fetchone()[0],
          "comments:", con.execute("select count(*) from c").fetchone()[0])

    # early features: everything is observable at publish + H hours, so the stream can compute it too
    parts = []
    for h in HORIZONS_H:
        e, last = f"m.pub + {h * 3600}", f"m.pub + {h * 3600 * 2 // 3}"
        parts.append(f"""
          count(c.ctime) filter (where c.ctime < {e}) c_{h}h,
          count(distinct c.uid) filter (where c.ctime < {e}) u_{h}h,
          count(c.ctime) filter (where c.ctime < {e} and c.reply) rep_{h}h,
          coalesce(sum(length(c.message)) filter (where c.ctime < {e}), 0) len_{h}h,
          count(c.ctime) filter (where c.ctime >= {last} and c.ctime < {e}) last_{h}h""")
    con.execute(f"""create table feat as
        select m.bvid, m.pub, m.uploader author, m.category, coalesce(m.duration_s, 0) duration,
               hour(m.published_at) pub_hour, {",".join(parts)},
               count(c.ctime) filter (where c.ctime < m.pub + {LABEL_S}) c_72h
        from meta m join vids using (bvid) left join c on c.bvid = m.bvid group by all""")
    # uploader track record: median log 72 h comments of the uploader's earlier, already matured videos
    con.execute(f"""create table prior as
        select a.bvid, median(ln(1 + b.c_72h)) author_prior, count(b.bvid) author_n
        from feat a left join feat b on b.author = a.author and b.pub < a.pub - {LABEL_S} group by a.bvid""")

    key = secrets.token_hex(16)
    OUT.mkdir(parents=True, exist_ok=True)
    con.execute(f"copy (select * from feat join prior using (bvid) order by pub) "
                f"to '{OUT / 'features.parquet'}' (format parquet)")
    con.execute(f"""create table win as select bvid from meta join vids using (bvid)
                    where published_at >= '{WINDOW[0]}' and published_at < '{WINDOW[1]}'""")
    con.execute(f"""copy (select m.* exclude (pub) from meta m join win using (bvid) order by published_at)
                    to '{OUT / 'videos.parquet'}' (format parquet)""")
    con.execute(f"""copy (
        select bvid, rpid, root, parent, ctime, "like", rcount, message,
               substr(sha256(? || coalesce(uid, '')), 1, 12) commenter, commenter_level
        from c join win using (bvid) order by ctime, bvid
    ) to '{OUT / 'comments.parquet'}' (format parquet)""", [key])

    n = {t: con.execute(f"select count(*) from '{OUT / (t + '.parquet')}'").fetchone()[0]
         for t in ("videos", "comments", "features")}
    by_month = con.execute(f"""select strftime(published_at, '%Y-%m') m, count(*) from '{OUT / 'videos.parquet'}'
                               group by 1 order by 1""").fetchall()
    in_q1 = con.execute(f"""select count(*) from '{OUT / 'comments.parquet'}'
        where ctime < epoch(timestamp '{WINDOW[1]}')::bigint - 8 * 3600""").fetchone()[0]
    (OUT / "README.md").write_text(f"""# Music-zone comments (comments only)

Bilibili music-zone videos ({", ".join(MUSIC)}). Private research data: keep it in this shared folder only
and never commit it to GitHub. Rebuilt by `code/src/prepare_music_comments.py` (data owner only).

| File | Rows | One row per |
|---|---|---|
| videos.parquet | {n['videos']:,} | video published {WINDOW[0]} to 2020-03-31 (Beijing time) with at least one comment: bvid, aid, title, uploader, published_at, duration_s, category, views, replies_total, likes, favorites, coins, shares |
| comments.parquet | {n['comments']:,} | every crawled comment of those videos: bvid, rpid, root and parent (reply thread; empty = top level), ctime (unix seconds), like, rcount, message, commenter (hashed), commenter_level |
| features.parquet | {n['features']:,} | music-zone video with comments, any year: pub (unix seconds), author, category, duration, pub_hour, and for H = 1, 2, 6 hours after publish: c_H (comments), u_H (distinct commenters), rep_H (replies), len_H (total characters), last_H (comments in the last third of the first H hours); c_72h (comments in the first 72 h, the label); author_prior and author_n (uploader's earlier matured videos) |

Videos per month: {", ".join(f"{m} {k:,}" for m, k in by_month)}.
{in_q1:,} of the comments were posted before 2020-04-01; the rest arrived later (the crawl keeps each video's full history).

Commenter names, sex and IP location were removed. `commenter` is a keyed hash whose key was discarded, so it
links comments within this export but cannot be traced back to an account. The crawl was collected years later,
so deleted comments are missing.
""", encoding="utf-8")
    print(n, by_month, "comments before 2020-04-01:", in_q1)


if __name__ == "__main__":
    main()
