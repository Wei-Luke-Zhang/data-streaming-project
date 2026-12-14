"""Export the music-zone videos that have both comments and danmaku into the shared data folder.

  python3 src/prepare_music.py   # needs BILI_DATA_DIR (the full crawl)

Writes data/music/videos.parquet, comments.parquet, danmaku.parquet and README.md.

De-identification:
- Commenter names, sex and IP location are dropped.
- Commenter IDs and danmaku sender hashes are replaced by a keyed hash. The key is random per export
  and is not stored, so the hashes are consistent inside one export but cannot be reversed.
"""
from __future__ import annotations

import glob
import os
import secrets

import duckdb

from paths import CRAWL, DATA, MASTER

MUSIC = ["翻唱", "VOCALOID·UTAU", "原创音乐", "演奏", "音乐综合", "音乐现场", "MV", "乐评盘点",
         "音乐教学", "电音", "音乐粉丝饭拍", "AI音乐"]
OUT = DATA / "music"


def files(sub: str) -> dict[str, str]:
    return {os.path.basename(p)[:-8]: p for p in glob.glob(str(CRAWL / sub / "*" / "*.parquet"))}


def main():
    if CRAWL is None:
        raise SystemExit("BILI_DATA_DIR is not set; only the data owner can run this")
    if (OUT / "videos.parquet").exists():
        raise SystemExit(f"{OUT} already exists; delete it first to re-export")
    cm = files("full_27912/comments_main_pass/by_bvid")
    dm = files("pilot_4396/danmaku/by_bvid")
    con = duckdb.connect()
    marks = ",".join("?" * len(MUSIC))
    con.execute(f"""create table v as
        select bvid, any_value(aid) aid, any_value(title) title, any_value(legacy_profile_author) uploader,
               any_value(published_at) published_at, any_value(duration_seconds) duration_s,
               any_value(profile_category) category,
               max(stats_view) views, max(stats_danmaku) danmaku_total, max(stats_reply) replies_total,
               max(stats_like) likes, max(stats_favorite) favorites, max(stats_coin) coins, max(stats_share) shares
        from '{MASTER}' where profile_category in ({marks}) and bvid is not null group by bvid""", MUSIC)
    keep = [b for (b,) in con.execute("select bvid from v").fetchall() if b in cm and b in dm]
    con.execute("create table k(bvid varchar)")
    con.executemany("insert into k values (?)", [(b,) for b in keep])
    key = secrets.token_hex(16)
    OUT.mkdir(parents=True, exist_ok=True)

    con.execute("""create table c as
        select bvid, rpid, root, parent, ctime, "like", rcount, message,
               substr(sha256(? || coalesce(commenter_mid, '')), 1, 12) commenter, commenter_level
        from read_parquet(?, union_by_name = true)""", [key, [cm[b] for b in keep]])
    con.execute("""create table d as
        select bvid, cid, page, danmaku_id, progress_ms, mode, ctime, content,
               substr(sha256(? || coalesce(sender_hash, '')), 1, 12) sender, pool, weight
        from read_parquet(?, union_by_name = true)""", [key, [dm[b] for b in keep]])
    # many crawled files are empty: keep only videos with at least one comment and one danmaku
    con.execute("create table both_ as select distinct bvid from c intersect select distinct bvid from d")
    con.execute(f"copy (select v.* from v join both_ using(bvid) order by published_at) "
                f"to '{OUT / 'videos.parquet'}' (format parquet)")
    for t, name in (("c", "comments"), ("d", "danmaku")):
        con.execute(f"copy (select {t}.* from {t} join both_ using(bvid) order by bvid, ctime) "
                    f"to '{OUT / (name + '.parquet')}' (format parquet)")

    n = {t: con.execute(f"select count(*) from '{OUT / (t + '.parquet')}'").fetchone()[0]
         for t in ("videos", "comments", "danmaku")}
    by_cat = con.execute(f"select category, count(*) from '{OUT / 'videos.parquet'}' group by 1 order by 2 desc").fetchall()
    (OUT / "README.md").write_text(f"""# Music-zone comments and danmaku

Bilibili music-zone videos ({", ".join(MUSIC)}) with at least one crawled comment and one crawled danmaku.
Private research data: keep it in this shared folder only, and never commit it to GitHub.

| File | Rows | One row per |
|---|---|---|
| videos.parquet | {n['videos']:,} | video: bvid, aid, title, uploader, published_at (Beijing time), duration_s, category, views, danmaku_total, replies_total, likes, favorites, coins, shares |
| comments.parquet | {n['comments']:,} | comment: bvid, rpid, root and parent (reply thread; empty = top-level comment), ctime (unix seconds), like, rcount (replies), message, commenter (hashed), commenter_level |
| danmaku.parquet | {n['danmaku']:,} | danmaku: bvid, cid and page (video part), danmaku_id, progress_ms (position in the video), mode, ctime (unix seconds), content, sender (hashed), pool, weight |

Videos per category: {", ".join(f"{c} {k}" for c, k in by_cat)}.

Commenter names, sex and IP location were removed. `commenter` and `sender` are keyed hashes whose key was
discarded, so they link rows within this export but cannot be traced back to accounts. The danmaku archive is
truncated for long or very popular videos, so `danmaku_total` can exceed the rows here.

Rebuilt by `code/src/prepare_music.py` (data owner only).
""", encoding="utf-8")
    print(n, by_cat)


if __name__ == "__main__":
    main()
