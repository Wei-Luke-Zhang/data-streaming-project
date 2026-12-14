"""Export one video for the single-video demo into the shared data folder.

  python3 prepare_single.py [BVID]   # needs BILI_DATA_DIR (the full crawl)

Writes data/single_video/<BVID>/meta.json, comments.parquet and danmaku.parquet.
Commenter and danmaku sender IDs are replaced by hash_id(), so the shared copy holds no raw user IDs.
"""
from __future__ import annotations

import json
import sys

import duckdb

from build_replay_demo import load
from paths import CRAWL, SINGLE
from replay_engine import hash_id


def main(bvid: str = "BV15Z4y15751"):
    if CRAWL is None:
        raise SystemExit("BILI_DATA_DIR is not set; only the data owner can run this")
    out = SINGLE / bvid
    if (out / "meta.json").exists():
        raise SystemExit(f"{out} already exists; delete it first to re-export")
    meta, comments, danmaku = load(bvid)
    out.mkdir(parents=True, exist_ok=True)
    title, author, published_at, duration, category, play, n_dm_total = meta
    (out / "meta.json").write_text(json.dumps({
        "bvid": bvid, "title": title, "author": author, "published_at": published_at.isoformat(),
        "duration": duration, "category": category, "play": play, "danmaku_total": n_dm_total,
    }, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    con = duckdb.connect()
    con.execute("create table c(rpid varchar, ctime bigint, message varchar, commenter varchar)")
    con.executemany("insert into c values (?, ?, ?, ?)",
                    [(str(r), int(t), m, hash_id(u)) for r, t, m, u in comments])
    con.execute(f"copy c to '{out / 'comments.parquet'}' (format parquet)")
    con.execute("create table d(danmaku_id varchar, ctime bigint, content varchar, progress_ms bigint, sender varchar)")
    con.executemany("insert into d values (?, ?, ?, ?, ?)",
                    [(str(i), int(t), x, p, hash_id(s)) for i, t, x, p, s in danmaku])
    con.execute(f"copy d to '{out / 'danmaku.parquet'}' (format parquet)")
    print(f"{out}: {len(comments)} comments, {len(danmaku)} danmaku")


if __name__ == "__main__":
    main(*sys.argv[1:])
