"""Offline engine for the multi-video radar: same MultiRadar, pure-Python micro-batches.

Mimics the live pipeline: same simulated arrivals (delay + 1% duplicates), same 0.5%
corrupted records (dead-lettered), Spark-style watermark (max event time - 15 min, rows
below it are dropped) and dedupe on eid. Snapshots every simulated hour are embedded in
radar_multi.html, which also works in live mode (radar_multi.html?live).

Usage: python src/page_multi.py
Output: out/radar_multi.html (local only; contains comment text).
"""
from __future__ import annotations

import json
import random
import sys
from pathlib import Path
from types import SimpleNamespace

import duckdb

from multi_core import MultiRadar, load_inputs
from paths import DATA, OUT, ROOT, WEB
from replay_engine import Event, simulate_arrivals

HERE = Path(__file__).resolve().parent
TRIGGER_S = 600
WATERMARK_S = 900
SNAP_S = 3600
BAD_RATE = 0.005
ROW_DROP = ("title", "cat", "late")  # looked up client-side from DATA.videos


def stream():
    """The exact sequence the producer sends: (arrival, record, is_bad)."""
    rows = duckdb.sql(f"select * from '{DATA / 'stream_events.parquet'}' order by event_time, eid").fetchall()
    bv = {}
    events = []
    reply = {}
    for eid, kind, bvid, et, text, prog, sender, rep in rows:
        bv[eid], reply[eid] = bvid, bool(rep)
        events.append(Event(eid, kind, int(et), 0, text, prog, sender))
    rng = random.Random(11)
    for e in simulate_arrivals(events):
        r = rng.random()
        rec = SimpleNamespace(eid=e.eid, kind=e.kind, bvid=bv[e.eid], event_time=e.event_time,
                              sim_arrival=round(e.arrival_time, 1), text=e.text,
                              progress_ms=e.progress_ms, sender=e.sender, reply=reply[e.eid])
        yield e.arrival_time, rec, r < BAD_RATE


def main(public: bool = False):
    """public=True: GitHub Pages build (docs/radar.html) without uploader names; comment text is never embedded."""
    videos, model = load_inputs()
    radar = MultiRadar(videos, model)
    t0, t1 = videos["t0"], videos["t1"]
    seen, max_et = {}, 0
    batch, snaps = [], []
    next_trigger, next_snap, bid = t0 + TRIGGER_S, t0 + SNAP_S, 0

    def fire(now):
        nonlocal batch, bid, max_et
        wm = max(max_et - WATERMARK_S, 0)
        radar.watermark = wm
        ok = []
        for r in batch:
            if r.event_time < wm:
                radar.late += 1
            elif r.eid in seen:
                radar.dup += 1
            else:
                seen[r.eid] = r.event_time
                ok.append(r)
        for r in batch:
            max_et = max(max_et, r.event_time)
        for k in [k for k, et in seen.items() if et < wm]:
            del seen[k]
        radar.state_rows = len(seen)
        radar.input_rps = round(len(batch) / TRIGGER_S, 2)
        radar.update(ok, bid)
        radar.sim_now = max(radar.sim_now, now)
        radar._advance()
        bid += 1
        batch = []

    for arrival, rec, bad in stream():
        if arrival >= t1:
            break
        while arrival >= next_trigger:
            fire(next_trigger)
            next_trigger += TRIGGER_S
            if next_trigger > next_snap:
                snaps.append(radar.snapshot())
                next_snap += SNAP_S
        if bad:
            radar.bad += 1
            continue
        batch.append(rec)
    while next_trigger <= t1:
        fire(next_trigger)
        next_trigger += TRIGGER_S
        if next_trigger > next_snap:
            snaps.append(radar.snapshot())
            next_snap += SNAP_S

    for s in snaps:
        for key in ("rt", "total", "pred"):
            for row in s[key]:
                for f in ROW_DROP:
                    row.pop(f, None)
    details = {b: radar.detail(b) for b in radar.v}
    for d in details.values():
        d.pop("ticker")
        if public:
            d.pop("author", None)
    vids = [{k: v[k] for k in ("bvid", "title", "author", "category", "late", "pub", "duration", "base_c", "base_d")}
            for v in videos["videos"]]
    if public:
        for v in vids:
            v["author"] = None
    data = {"public": public, "t0": t0, "t1": t1, "videos": vids, "snaps": snaps, "details": details,
            "model": {**{k: model[k] for k in ("label_threshold_c72h", "top_share", "n_train", "n_test",
                                               "pos_rate_train", "pos_rate_test")},
                      "horizons": {h: {k: m[k] for k in ("h", "cut", "coef", "test", "test_volume_only", "topk",
                                                         "topk_precision", "topk_precision_volume_only", "calibration")}
                                   for h, m in model["horizons"].items()}}}
    html = (WEB / "template_multi.html").read_text(encoding="utf-8")
    out = ROOT / "docs" / "radar.html" if public else OUT / "radar_multi.html"
    out.parent.mkdir(exist_ok=True)
    out.write_text(html.replace("/*__DATA__*/null", json.dumps(data, ensure_ascii=False, separators=(",", ":"))),
                   encoding="utf-8")
    last = snaps[-1]
    print(f"snapshots={len(snaps)} seen={last['n_seen']} (new {last['n_new']}, late {last['n_late']}) "
          f"events_ok={last['events_ok']} late={last['late_dropped']} dup={last['dup_dropped']} bad={last['bad_dropped']}")
    print("pred_stats", last["pred_stats"])
    print("top rt now:", [(r["bvid"], r["heat"]) for r in last["rt"][:3]])
    print("top total:", [(r["bvid"], r["heat"]) for r in last["total"][:3]])
    print(f"wrote {out} ({out.stat().st_size / 1e6:.1f} MB)")
    return snaps


if __name__ == "__main__":
    main(public="--public" in sys.argv)
