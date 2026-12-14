"""Replay producer: push one video's historical comments and danmaku into Kafka.

Events are sent in simulated-arrival order (event time + random delivery delay,
with ~1% duplicates and a few malformed records), compressed by --speed.

Usage:
  python src/producer_single.py --bvid BV15Z4y15751 --speed 600 --hours 72
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import random
import time

from kafka import KafkaProducer

from page_single import load
from replay_engine import Event, hash_id, simulate_arrivals

TOPIC = {"comment": "bili.comments", "danmaku": "bili.danmaku"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bvid", default="BV15Z4y15751")
    ap.add_argument("--speed", type=float, default=600, help="simulated seconds per real second")
    ap.add_argument("--hours", type=float, default=72)
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--bad-rate", type=float, default=0.005)
    a = ap.parse_args()

    meta, comments, danmaku = load(a.bvid)
    pub = int(meta[2].replace(tzinfo=dt.timezone(dt.timedelta(hours=8))).timestamp())
    end = pub + a.hours * 3600
    events = [Event("c" + str(r), "comment", int(t), 0, m or "", None, hash_id(u)) for r, t, m, u in comments]
    events += [Event("d" + str(i), "danmaku", int(t), 0, x or "", int(p) if p is not None else None, hash_id(s))
               for i, t, x, p, s in danmaku]
    events = [e for e in events if pub <= e.event_time < end]
    stream = simulate_arrivals(events)
    rng = random.Random(11)

    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20,
                         key_serializer=str.encode, value_serializer=str.encode)
    t0_real, t0_sim = time.time(), pub
    sent = bad = 0
    for e in stream:
        if e.arrival_time > end:
            break
        wait = t0_real + (e.arrival_time - t0_sim) / a.speed - time.time()
        if wait > 0:
            time.sleep(wait)
        rec = {"eid": e.eid, "kind": e.kind, "bvid": a.bvid, "event_time": e.event_time,
               "sim_arrival": round(e.arrival_time, 1), "text": e.text, "progress_ms": e.progress_ms,
               "sender": e.sender, "published": pub, "duration": int(meta[3] or 0)}
        payload = json.dumps(rec, ensure_ascii=False)
        r = rng.random()
        if r < a.bad_rate / 2:  # truncated JSON (broken producer)
            payload, bad = payload[: len(payload) // 2], bad + 1
        elif r < a.bad_rate:  # schema violation: missing event_time
            rec.pop("event_time"); payload, bad = json.dumps(rec, ensure_ascii=False), bad + 1
        prod.send(TOPIC[e.kind], key=a.bvid, value=payload)
        sent += 1
        if sent % 500 == 0:
            print(f"sent={sent} bad={bad} sim=+{(e.arrival_time - pub) / 3600:.1f}h", flush=True)
    prod.flush()
    print(f"done sent={sent} bad={bad}")


if __name__ == "__main__":
    main()
