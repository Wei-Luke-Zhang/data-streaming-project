"""Multi-video replay producer: 14 days of comments and danmaku for the whole stream set.

Sends exactly the sequence multi_offline.py replays (same arrival delays, duplicates and
corrupted records), keyed by bvid so one video's events stay in one partition.

Usage: ~/.venvs/psl-streaming/bin/python producer_multi.py --speed 2400
"""
from __future__ import annotations

import argparse
import json
import time

from kafka import KafkaProducer

from multi_core import load_inputs
from multi_offline import stream

TOPIC = {"comment": "bili.multi.comments", "danmaku": "bili.multi.danmaku"}  # separate from the one-video demo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--speed", type=float, default=2400, help="simulated seconds per real second")
    ap.add_argument("--bootstrap", default="localhost:9094")
    a = ap.parse_args()
    videos, _ = load_inputs()
    t0, t1 = videos["t0"], videos["t1"]
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20,
                         key_serializer=str.encode, value_serializer=str.encode)
    start = time.time()
    sent = bad = 0
    for arrival, r, is_bad in stream():
        if arrival >= t1:
            break
        wait = start + (arrival - t0) / a.speed - time.time()
        if wait > 0:
            time.sleep(wait)
        rec = {"eid": r.eid, "kind": r.kind, "bvid": r.bvid, "event_time": r.event_time,
               "sim_arrival": r.sim_arrival, "text": r.text, "progress_ms": r.progress_ms, "sender": r.sender,
               "reply": r.reply}
        payload = json.dumps(rec, ensure_ascii=False)
        if is_bad:  # half truncated JSON, half missing event_time
            bad += 1
            if bad % 2:
                payload = payload[: len(payload) // 2]
            else:
                rec.pop("event_time")
                payload = json.dumps(rec, ensure_ascii=False)
        prod.send(TOPIC[r.kind], key=r.bvid, value=payload)
        sent += 1
        if sent % 2000 == 0:
            print(f"sent={sent} bad={bad} sim=+{(arrival - t0) / 86400:.2f}d", flush=True)
    prod.flush()
    print(f"done sent={sent} bad={bad}", flush=True)


if __name__ == "__main__":
    main()
