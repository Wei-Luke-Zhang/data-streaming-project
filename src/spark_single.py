"""Spark Structured Streaming job for the Bilibili heat radar (live mode).

Kafka (bili.comments, bili.danmaku)
  -> from_json + J1 validation  -> invalid rows to bili.dead_letter (query "dlq")
  -> withWatermark(15 min) + dropDuplicatesWithinWatermark(eid)      (query "radar")
  -> foreachBatch: 10-min event-time windows, highlight bins, keywords,
     J2 rising/cooling alerts -> out/live/state.json (polled by replay_demo.html?live)

Late and duplicate counts come from Spark's own progress metrics
(numRowsDroppedByWatermark, numDroppedDuplicateRows), not from our code.

Usage:
  python src/spark_single.py   (needs Java 17; set JAVA_HOME, see .env.example)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import tempfile
import threading
import time
import uuid
from collections import Counter, defaultdict, deque
from pathlib import Path

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from paths import LIVE  # noqa: E402
from replay_engine import EngineConfig, tokens  # noqa: E402

HERE = Path(__file__).resolve().parent
OUT = LIVE / "state.json"
PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"
CFG = EngineConfig()

SCHEMA = T.StructType([
    T.StructField("eid", T.StringType()), T.StructField("kind", T.StringType()),
    T.StructField("bvid", T.StringType()), T.StructField("event_time", T.LongType()),
    T.StructField("sim_arrival", T.DoubleType()), T.StructField("text", T.StringType()),
    T.StructField("progress_ms", T.LongType()), T.StructField("sender", T.StringType()),
    T.StructField("published", T.LongType()), T.StructField("duration", T.IntegerType()),
])


class Radar:
    """Driver-side state updated once per micro-batch (Spark already did dedupe + watermark)."""

    def __init__(self):
        self.lock = threading.Lock()
        self.bvid = None
        self.pub = None
        self.duration = CFG.video_duration_s
        self.highlight = [0] * math.ceil(self.duration / CFG.highlight_bin_s)
        self.windows = defaultdict(lambda: [0, 0])  # window start -> [comments, danmaku]
        self.totals = Counter()
        self.prev_totals = {"comment": 0, "danmaku": 0}
        self.senders = set()
        self.recent = deque()  # (event_time, token)
        self.sim_now = 0.0
        self.hot = False
        self.alerts = []
        self.ticker = []
        self.batch_id = -1
        self.batch_ok = 0
        self.last_hour = 0
        self.growth = 1.0
        self.keywords = []
        # from Spark progress
        self.late = self.dup = self.bad = 0
        self.watermark = 0
        self.input_rps = 0.0
        self.state_rows = 0
        self.seen_progress = set()

    # ---- per micro-batch -------------------------------------------------
    def update(self, rows, batch_id):
        with self.lock:
            self.prev_totals = {"comment": self.totals["comment"], "danmaku": self.totals["danmaku"]}
            ticker = []
            for r in rows:
                if self.pub is None:
                    self.bvid, self.pub = r.bvid, int(r.published)
                    if r.duration:
                        self.duration = int(r.duration)
                        self.highlight = [0] * math.ceil(self.duration / CFG.highlight_bin_s)
                et = int(r.event_time)
                w = et - (et - self.pub) % CFG.window_s
                j = 0 if r.kind == "comment" else 1
                self.windows[w][j] += 1
                self.totals[r.kind] += 1
                self.senders.add(r.sender)
                self.sim_now = max(self.sim_now, float(r.sim_arrival or et))
                if r.kind == "danmaku" and r.progress_ms is not None:
                    b = min(int(r.progress_ms) // 1000 // CFG.highlight_bin_s, len(self.highlight) - 1)
                    self.highlight[b] += 1
                for tok in tokens(r.text):
                    self.recent.append((et, tok))
                ticker.append((et, r.kind, r.text[:60]))
            self.batch_id, self.batch_ok = batch_id, len(rows)
            if self.pub is None:
                return
            t = self.sim_now
            hour = sum(sum(v) for w, v in self.windows.items() if t - 3600 <= w < t)
            prev = sum(sum(v) for w, v in self.windows.items() if t - 7200 <= w < t - 3600)
            self.last_hour, self.growth = hour, round((hour + 1) / (prev + 1), 2)
            # keep the deque in event-time order is not guaranteed; prune by value
            self.recent = deque((e, w) for e, w in self.recent if e >= t - 3600)
            self.keywords = Counter(w for _, w in self.recent).most_common(8)
            if not self.hot and hour >= CFG.hot_threshold:
                self.hot = True
                self.alerts.append({"t": int(t), "type": "rising", "n": hour})
            elif self.hot and hour < CFG.cool_threshold:
                self.hot = False
                self.alerts.append({"t": int(t), "type": "cooling", "n": hour})
            ticker.sort()
            self.ticker = [{"et": et, "k": k, "x": x} for et, k, x in ticker[-6:]]
            self.write("running")

    # ---- from StreamingQueryProgress ----------------------------------------
    def absorb_progress(self, progress, is_radar):
        with self.lock:
            for p in progress:
                key = (is_radar, p["batchId"])
                if key in self.seen_progress:
                    continue
                self.seen_progress.add(key)
                if not is_radar:
                    continue
                for op in p.get("stateOperators", []):
                    self.late += int(op.get("numRowsDroppedByWatermark", 0))
                    self.dup += int(op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0))
                    self.state_rows = int(op.get("numRowsTotal", 0))
                wm = p.get("eventTime", {}).get("watermark")
                if wm:
                    self.watermark = int(dt.datetime.fromisoformat(wm.replace("Z", "+00:00")).timestamp())
                self.input_rps = round(float(p.get("inputRowsPerSecond") or 0), 1)

    def add_bad(self, n):
        with self.lock:
            self.bad += n

    def state(self, status):
        series = []
        if self.pub is not None:
            last = max(self.windows) if self.windows else self.pub
            for w in range(self.pub, int(min(last, self.sim_now)) + 1, CFG.window_s):
                c, d = self.windows.get(w, (0, 0))
                series.append([w + CFG.window_s, c, d])
        state = {
            "status": status, "engine": "spark", "bvid": self.bvid, "updated": time.time(),
            "t": int(self.sim_now), "batch_id": self.batch_id, "batch_ok": self.batch_ok,
            "totals": {"comment": self.totals["comment"], "danmaku": self.totals["danmaku"]},
            "prev_totals": self.prev_totals, "uniq_senders": len(self.senders),
            "last_hour": self.last_hour, "growth": self.growth, "hot": self.hot,
            "n_alerts": len(self.alerts), "alerts": self.alerts, "keywords": self.keywords,
            "ticker": self.ticker, "highlight": self.highlight, "series": series,
            "watermark": self.watermark, "late_dropped": self.late, "dup_dropped": self.dup,
            "bad_dropped": self.bad, "input_rps": self.input_rps, "state_rows": self.state_rows,
        }
        return state

    def write(self, status):
        state = self.state(status)
        OUT.parent.mkdir(exist_ok=True)
        tmp = OUT.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, OUT)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--trigger", default="2 seconds")
    ap.add_argument("--starting-offsets", default="latest", help="latest | earliest")
    ap.add_argument("--idle-exit", type=float, default=0, help="stop after N real seconds without new rows (0 = never)")
    ap.add_argument("--record", help="also save one state frame per Spark batch to this JSON file (for the static replay page)")
    a = ap.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("bili-heat-radar")
             .config("spark.jars.packages", PKG)
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ckpt = Path(tempfile.gettempdir()) / f"bili-radar-ckpt-{uuid.uuid4().hex[:8]}"

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", "bili.comments,bili.danmaku")
           .option("startingOffsets", a.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())
    parsed = raw.select("topic", "partition", "offset",
                        F.col("value").cast("string").alias("raw"),
                        F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
    reason = (F.when(F.col("r").isNull() | F.col("r.eid").isNull(), "malformed_json")
              .when(F.col("r.event_time").isNull(), "missing_event_time")
              .when(~F.col("r.kind").isin("comment", "danmaku"), "bad_kind")
              .when(F.col("r.text").isNull() | (F.trim(F.col("r.text")) == ""), "empty_text"))
    parsed = parsed.withColumn("reason", reason)

    radar = Radar()
    radar.write("waiting")

    # query 1: dead-letter queue
    def to_dlq(df, batch_id):
        bad = df.select(F.to_json(F.struct("topic", "partition", "offset", "reason", "raw")).alias("value"))
        bad.persist()
        n = bad.count()
        if n:
            (bad.write.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
             .option("topic", "bili.dead_letter").save())
            radar.add_bad(n)
        bad.unpersist()

    q_dlq = (parsed.filter(F.col("reason").isNotNull()).writeStream.queryName("dlq")
             .foreachBatch(to_dlq).option("checkpointLocation", str(ckpt / "dlq"))
             .trigger(processingTime=a.trigger).start())

    # query 2: watermark + dedupe, then stateful radar in foreachBatch
    clean = (parsed.filter(F.col("reason").isNull()).select("r.*")
             .withColumn("ts", F.col("event_time").cast("timestamp"))
             .withWatermark("ts", "15 minutes")
             .dropDuplicatesWithinWatermark(["eid"]))

    def to_radar(df, batch_id):
        rows = df.select("eid", "kind", "bvid", "event_time", "sim_arrival", "text",
                         "progress_ms", "sender", "published", "duration").collect()
        radar.update(rows, batch_id)

    q_radar = (clean.writeStream.queryName("radar").foreachBatch(to_radar)
               .option("checkpointLocation", str(ckpt / "radar"))
               .trigger(processingTime=a.trigger).start())

    print(f"[spark] running; checkpoint={ckpt}; writing {OUT}", flush=True)
    last_rows, last_change = 0, time.time()
    frames, last_rec = [], None
    try:
        while q_radar.isActive:
            time.sleep(1)
            radar.absorb_progress(q_radar.recentProgress, True)
            radar.absorb_progress(q_dlq.recentProgress, False)
            with radar.lock:
                if radar.pub is not None:
                    radar.write("running")
                    if a.record and radar.batch_id != last_rec:
                        last_rec = radar.batch_id
                        frames.append(radar.state("recorded"))
                seen = sum(radar.totals.values()) + radar.late + radar.dup + radar.bad
            if seen != last_rows:
                last_rows, last_change = seen, time.time()
                print(f"[spark] batch={radar.batch_id} totals={dict(radar.totals)} late={radar.late} "
                      f"dup={radar.dup} bad={radar.bad} sim=+{(radar.sim_now - (radar.pub or 0)) / 3600:.1f}h",
                      flush=True)
            elif a.idle_exit and seen and time.time() - last_change > a.idle_exit:
                print("[spark] idle, stopping", flush=True)
                break
    finally:
        with radar.lock:
            radar.write("stopped")
        if a.record and frames:
            Path(a.record).write_text(json.dumps(frames, ensure_ascii=False), encoding="utf-8")
            print(f"[spark] recorded {len(frames)} frames -> {a.record}", flush=True)
        q_radar.stop()
        q_dlq.stop()
        spark.stop()


if __name__ == "__main__":
    main()
