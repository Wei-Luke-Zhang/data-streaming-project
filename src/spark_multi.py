"""Spark Structured Streaming job for the multi-video radar (live mode).

Kafka (bili.multi.comments, bili.multi.danmaku; key = bvid)
  -> from_json + J1 validation -> invalid rows to bili.multi.dead_letter          (query "dlq")
  -> withWatermark(15 min) + dropDuplicatesWithinWatermark(eid)
       -> query "radar":   foreachBatch: MultiRadar (rankings, predictions, rising topics; provisional counts)
       -> query "windows": groupBy(window(ts, 10 min), bvid) in append mode: Spark finalizes each window once
                           the watermark passes its end; MultiRadar replaces the provisional counts with these
  -> out/live/multi/state.json + out/live/multi/v/<bvid>.json  (polled by radar_multi.html?live)

Late, duplicate and state-size numbers come from Spark's StreamingQueryProgress.
Usage: python src/spark_multi.py
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import tempfile
import threading
import time
import uuid
from pathlib import Path

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from multi_core import MultiRadar  # noqa: E402
from paths import LIVE  # noqa: E402
from spark_single import PKG, SCHEMA  # noqa: E402

HERE = Path(__file__).resolve().parent
MSCHEMA = T.StructType(SCHEMA.fields + [T.StructField("reply", T.BooleanType())])
OUT = LIVE / "multi"


def write_json(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


class Live:
    def __init__(self):
        self.radar = MultiRadar()
        self.lock = threading.Lock()
        self.seen_progress = set()

    def publish(self, status, bvids=()):
        write_json(OUT / "state.json", {**self.radar.snapshot(status), "updated": time.time()})
        for b in bvids:
            d = self.radar.detail(b)
            if d:
                write_json(OUT / "v" / f"{b}.json", d)

    def on_batch(self, rows, batch_id):
        with self.lock:
            self.radar.update(rows, batch_id)
            touched = {r.bvid for r in rows} | {r["bvid"] for r in self.radar.snapshot()["rt"][:5]}
            self.publish("running", touched)

    def absorb(self, progress, query):
        with self.lock:
            r = self.radar
            for p in progress:
                key = (query, p["batchId"])
                if key in self.seen_progress:
                    continue
                self.seen_progress.add(key)
                if query == "windows":
                    r.win_state_rows = sum(int(op.get("numRowsTotal", 0)) for op in p.get("stateOperators", []))
                if query != "radar":
                    continue
                for op in p.get("stateOperators", []):
                    r.late += int(op.get("numRowsDroppedByWatermark", 0))
                    r.dup += int(op.get("customMetrics", {}).get("numDroppedDuplicateRows", 0))
                    r.state_rows = int(op.get("numRowsTotal", 0))
                wm = p.get("eventTime", {}).get("watermark")
                if wm:
                    r.watermark = int(dt.datetime.fromisoformat(wm.replace("Z", "+00:00")).timestamp())
                r.input_rps = round(float(p.get("inputRowsPerSecond") or 0), 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--trigger", default="1 second")
    ap.add_argument("--starting-offsets", default="latest", help="latest | earliest")
    a = ap.parse_args()

    spark = (SparkSession.builder.master("local[2]").appName("bili-multi-radar")
             .config("spark.jars.packages", PKG)
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    ckpt = Path(tempfile.gettempdir()) / f"bili-multi-ckpt-{uuid.uuid4().hex[:8]}"

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", "bili.multi.comments,bili.multi.danmaku")
           .option("startingOffsets", a.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())
    parsed = raw.select("topic", "partition", "offset",
                        F.col("value").cast("string").alias("raw"),
                        F.from_json(F.col("value").cast("string"), MSCHEMA).alias("r"))
    reason = (F.when(F.col("r").isNull() | F.col("r.eid").isNull(), "malformed_json")
              .when(F.col("r.event_time").isNull(), "missing_event_time")
              .when(F.col("r.bvid").isNull(), "missing_bvid")
              .when(~F.col("r.kind").isin("comment", "danmaku"), "bad_kind"))
    parsed = parsed.withColumn("reason", reason)

    live = Live()
    live.publish("waiting")

    def to_dlq(df, batch_id):
        bad = df.select(F.to_json(F.struct("topic", "partition", "offset", "reason", "raw")).alias("value"))
        bad.persist()
        n = bad.count()
        if n:
            (bad.write.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
             .option("topic", "bili.multi.dead_letter").save())
            with live.lock:
                live.radar.bad += n
        bad.unpersist()

    q_dlq = (parsed.filter(F.col("reason").isNotNull()).writeStream.queryName("dlq")
             .foreachBatch(to_dlq).option("checkpointLocation", str(ckpt / "dlq"))
             .trigger(processingTime=a.trigger).start())

    clean = (parsed.filter(F.col("reason").isNull()).select("r.*")
             .withColumn("ts", F.col("event_time").cast("timestamp"))
             .withWatermark("ts", "15 minutes")
             .dropDuplicatesWithinWatermark(["eid"]))

    def to_radar(df, batch_id):
        rows = (df.select("eid", "kind", "bvid", "event_time", "sim_arrival", "text", "progress_ms", "sender", "reply")
                .orderBy("event_time").collect())
        live.on_batch(rows, batch_id)

    q_radar = (clean.writeStream.queryName("radar").foreachBatch(to_radar)
               .option("checkpointLocation", str(ckpt / "radar"))
               .trigger(processingTime=a.trigger).start())

    # query 3: Spark's own event-time window aggregation (final counts per closed window)
    windows = (clean.groupBy(F.window("ts", "10 minutes"), "bvid")
               .agg(F.sum((F.col("kind") == "comment").cast("int")).alias("n_comment"),
                    F.sum((F.col("kind") == "danmaku").cast("int")).alias("n_danmaku"))
               .select("bvid", F.unix_timestamp(F.col("window.start")).alias("w_start"), "n_comment", "n_danmaku"))

    def to_windows(df, batch_id):
        rows = df.collect()
        with live.lock:
            live.radar.final_windows(rows)

    q_win = (windows.writeStream.queryName("windows").outputMode("append").foreachBatch(to_windows)
             .option("checkpointLocation", str(ckpt / "windows"))
             .trigger(processingTime=a.trigger).start())

    print(f"[spark] running; checkpoint={ckpt}; writing {OUT}", flush=True)
    last = None
    try:
        while q_radar.isActive:
            time.sleep(1)
            live.absorb(q_radar.recentProgress, "radar")
            live.absorb(q_dlq.recentProgress, "dlq")
            live.absorb(q_win.recentProgress, "windows")
            with live.lock:
                r = live.radar
                if r.v:
                    live.publish("running")
                now = (r.events_ok, r.late, r.dup, r.bad, r.win_final)
            if now != last:
                last = now
                print(f"[spark] batch={r.batch_id} videos={len(r.v)} ok={r.events_ok} late={r.late} dup={r.dup} "
                      f"bad={r.bad} windows_final={r.win_final} sim=+{(r.sim_now - r.t0) / 86400:.2f}d", flush=True)
    finally:
        with live.lock:
            live.publish("stopped", list(live.radar.v))
        q_radar.stop()
        q_dlq.stop()
        q_win.stop()
        spark.stop()


if __name__ == "__main__":
    main()
