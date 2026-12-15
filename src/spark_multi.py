"""Spark Structured Streaming job for the heat radar (live mode): one comment stream, three levels.

Kafka (bili.multi.comments; key = bvid)
  -> from_json + validation -> invalid rows to bili.multi.dead_letter                 (query "dlq")
  -> withWatermark(15 min) + dropDuplicatesWithinWatermark(eid)
       -> query "radar":     foreachBatch: MultiRadar (video, uploader and platform state; provisional counts)
       -> query "windows":   groupBy(window(ts, 10 min), bvid) in append mode: Spark finalizes each video
                             window once the watermark passes its end; these replace the provisional counts
       -> query "uploaders": stream-static join with the uploader table (bvid -> uploader id), then
                             groupBy(window(ts, 1 h), uid) in append mode: final comments per uploader-hour
  -> out/live/multi/state.json, v/<bvid>.json, u/<uid>.json  (polled by radar_multi.html?live)

Late, duplicate and state-size numbers come from Spark's StreamingQueryProgress.
Usage: python src/spark_multi.py
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # Python workers (the uploader table) must match the driver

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

    def publish(self, status, bvids=(), uids=()):
        s = self.radar.snapshot(status)
        write_json(OUT / "state.json", {**s, "hourly": self.radar.platform_hourly(), "updated": time.time()})
        for b in set(bvids) | {r["b"] for r in s["rt"][:5]}:
            d = self.radar.detail(b)
            if d:
                write_json(OUT / "v" / f"{b}.json", d)
        for u in set(uids) | {r["u"] for r in s["urt"][:5]}:
            d = self.radar.uploader(u)
            if d:
                write_json(OUT / "u" / f"{u}.json", d)

    def on_batch(self, rows, batch_id):
        with self.lock:
            self.radar.update(rows, batch_id)
            bvids = {r.bvid for r in rows if r.bvid in self.radar.v}
            self.publish("running", bvids, {self.radar.v[b].uid for b in bvids})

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
                if query == "uploaders":
                    r.up_state_rows = sum(int(op.get("numRowsTotal", 0)) for op in p.get("stateOperators", []))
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
           .option("subscribe", "bili.multi.comments")
           .option("startingOffsets", a.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())
    parsed = raw.select("topic", "partition", "offset",
                        F.col("value").cast("string").alias("raw"),
                        F.from_json(F.col("value").cast("string"), MSCHEMA).alias("r"))
    reason = (F.when(F.col("r").isNull() | F.col("r.eid").isNull(), "malformed_json")
              .when(F.col("r.event_time").isNull(), "missing_event_time")
              .when(F.col("r.bvid").isNull(), "missing_bvid")
              .when(F.col("r.kind") != "comment", "bad_kind"))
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
               .agg(F.count("*").alias("n_comment"))
               .select("bvid", F.unix_timestamp(F.col("window.start")).alias("w_start"), "n_comment"))

    def to_windows(df, batch_id):
        rows = df.collect()
        with live.lock:
            live.radar.final_windows(rows)

    q_win = (windows.writeStream.queryName("windows").outputMode("append").foreachBatch(to_windows)
             .option("checkpointLocation", str(ckpt / "windows"))
             .trigger(processingTime=a.trigger).start())

    # query 4: uploader level. Stream-static join with the batch layer's uploader table, then Spark's own
    # hourly window aggregation per uploader (final once the watermark passes the end of the hour)
    dim = spark.createDataFrame([(b, m["uid"]) for b, m in live.radar.meta.items()], "bvid string, uid string")
    uploaders = (clean.join(F.broadcast(dim), "bvid")
                 .groupBy(F.window("ts", "1 hour"), "uid")
                 .agg(F.count("*").alias("n_comment"))
                 .select("uid", F.unix_timestamp(F.col("window.start")).alias("h_start"), "n_comment"))

    def to_uploaders(df, batch_id):
        rows = df.collect()
        with live.lock:
            live.radar.final_uploaders(rows)

    q_up = (uploaders.writeStream.queryName("uploaders").outputMode("append").foreachBatch(to_uploaders)
            .option("checkpointLocation", str(ckpt / "uploaders"))
            .trigger(processingTime=a.trigger).start())

    print(f"[spark] running; checkpoint={ckpt}; writing {OUT}", flush=True)
    last = None
    try:
        while q_radar.isActive:
            time.sleep(1)
            live.absorb(q_radar.recentProgress, "radar")
            live.absorb(q_dlq.recentProgress, "dlq")
            live.absorb(q_win.recentProgress, "windows")
            live.absorb(q_up.recentProgress, "uploaders")
            with live.lock:
                r = live.radar
                if r.v:
                    live.publish("running")
                now = (r.events_ok, r.late, r.dup, r.bad, r.win_final, r.up_final_n)
            if now != last:
                last = now
                print(f"[spark] batch={r.batch_id} videos={len(r.v)} uploaders={len(r.by_up)} ok={r.events_ok} "
                      f"late={r.late} dup={r.dup} bad={r.bad} windows_final={r.win_final} up_hours_final={r.up_final_n} "
                      f"rate={r.input_rps}/s sim=+{(r.sim_now - r.t0) / 86400:.2f}d", flush=True)
    finally:
        with live.lock:
            live.publish("stopped", list(live.radar.v), list(live.radar.by_up))
        q_radar.stop()
        q_dlq.stop()
        q_win.stop()
        q_up.stop()
        spark.stop()


if __name__ == "__main__":
    main()
