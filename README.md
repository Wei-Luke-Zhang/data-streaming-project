# Bilibili heat radar · Data Streaming Project

M2 IASO, Data Streaming, 2026–2027.

## Purpose

Bilibili creators and viewers only see a video's totals after the fact. This project replays the comments and danmaku (bullet comments) of Bilibili videos as a live stream and turns them into a heat radar that updates every two seconds:

- interaction counts in 10-minute event-time windows;
- "highlight" moments inside the video, from danmaku positions;
- top keywords of the last hour;
- rising and cooling alerts.

Work in progress: multiple videos, real-time and all-time rankings, and an ML model that predicts which videos and topics will take off.

## Architecture

```
producer.py ──► Kafka (Docker, localhost:9094)
                 bili.comments / bili.danmaku
                        │
spark_job.py ◄──────────┘
  ├─ query "dlq":   from_json + validation → bad rows → bili.dead_letter
  └─ query "radar": withWatermark(15 min) + dropDuplicatesWithinWatermark(eid)
                    → foreachBatch: 10-min windows, highlights, keywords, alerts
                    → live/state.json  ◄── replay_demo.html?live polls every 1 s
```

- The producer sends events in simulated arrival order. It adds a random delivery delay, about 1% duplicates and 0.5% corrupted records, so the watermark, deduplication and dead-letter queue have real work to do.
- `SPEED` is simulated seconds per real second (default 600, so 72 hours take about 7 minutes).
- Late, duplicate and state-size numbers on the page come from Spark's `StreamingQueryProgress`.
- The page has a 中文 / EN toggle.

## Data

The comments and danmaku come from a private research crawl. They are **not included in this repository**. Commenter IDs are hashed before they enter Kafka and usernames are never shown. Point `BILI_DATA_DIR` at the folder that holds the crawl.

## Setup

1. Install Docker Desktop and Java 17.
2. Install the Python packages:
   ```bash
   python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
   ```
3. Copy `.env.example` to `.env` and set `BILI_DATA_DIR`, `PY` and `JAVA_HOME`.
4. The Spark Kafka connector is downloaded from Maven on the first run.

## Run

Live mode (Kafka + Spark):

```bash
./run_live.sh 600
```

Then open `http://127.0.0.1:8765/replay_demo.html?live`.

Offline replay (no Kafka or Spark; precomputed by `replay_engine.py`):

```bash
python3 build_replay_demo.py BV15Z4y15751
```

Then open `replay_demo.html`.

Stop Kafka with `docker compose down`.
