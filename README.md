# Bilibili heat radar · Data Streaming Project

M2 IASO, Data Streaming, 2026–2027.

**Website:** https://wei-luke-zhang.github.io/data-streaming-project/ (GitHub Pages, from `docs/` on branch `wei`)

## Purpose

Bilibili creators and viewers only see a video's totals after the fact. This project replays the comments and danmaku (bullet comments) of Bilibili videos as a live stream and turns them into a heat radar that updates every two seconds:

- interaction counts in 10-minute event-time windows;
- "highlight" moments inside the video, from danmaku positions;
- top keywords of the last hour;
- rising and cooling alerts.

A second dashboard (`radar_multi.html`, built from `web/template_multi.html`) tracks many videos at once:

- videos enter the radar on their first event: new uploads, and older videos that are picked up midway (their history comes from the batch layer);
- a real-time heat ranking (decayed, last 3 hours) and a total heat ranking (since publish);
- an early-hit predictor that re-scores each video at 1, 2 and 6 hours after publish;
- rising topics: keyword bursts across videos.

## Repository layout

```
code/
├── run_single.sh  run_multi.sh   one-command live demos (Kafka + Spark + dashboard)
├── docker-compose.yml            Kafka broker (KRaft), localhost:9094
├── requirements.txt  .env.example
├── src/
│   ├── paths.py  replay_engine.py                shared: folders, simulated arrivals, hashing, tokens
│   ├── prepare_single.py  prepare_multi.py       batch layer: full crawl → ../data (data owner only)
│   ├── producer_single.py  producer_multi.py     replay producers → Kafka
│   ├── spark_single.py  spark_multi.py           Spark Structured Streaming jobs
│   ├── multi_core.py                             multi-video state: rankings, predictions, rising topics
│   ├── train_predictor.py                        early-hit model (logistic regression, time split)
│   └── page_single.py  page_multi.py             build the dashboards (offline replay + live shell)
├── web/
│   └── template_single.html  template_multi.html dashboard templates
└── out/                          generated, never committed: cache/model.json, live/ (Spark state),
                                  recordings/, replay_demo.html, radar_multi.html
```

`run_single.sh` and `run_multi.sh` serve `out/` as the web root.

## Architecture

```
producer_single.py ──► Kafka (Docker, localhost:9094)
                        bili.comments / bili.danmaku
                               │
spark_single.py ◄──────────────┘
  ├─ query "dlq":   from_json + validation → bad rows → bili.dead_letter
  └─ query "radar": withWatermark(15 min) + dropDuplicatesWithinWatermark(eid)
                    → foreachBatch: 10-min windows, highlights, keywords, alerts
                    → out/live/state.json  ◄── replay_demo.html?live polls every 1 s
```

- The producer sends events in simulated arrival order. It adds a random delivery delay, about 1% duplicates and 0.5% corrupted records, so the watermark, deduplication and dead-letter queue have real work to do.
- `SPEED` is simulated seconds per real second (default 600, so 72 hours take about 7 minutes).
- Late, duplicate and state-size numbers on the page come from Spark's `StreamingQueryProgress`.
- The page has a 中文 / EN toggle.

### Multi-video radar

```
prepare_multi.py   batch layer: stream set, history of late entrants, training table → ../data/
train_predictor.py logistic regression (time split) → out/cache/model.json
producer_multi.py ──► Kafka bili.multi.comments / bili.multi.danmaku (key = bvid) ──► spark_multi.py
  ├─ query "dlq":     validation → bili.multi.dead_letter
  ├─ query "radar":   watermark + dedupe → foreachBatch → multi_core.MultiRadar (provisional counts,
  │                   rankings, predictions at 1 h / 2 h / 6 h, rising topics)
  └─ query "windows": watermark + dedupe → groupBy(window(ts, 10 min), bvid), append mode
                      → final counts of closed windows replace the provisional ones
                    → out/live/multi/state.json + out/live/multi/v/<bvid>.json ◄── radar_multi.html?live
page_multi.py      same MultiRadar with a pure-Python micro-batcher → out/radar_multi.html
```

- Replay window: 14 days from 2020-02-07 (Beijing time); 95 videos (78 new, 17 late entrants).
- Heat = 2 × comments + 1 × danmaku. Real-time heat decays with a 30-minute half-life.
- The predictor re-scores each video at 1 h, 2 h and 6 h after publish. Its label uses comments only, because the danmaku archive is truncated more for popular videos; `out/cache/model.json` compares it with a volume-only model.
- Rising topics: mentions in the last 3 hours against the previous 24 hours, z = (now − base) / √(base + 1).

## Website (GitHub Pages)

The public site is https://wei-luke-zhang.github.io/data-streaming-project/, served from `docs/` on branch `wei`:

- `docs/index.html`: landing page, edited by hand.
- `docs/radar.html`: the multi-video radar, generated with no comment text and no uploader field.
- `docs/single.html`: the single-video replay, generated from a recorded Spark run (`out/recordings/spark_run.json`).

**Rule: the site is updated every time the work changes.** After any change to the pipeline, the templates or the data, run

```bash
./update_site.sh
```

It rebuilds the generated pages, commits `docs/` and pushes, and GitHub Pages updates about a minute later. Use `./update_site.sh --no-push` to rebuild without publishing. Only files listed in `.gitignore` under `docs/` are ever published.

## Data

The comments and danmaku come from a private research crawl. They are **not included in this repository** and must never be committed. Commenter and danmaku sender IDs are hashed (`replay_engine.hash_id`) and usernames are never shown.

Both partners share one Dropbox folder that holds the data and a single checkout of this repository:

```
Data Streaming Project/
├── data/                       shared inputs (not in git)
│   ├── stream_events.parquet   comments + danmaku of the 95 replay videos, 2020-02-07 to 02-20
│   ├── train_features.parquet  early features and 72 h label of 3,244 other videos (predictor training)
│   ├── videos.json             metadata of the replay videos
│   ├── single_video/<BVID>/    one video for the single-video demo (meta.json, comments, danmaku)
│   ├── music/                  984 music-zone videos with all their comments and danmaku (see music/README.md)
│   └── music_comments/         comments only: 7,146 music videos of Jan–Mar 2020 (771,654 comments) + early features of all 42,512 music videos
└── code/                       this repository (one shared checkout)
```

`src/paths.py` finds the data folder (`../data` by default; set `PROJECT_DATA_DIR` in `.env` to use another one). Only the data owner can rebuild `data/` from the full crawl, by setting `BILI_DATA_DIR` and running `src/prepare_multi.py`, `src/prepare_single.py`, `src/prepare_music.py` and `src/prepare_music_comments.py`. Everyone else uses the files as they are.

## Setup

1. Install Docker Desktop and Java 17.
2. Install the Python packages:
   ```bash
   python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
   ```
3. Copy `.env.example` to `.env` and set `PY` and `JAVA_HOME`. Leave `BILI_DATA_DIR` empty unless you hold the full crawl.
4. The Spark Kafka connector is downloaded from Maven on the first run.

Working together in the shared checkout:

- Each partner commits on their own branch (`wei`, and the partner's own); `main` receives the final version.
- Before working, switch to your branch and update it: `git switch <name> && git pull`.
- Take turns: only one partner works in `code/` at a time, and waits until Dropbox has finished syncing before running git.
- Push when you stop, so the other partner (and GitHub) sees your commits.

## Run

One video, live (Kafka + Spark):

```bash
./run_single.sh 600
```

Then open `http://127.0.0.1:8765/replay_demo.html?live`.

One video, offline (no Kafka or Spark; precomputed by `replay_engine.py`):

```bash
python3 src/page_single.py BV15Z4y15751
```

Then open `out/replay_demo.html`.

Multi-video radar, live (trains the predictor on the first run):

```bash
./run_multi.sh 2400
```

Then open `http://127.0.0.1:8766/radar_multi.html?live`. The multi-video radar uses its own topics and port, so it can run next to `run_single.sh`. `SPEED` 2400 replays 14 days in about 8.5 minutes.

Multi-video radar, offline:

```bash
python3 src/train_predictor.py && python3 src/page_multi.py
```

Then open `radar_multi.html` through a local server (`python3 -m http.server 8765 --directory out`); the file is too large for some viewers to open directly.

Stop Kafka with `docker compose down`.
