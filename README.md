# Bilibili heat radar · Data Streaming Project

M2 IASO, Data Streaming, 2026–2027.

**Website:** https://wei-luke-zhang.github.io/data-streaming-project/ (GitHub Pages, from `docs/` on branch `wei`)

## Purpose

Bilibili creators and viewers only see a video's totals after the fact. This project replays the comments of Bilibili's music zone as a live stream (Kafka → Spark Structured Streaming) and turns them into one heat radar with three levels, like a real platform's dashboard:

- **Platform:** comments per hour, active videos and uploaders, new uploads, real-time and total rankings of videos and uploaders, rising topics, and videos that just entered the radar.
- **Uploader (UP主):** heat summed over the uploader's videos, their videos on the radar, hourly activity, and their track record from earlier videos.
- **Video:** hourly comments, real-time and total heat, an early-hit probability re-scored at 1, 2 and 6 hours after publish, and keywords.

One stream feeds all three levels: each comment updates its video, the video's uploader and the platform totals. The dashboard is `radar_multi.html`, built from `web/template_multi.html`; the public copy is on the website.

A smaller single-video demo (`run_single.sh`, comments and danmaku of one video) shows the streaming basics in isolation: 10-minute windows, highlights from danmaku positions, keywords and burst alerts.

## Repository layout

```
code/
├── run_single.sh  run_multi.sh   one-command live demos (Kafka + Spark + dashboard)
├── docker-compose.yml            Kafka broker (KRaft), localhost:9094
├── requirements.txt  .env.example
├── src/
│   ├── paths.py  replay_engine.py                shared: folders, simulated arrivals, hashing, tokens
│   ├── prepare_multi.py                          batch layer for the radar: ../data/music_comments → ../data/radar
│   ├── prepare_single.py  prepare_music*.py      exports from the full crawl → ../data (data owner only)
│   ├── producer_single.py  producer_multi.py     replay producers → Kafka
│   ├── spark_single.py  spark_multi.py           Spark Structured Streaming jobs
│   ├── multi_core.py                             radar state: video, uploader and platform levels
│   ├── train_predictor.py                        early-hit model (logistic regression, time split)
│   └── page_single.py  page_multi.py             build the dashboards (offline replay + live shell)
├── web/
│   └── template_single.html  template_multi.html dashboard templates
├── docs/                         GitHub Pages site (index.html by hand, radar.html generated)
├── update_site.sh                rebuild docs/ and publish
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

### Heat radar (three levels)

```
prepare_multi.py   batch layer: replay set, uploader ids, history of older videos, training table → ../data/radar/
train_predictor.py logistic regression per horizon (time split) → out/cache/model.json
producer_multi.py ──► Kafka bili.multi.comments (key = bvid) ──► spark_multi.py
  ├─ query "dlq":       validation → bili.multi.dead_letter
  ├─ query "radar":     watermark + dedupe → foreachBatch → multi_core.MultiRadar
  │                     (video, uploader and platform state; provisional counts)
  ├─ query "windows":   watermark + dedupe → groupBy(window(ts, 10 min), bvid), append mode
  │                     → final video windows replace the provisional counts
  └─ query "uploaders": watermark + dedupe → stream-static join (bvid → uploader id)
                        → groupBy(window(ts, 1 h), uid), append mode → final uploader-hours
  → out/live/multi/state.json, v/<bvid>.json, u/<uid>.json ◄── radar_multi.html?live
page_multi.py      same MultiRadar with a pure-Python micro-batcher → out/radar_multi.html
```

- Replay window: February 2020 (29 days, Beijing time), music zone, comments only. 3,608 videos (2,277 uploaded during the month, 1,331 older ones from the 30 days before), 2,230 uploaders, 187,335 comments. Change the window with `python3 src/prepare_multi.py --start 2020-03-01 --days 31` (the export covers videos published January to March 2020).
- Heat counts comments only. Real-time heat: each comment counts 1 and its weight halves every 30 minutes. Uploader heat is the sum over the uploader's videos.
- The predictor is trained on every music-zone video with comments outside the replay period (all years, 42,512 in total): 11,868 videos published before the lookback period for training, 26,046 published after the window for testing. It re-scores each video at 1 h, 2 h and 6 h after publish; `out/cache/model.json` compares it with a model on comment volume alone, which is almost as good.
- Rising topics: mentions in the last 3 hours against the previous 24 hours, z = (now − base) / √(base + 1), z ≥ 3, in at least 3 videos.

## Website (GitHub Pages)

The public site is https://wei-luke-zhang.github.io/data-streaming-project/, served from `docs/` on branch `wei`:

- `docs/index.html`: landing page, edited by hand.
- `docs/radar.html`: the three-level radar (`python3 src/page_multi.py --public`): no comment text, and uploaders shown by a numeric id instead of their name.
- `docs/single.html`: the single-video replay, built by `src/build_pages.py` from a recorded Spark run (`out/recordings/spark_run.json`), with comment and danmaku text removed.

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
│   ├── radar/                  inputs of the radar, built by src/prepare_multi.py from music_comments/
│   │                           (videos.json, stream_events.parquet, train_features.parquet)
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

Heat radar, live (builds the batch layer and trains the predictor on the first run):

```bash
./run_multi.sh 2400
```

Then open `http://127.0.0.1:8766/radar_multi.html?live`. The radar uses its own topics and port, so it can run next to `run_single.sh`. `SPEED` 2400 replays the 29 days in about 17 minutes.

Heat radar, offline:

```bash
python3 src/prepare_multi.py && python3 src/train_predictor.py && python3 src/page_multi.py
```

Then open `radar_multi.html` through a local server (`python3 -m http.server 8765 --directory out`); the file is too large for some viewers to open directly.

Stop Kafka with `docker compose down`.
