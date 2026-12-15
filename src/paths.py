"""Where the project reads and writes data.

ROOT   the code folder (repo root): .env, web/ (page templates), out/ (generated, never committed).
DATA   shared inputs, one folder for both partners (default: ../data next to the code folder;
       override with PROJECT_DATA_DIR in .env). Never committed.
RADAR  DATA/radar: batch-layer output for the radar (prepare_multi.py).
OUT    this checkout's own outputs: cache/ (trained model), live/ (Spark state the pages poll),
       recordings/, and the generated pages. Served as the web root by run_single.sh / run_multi.sh.
RAW    the full coauthored crawl, needed only by prepare_multi.py and prepare_single.py
       (BILI_DATA_DIR in .env; unset on machines without it).
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

_ENV = ROOT / ".env"  # local settings, see .env.example
if _ENV.exists():
    for _line in _ENV.read_text().splitlines():
        if "=" in _line and not _line.lstrip().startswith("#"):
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip("\"'"))


def _dir(value: str) -> Path:
    p = Path(value).expanduser()
    return p if p.is_absolute() else (ROOT / p).resolve()


DATA = _dir(os.environ.get("PROJECT_DATA_DIR") or "../data")
WEB = ROOT / "web"
OUT = ROOT / "out"
CACHE = OUT / "cache"
LIVE = OUT / "live"
RECORDINGS = OUT / "recordings"
RAW = _dir(os.environ["BILI_DATA_DIR"]) if os.environ.get("BILI_DATA_DIR") else None
CRAWL = RAW / "audience_migration_crawl/20260718" if RAW else None
MASTER = RAW / "analysis_ready/ugc_canonical_v2_20261104_r12/profile_video_master_v2.parquet" if RAW else None
SINGLE = DATA / "single_video"
RADAR = DATA / "radar"  # inputs of the multi-video radar, written by prepare_multi.py
