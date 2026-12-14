"""Where the project reads and writes data.

DATA   shared inputs, one folder for both partners (default: ../data next to this code folder;
       override with PROJECT_DATA_DIR in .env). Never committed.
CACHE  this checkout's own outputs, such as the trained model (code folder/cache).
RAW    the full coauthored crawl, needed only by prepare_multi.py and prepare_single.py
       (BILI_DATA_DIR in .env; unset on machines without it).
"""
from __future__ import annotations

import os
from pathlib import Path

HERE = Path(__file__).resolve().parent

_ENV = HERE / ".env"  # local settings, see .env.example
if _ENV.exists():
    for _line in _ENV.read_text().splitlines():
        if "=" in _line and not _line.lstrip().startswith("#"):
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip("\"'"))


def _dir(value: str) -> Path:
    p = Path(value).expanduser()
    return p if p.is_absolute() else (HERE / p).resolve()


DATA = _dir(os.environ.get("PROJECT_DATA_DIR") or "../data")
CACHE = HERE / "cache"
RAW = _dir(os.environ["BILI_DATA_DIR"]) if os.environ.get("BILI_DATA_DIR") else None
CRAWL = RAW / "audience_migration_crawl/20260718" if RAW else None
MASTER = RAW / "analysis_ready/ugc_canonical_v2_20261104_r12/profile_video_master_v2.parquet" if RAW else None
SINGLE = DATA / "single_video"
