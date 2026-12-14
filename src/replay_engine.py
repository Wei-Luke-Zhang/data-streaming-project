"""Event-time replay engine for one Bilibili video.

Replays historical comments and danmaku on a simulated clock and processes them
the way a Spark Structured Streaming job would: micro-batch triggers, event-time
tumbling windows, a watermark that drops late events, dedupe, and stateful
aggregates. Pure Python so it runs without Kafka/Spark; the same logic maps
one-to-one onto the course stack later.

Only information available at simulated time t is used. Final like/reply counts
are never read (they would leak the future).
"""
from __future__ import annotations

import hashlib
import math
import random
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, field

import jieba

jieba.setLogLevel(60)

STOP = set(
    "的 了 是 我 你 他 她 它 们 这 那 就 都 也 在 有 和 啊 吧 呢 吗 哈 哈哈 哈哈哈 "
    "一 个 不 没 很 太 好 还 又 被 把 给 让 说 看 要 会 能 去 来 到 上 下 里 么 什么 "
    "怎么 这个 那个 一个 真的 就是 还是 可以 自己 没有 已经 因为 所以 但是 而且 "
    "回复 doge 呜呜 呜呜呜 啊啊啊 啊啊 嗷 哇 嘿 嘛 呀 哦 噢 诶 唉".split()
)


@dataclass
class Event:
    eid: str
    kind: str  # "comment" | "danmaku"
    event_time: int  # unix seconds (ctime)
    arrival_time: float  # simulated delivery time
    text: str
    progress_ms: int | None = None
    sender: str = ""


def simulate_arrivals(events: list[Event], seed: int = 7, dup_rate: float = 0.01) -> list[Event]:
    """Add realistic delivery delay and a few duplicates (at-least-once delivery)."""
    rng = random.Random(seed)
    out = []
    for e in events:
        u = rng.random()
        if u < 0.90:
            delay = rng.expovariate(1 / 30)  # mostly ~30 s
        elif u < 0.98:
            delay = rng.uniform(120, 600)  # 2-10 min
        else:
            delay = rng.uniform(1200, 3600)  # 20-60 min: will mostly be late
        e.arrival_time = e.event_time + delay
        out.append(e)
        if rng.random() < dup_rate:
            out.append(Event(e.eid, e.kind, e.event_time, e.arrival_time + rng.uniform(5, 300),
                             e.text, e.progress_ms, e.sender))
    out.sort(key=lambda x: x.arrival_time)
    return out


def tokens(text: str) -> list[str]:
    words = []
    for w in jieba.lcut(text):
        w = w.strip()
        if len(w) < 2 or w in STOP or w.startswith("[") or w.isdigit():
            continue
        if len(set(w)) == 1:  # 啊啊啊啊
            continue
        words.append(w)
    return words


@dataclass
class EngineConfig:
    trigger_s: int = 600  # micro-batch every 10 simulated minutes
    window_s: int = 600  # tumbling window size
    watermark_s: int = 900  # tolerate 15 min lateness
    hot_threshold: int = 60  # events in last hour to call it "rising"
    cool_threshold: int = 25
    video_duration_s: int = 333
    highlight_bin_s: int = 5


@dataclass
class EngineState:
    seen: set = field(default_factory=set)
    windows: dict = field(default_factory=lambda: defaultdict(lambda: {"comment": 0, "danmaku": 0}))
    max_event_time: int = 0
    watermark: int = 0
    totals: Counter = field(default_factory=Counter)
    senders: set = field(default_factory=set)
    late_dropped: int = 0
    dup_dropped: int = 0
    bad_dropped: int = 0
    highlight: list = field(default_factory=list)
    recent_tokens: deque = field(default_factory=deque)  # (event_time, token)
    hot: bool = False
    alerts: list = field(default_factory=list)


def run(events: list[Event], start: int, end: int, cfg: EngineConfig = EngineConfig()):
    """Yield one snapshot per trigger. `events` must be sorted by arrival_time."""
    st = EngineState()
    st.highlight = [0] * math.ceil(cfg.video_duration_s / cfg.highlight_bin_s)
    i = 0
    t = start
    while t <= end:
        t += cfg.trigger_s
        batch = []
        while i < len(events) and events[i].arrival_time <= t:
            batch.append(events[i])
            i += 1
        processed = 0
        ticker = []
        wm_at_batch_start = st.watermark
        for e in batch:
            # J1 data quality
            if not e.text or not e.text.strip():
                st.bad_dropped += 1
                continue
            if e.eid in st.seen:
                st.dup_dropped += 1
                continue
            win = e.event_time - (e.event_time - start) % cfg.window_s
            if win + cfg.window_s <= wm_at_batch_start:
                st.late_dropped += 1
                continue
            st.seen.add(e.eid)
            processed += 1
            # stateful aggregates
            st.windows[win][e.kind] += 1
            st.totals[e.kind] += 1
            st.senders.add(e.sender)
            st.max_event_time = max(st.max_event_time, e.event_time)
            if e.kind == "danmaku" and e.progress_ms is not None:
                b = min(e.progress_ms // 1000 // cfg.highlight_bin_s, len(st.highlight) - 1)
                st.highlight[b] += 1
            for w in tokens(e.text):
                st.recent_tokens.append((e.event_time, w))
            ticker.append((e.event_time, e.kind, e.text[:60]))
        st.watermark = max(st.watermark, st.max_event_time - cfg.watermark_s)

        # rolling last hour (event time) relative to processing time t
        hour = [w for w in st.windows if t - 3600 <= w < t]
        prev = [w for w in st.windows if t - 7200 <= w < t - 3600]
        last_hour = sum(st.windows[w]["comment"] + st.windows[w]["danmaku"] for w in hour)
        prev_hour = sum(st.windows[w]["comment"] + st.windows[w]["danmaku"] for w in prev)
        growth = (last_hour + 1) / (prev_hour + 1)
        while st.recent_tokens and st.recent_tokens[0][0] < t - 3600:
            st.recent_tokens.popleft()
        kw = Counter(w for _, w in st.recent_tokens).most_common(8)

        # J2 alerting with hysteresis
        if not st.hot and last_hour >= cfg.hot_threshold:
            st.hot = True
            st.alerts.append({"t": t, "type": "rising", "n": last_hour})
        elif st.hot and last_hour < cfg.cool_threshold:
            st.hot = False
            st.alerts.append({"t": t, "type": "cooling", "n": last_hour})

        ticker.sort()
        yield {
            "t": t,
            "batch_in": len(batch),
            "batch_ok": processed,
            "totals": {"comment": st.totals["comment"], "danmaku": st.totals["danmaku"]},
            "uniq_senders": len(st.senders),
            "last_hour": last_hour,
            "growth": round(growth, 2),
            "hot": st.hot,
            "watermark": st.watermark,
            "late_dropped": st.late_dropped,
            "dup_dropped": st.dup_dropped,
            "bad_dropped": st.bad_dropped,
            "keywords": kw,
            "ticker": [{"et": et, "k": k, "x": x} for et, k, x in ticker[-6:]],
            "highlight": list(st.highlight),
            "n_alerts": len(st.alerts),
        }, st


def hash_id(x: str) -> str:
    return hashlib.sha256(("psl-demo:" + str(x)).encode()).hexdigest()[:12]
