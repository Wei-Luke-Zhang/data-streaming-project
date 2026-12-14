"""Shared state machine for the multi-video radar.

Used by both engines so they compute the same thing:
  spark_multi.py   Kafka -> Spark (validation, DLQ, watermark, dedupe) -> MultiRadar.update per micro-batch
  page_multi.py pure-Python micro-batcher            -> MultiRadar.update per micro-batch

MultiRadar keeps, per video: 10-min windows, stream totals + batch baseline, early features,
prediction and outcome; and, across videos: rankings, rank history, rising topics, entrant feed.
"""
from __future__ import annotations

import json
import math
import re
from collections import Counter, defaultdict, deque
from pathlib import Path

from replay_engine import tokens
from train_predictor import score

from paths import CACHE, DATA  # noqa: E402

HERE = Path(__file__).resolve().parent

WINDOW_S = 600
W_COMMENT, W_DANMAKU = 2, 1  # a comment costs more effort than a danmaku
HALF_LIFE_S = 1800  # real-time heat: exponential decay, half-life 30 min
RT_HORIZON_S = 3 * 3600
RANK_LAG_S = 3600  # rank change is measured against one hour ago
TOPIC_WIN_H = 3  # rising topics: mentions in the last 3 h ...
TOPIC_BASE_H = 24  # ... against the 3-h average of the 24 h before
TOPIC_MIN_NOW = 4  # at least 4 mentions
TOPIC_MIN_VIDEOS = 2  # spread over at least 2 videos
TOPIC_MIN_Z = 2.0
TOP_N = 15
SPARK_H = 12  # sparkline: last 12 hours
HORIZONS = [1, 2, 6]  # prediction horizons (hours after publish), as in train_predictor.py


EMOTE = re.compile(r"\[[^\[\]]{1,24}\]")  # Bilibili emotes such as [热词系列_三连], [doge]
STOP_EXTRA = set(
    "时候 我们 你们 他们 知道 这样 不是 看到 感觉 还有 视频 评论 up 现在 觉得 一样 出来 起来 一下 "
    "大家 时间 不会 好像 为什么 其实 然后 如果 这么 那么 一直 只是 应该 可能 一定 东西 真是 只有 "
    "不要 喜欢 开始 看看 一次 每次 地方 这种 那种 之前 以后 以前 今天 明天 感谢 谢谢 "
    "第一 沙发 前排 板凳 二楼 三楼".split())  # "first!" replies on any new video are not a topic


def topic_tokens(text: str) -> set[str]:
    return {w for w in tokens(EMOTE.sub(" ", text or "")) if w.lower() not in STOP_EXTRA}


def load_inputs():
    videos = json.loads((DATA / "videos.json").read_text(encoding="utf-8"))
    model = json.loads((CACHE / "model.json").read_text(encoding="utf-8"))
    return videos, model


class Video:
    __slots__ = ("bvid", "meta", "late", "pub", "windows", "c", "d", "senders", "early", "scores",
                 "c_72h_stream", "entered", "pscore", "flag", "outcome", "final_w",
                 "highlight", "recent", "ticker")

    def __init__(self, meta):
        self.bvid, self.meta, self.late, self.pub = meta["bvid"], meta, bool(meta["late"]), int(meta["pub"])
        self.windows = defaultdict(lambda: [0, 0])
        self.c = self.d = 0
        self.senders = set()
        # observable features up to each horizon (hours), counted from the stream
        self.early = {h: {"c": 0, "u": set(), "rep": 0, "len": 0, "last": 0, "d": 0} for h in HORIZONS}
        self.scores = []  # [{"h", "p", "flag", "at", "src", "raw"}], one per horizon, in order
        self.final_w = set()  # windows whose counts Spark has finalized (append-mode window aggregation)
        self.c_72h_stream = 0
        self.entered = None
        self.pscore = self.flag = self.outcome = None
        dur = max(int(meta.get("duration") or 0), 1)
        self.highlight = [0] * math.ceil(dur / 5)
        self.recent = deque()  # (event_time, token) for per-video keywords
        self.ticker = deque(maxlen=6)

    def total_heat(self):
        return W_COMMENT * (self.meta["base_c"] + self.c) + W_DANMAKU * (self.meta["base_d"] + self.d)

    def rt_heat(self, t):
        h = 0.0
        top = int(t) - int(t) % WINDOW_S
        for w in range(top - RT_HORIZON_S, top + WINDOW_S, WINDOW_S):
            cd = self.windows.get(w)
            if cd:
                age = t - (w + WINDOW_S / 2)
                h += (W_COMMENT * cd[0] + W_DANMAKU * cd[1]) * 0.5 ** (max(age, 0) / HALF_LIFE_S)
        return h

    def weighted(self, lo, hi):
        """Weighted interactions in windows starting in [lo, hi)."""
        s = 0
        for w in range(lo - lo % WINDOW_S, hi, WINDOW_S):
            cd = self.windows.get(w)
            if cd and w >= lo:
                s += W_COMMENT * cd[0] + W_DANMAKU * cd[1]
        return s


class MultiRadar:
    def __init__(self, videos=None, model=None):
        if videos is None:
            videos, model = load_inputs()
        self.t0, self.t1 = videos["t0"], videos["t1"]
        self.model = model
        self.meta = {v["bvid"]: v for v in videos["videos"]}
        self.v: dict[str, Video] = {}
        self.sim_now = float(self.t0)
        self.batch_id, self.batch_ok = -1, 0
        self.entrants = deque(maxlen=10)
        self.rank_hist = deque()  # (t, {bvid: rank}) every window
        self.topic_hour = defaultdict(Counter)  # hour -> token -> mentions
        self.topic_videos = defaultdict(lambda: defaultdict(set))  # hour -> token -> {bvid}
        self.events_ok = 0
        # pipeline metrics, filled by the engine
        self.late = self.dup = self.bad = self.state_rows = 0
        self.watermark = 0
        self.input_rps = 0.0
        self._last_rank_t = None
        self.win_final = 0  # windows finalized by Spark (live mode only)
        self.win_final_upto = 0
        self.win_state_rows = 0

    # ---- per micro-batch ---------------------------------------------------------
    def update(self, rows, batch_id):
        self.batch_id, self.batch_ok = batch_id, len(rows)
        for r in rows:
            m = self.meta.get(r.bvid)
            if m is None:  # not in the batch layer: ignore (could be a new crawl target)
                continue
            v = self.v.get(r.bvid)
            if v is None:
                v = self.v[r.bvid] = Video(m)
                v.entered = float(r.sim_arrival or r.event_time)
                self.entrants.appendleft({"t": int(v.entered), "bvid": v.bvid, "type": "late" if v.late else "new"})
            et = int(r.event_time)
            self.sim_now = max(self.sim_now, float(r.sim_arrival or et))
            w = et - et % WINDOW_S
            is_c = r.kind == "comment"
            v.windows[w][0 if is_c else 1] += 1
            age = et - v.pub
            for h, acc in v.early.items():
                if 0 <= age < h * 3600:
                    if is_c:
                        acc["c"] += 1
                        acc["u"].add(r.sender)
                        acc["rep"] += bool(getattr(r, "reply", False))
                        acc["len"] += len(r.text or "")
                        acc["last"] += age >= h * 3600 * 2 // 3
                    else:
                        acc["d"] += 1
            if is_c:
                v.c += 1
                if age < self.model["label_s"]:
                    v.c_72h_stream += 1
            else:
                v.d += 1
                if r.progress_ms is not None:
                    b = min(int(r.progress_ms) // 5000, len(v.highlight) - 1)
                    v.highlight[max(b, 0)] += 1
            v.senders.add(r.sender)
            toks = topic_tokens(r.text)
            hour = et - et % 3600
            for tok in toks:
                v.recent.append((et, tok))
                self.topic_hour[hour][tok] += 1
                self.topic_videos[hour][tok].add(v.bvid)
            v.ticker.append({"et": et, "k": r.kind, "x": (r.text or "")[:60]})
            self.events_ok += 1
        self._advance()

    def final_windows(self, rows):
        """Counts of closed 10-min windows from Spark's append-mode window aggregation.
        They replace the provisional counts that update() kept for those windows."""
        n = 0
        for r in rows:
            v = self.v.get(r.bvid)
            if v is None:
                continue
            w = int(r.w_start)
            v.windows[w] = [int(r.n_comment), int(r.n_danmaku)]
            v.final_w.add(w)
            self.win_final += 1
            self.win_final_upto = max(self.win_final_upto, w + WINDOW_S)
            n += 1
        return n

    def _advance(self):
        t = self.sim_now
        model = self.model
        for v in self.v.values():
            # prediction: new videos once the first 2 h (+ watermark slack) have been seen;
            # late entrants immediately from batch features, if they are still younger than 72 h
            # re-score at each horizon (1 h, 2 h, 6 h after publish) while the video is younger than 72 h.
            # New videos: stream features, once the horizon plus 15 min of watermark slack has passed.
            # Late entrants: batch-layer features for horizons that ended before the replay started.
            if t - v.pub < model["label_s"]:
                for h in HORIZONS[len(v.scores):]:
                    end = v.pub + h * 3600
                    if v.late:
                        if end > self.t0 or "feat" not in v.meta:
                            break  # would need history the batch layer does not split at t0
                        raw, src = v.meta["feat"][str(h)], "batch"
                    elif t >= end + 900:
                        acc = v.early[h]
                        raw, src = {**acc, "u": len(acc["u"])}, "stream"
                    else:
                        break
                    hm = model["horizons"][str(h)]
                    p = score(hm, raw, v.meta, model["cats"])
                    v.scores.append({"h": h, "p": round(p, 3), "flag": p >= hm["cut"], "at": int(t), "src": src,
                                     "raw": {k: raw[k] for k in ("c", "u", "rep", "last", "d")}})
                    v.pscore, v.flag = p, p >= hm["cut"]
            if v.outcome is None and t >= v.pub + model["label_s"] and v.pscore is not None:
                c72 = v.c_72h_stream + (v.meta["base_c"] if v.late else 0)
                v.outcome = {"c72": c72, "hit": c72 >= model["label_threshold_c72h"]}
        # rank history once per window
        if self._last_rank_t is None or t - self._last_rank_t >= WINDOW_S:
            self._last_rank_t = t
            tot = sorted(self.v.values(), key=lambda v: (-v.total_heat(), v.bvid))
            self.rank_hist.append((t, {b: i for i, (b, _) in enumerate(self._rt_order(t))},
                                   {v.bvid: i for i, v in enumerate(tot)}))
            while self.rank_hist and self.rank_hist[0][0] < t - RANK_LAG_S - 2 * WINDOW_S:
                self.rank_hist.popleft()
        for v in self.v.values():
            while v.recent and v.recent[0][0] < t - 3600:
                v.recent.popleft()
        for h in [h for h in self.topic_hour if h < t - (TOPIC_WIN_H + TOPIC_BASE_H + 1) * 3600]:
            self.topic_hour.pop(h), self.topic_videos.pop(h)

    def _rt_order(self, t):
        return sorted(((b, v.rt_heat(t)) for b, v in self.v.items()), key=lambda x: (-x[1], x[0]))

    # ---- views ----------------------------------------------------------------------
    def _row(self, v, t):
        m = v.meta
        end = int(t) - int(t) % 3600 + 3600
        hours = [v.weighted(end - k * 3600, end - (k - 1) * 3600) for k in range(SPARK_H, 0, -1)]
        return {"bvid": v.bvid, "title": m["title"], "cat": m["category"], "late": v.late,
                "age_h": round((t - v.pub) / 3600, 1), "spark": hours}

    def _topics(self, t):
        """Burst detection: mentions in the last TOPIC_WIN_H hours vs the same-length average
        over the previous TOPIC_BASE_H hours, z = (now - base) / sqrt(base + 1)."""
        if t - self.t0 < (TOPIC_WIN_H + TOPIC_BASE_H) * 3600:
            return []  # the baseline needs 27 h of history first
        h_now = int(t - t % 3600)
        recent = [h_now - k * 3600 for k in range(TOPIC_WIN_H)]
        older = [h_now - k * 3600 for k in range(TOPIC_WIN_H, TOPIC_WIN_H + TOPIC_BASE_H)]
        cur, vids = Counter(), defaultdict(set)
        for h in recent:
            for tok, n in self.topic_hour.get(h, {}).items():
                cur[tok] += n
                vids[tok] |= self.topic_videos[h][tok]
        out = []
        for tok, n in cur.items():
            if n < TOPIC_MIN_NOW or len(vids[tok]) < TOPIC_MIN_VIDEOS:
                continue
            base = sum(self.topic_hour.get(h, {}).get(tok, 0) for h in older) * TOPIC_WIN_H / TOPIC_BASE_H
            z = (n - base) / math.sqrt(base + 1)
            if z >= TOPIC_MIN_Z:
                out.append({"tok": tok, "n": n, "base": round(base, 2), "z": round(z, 1),
                            "videos": sorted(vids[tok], key=lambda b: (-self.v[b].rt_heat(t), b))[:5],
                            "n_videos": len(vids[tok])})
        out.sort(key=lambda x: (-x["z"], x["tok"]))
        return out[:10]

    def snapshot(self, status="running"):
        t = self.sim_now
        order = self._rt_order(t)
        past, past_tot = next(((r, rt_) for tt, r, rt_ in reversed(self.rank_hist) if tt <= t - RANK_LAG_S), (None, None))
        rt = []
        for i, (b, h) in enumerate(order[:TOP_N]):
            row = self._row(self.v[b], t)
            row.update(rank=i + 1, heat=round(h, 1),
                       delta=None if past is None or b not in past else past[b] - i)
            rt.append(row)
        tot = sorted(self.v.values(), key=lambda v: (-v.total_heat(), v.bvid))[:TOP_N]
        total = [dict(self._row(v, t), rank=i + 1, heat=v.total_heat(), base=W_COMMENT * v.meta["base_c"] + W_DANMAKU * v.meta["base_d"],
                      delta=None if past_tot is None or v.bvid not in past_tot else past_tot[v.bvid] - i)
                 for i, v in enumerate(tot)]
        scored = [v for v in self.v.values() if v.pscore is not None]
        scored.sort(key=lambda v: (-v.pscore, v.bvid))
        pred = [dict(self._row(v, t), p=round(v.pscore, 3), flag=v.flag, src=v.scores[-1]["src"],
                     traj=[[x["h"], x["p"]] for x in v.scores], outcome=v.outcome)
                for v in sorted(scored, key=lambda v: v.outcome is not None)[:TOP_N]]  # open predictions first
        done = [v for v in scored if v.outcome is not None]
        flagged_done = [v for v in done if v.flag]
        return {
            "status": status, "t": int(t), "t0": self.t0, "t1": self.t1, "batch_id": self.batch_id,
            "batch_ok": self.batch_ok, "n_seen": len(self.v), "n_new": sum(not v.late for v in self.v.values()),
            "n_late": sum(v.late for v in self.v.values()), "n_videos": len(self.meta), "events_ok": self.events_ok,
            "last_hour": sum(c + d for v in self.v.values() for w, (c, d) in v.windows.items() if t - 3600 <= w + WINDOW_S and w <= t),
            "rt": rt, "total": total, "pred": pred, "topics": self._topics(t), "entrants": list(self.entrants),
            "pred_stats": {"scored": len(scored), "flagged": sum(bool(v.flag) for v in scored),
                           "resolved": len(done), "flagged_resolved": len(flagged_done),
                           "flagged_hit": sum(v.outcome["hit"] for v in flagged_done),
                           "hits_resolved": sum(v.outcome["hit"] for v in done),
                           "hits_caught": sum(v.outcome["hit"] and bool(v.flag) for v in done)},
            "watermark": self.watermark, "late_dropped": self.late, "dup_dropped": self.dup,
            "bad_dropped": self.bad, "input_rps": self.input_rps, "state_rows": self.state_rows,
            "win_final": self.win_final, "win_final_upto": self.win_final_upto, "win_state_rows": self.win_state_rows,
        }

    def detail(self, bvid):
        v = self.v.get(bvid)
        if v is None:
            return None
        t = self.sim_now
        m = v.meta
        series = [[w + WINDOW_S, c, d] for w, (c, d) in sorted(v.windows.items())]  # sparse: empty windows omitted
        return {"bvid": bvid, "title": m["title"], "author": m["author"], "cat": m["category"], "pub": v.pub,
                "late": v.late, "entered": int(v.entered), "duration": m["duration"], "t": int(t),
                "c": v.c, "d": v.d, "base_c": m["base_c"], "base_d": m["base_d"], "senders": len(v.senders),
                "rt_heat": round(v.rt_heat(t), 1), "total_heat": v.total_heat(), "series": series,
                "highlight": v.highlight, "keywords": sorted(Counter(w for _, w in v.recent).items(), key=lambda x: (-x[1], x[0]))[:8],
                "ticker": list(v.ticker)[::-1], "p": v.pscore, "flag": v.flag,
                "scores": v.scores, "outcome": v.outcome, "final_windows": len(v.final_w)}
