"""Shared state machine for the heat radar: one comment stream, three levels.

  platform   all of the music zone: activity, rankings, rising topics, predictions, new entrants
  uploader   per uploader (UP主): heat summed over the uploader's videos, their videos, track record
  video      per video: 10-min windows, heat, early features, hit probability, keywords

Used by both engines so they compute the same thing:
  spark_multi.py   Kafka -> Spark (validation, DLQ, watermark, dedupe) -> MultiRadar.update per micro-batch
  page_multi.py    pure-Python micro-batcher                          -> MultiRadar.update per micro-batch
"""
from __future__ import annotations

import bisect
import json
import math
import re
from collections import Counter, defaultdict, deque

from paths import CACHE, RADAR
from replay_engine import tokens
from train_predictor import score

WINDOW_S = 600
HALF_LIFE_S = 1800  # real-time heat: every comment counts 1 at its window midpoint, halved every 30 min
RANK_LAG_S = 3600  # rank change is measured against one hour ago
TOPIC_WIN_H = 3  # rising topics: mentions in the last 3 h ...
TOPIC_BASE_H = 24  # ... against the 3-h average of the 24 h before
TOPIC_MIN_NOW = 8
TOPIC_MIN_VIDEOS = 3
TOPIC_MIN_Z = 3.0
TOP_N = 15
SPARK_H = 12  # sparkline: last 12 hours
HORIZONS = [1, 2, 6]  # prediction horizons (hours after publish), as in train_predictor.py


EMOTE = re.compile(r"\[[^\[\]]{1,24}\]")  # Bilibili emotes such as [热词系列_三连], [doge]
STOP_EXTRA = set(
    "时候 我们 你们 他们 知道 这样 不是 看到 感觉 还有 视频 评论 up 现在 觉得 一样 出来 起来 一下 "
    "大家 时间 不会 好像 为什么 其实 然后 如果 这么 那么 一直 只是 应该 可能 一定 东西 真是 只有 "
    "不要 喜欢 开始 看看 一次 每次 地方 这种 那种 之前 以后 以前 今天 明天 感谢 谢谢 "
    "第一 沙发 前排 板凳 二楼 三楼 回复".split())  # "first!" replies on any new video are not a topic


def topic_tokens(text: str) -> set[str]:
    return {w for w in tokens(EMOTE.sub(" ", text or "")) if w.lower() not in STOP_EXTRA}


def decay(dt_s: float) -> float:
    return 0.5 ** (dt_s / HALF_LIFE_S)


def load_inputs():
    videos = json.loads((RADAR / "videos.json").read_text(encoding="utf-8"))
    model = json.loads((CACHE / "model.json").read_text(encoding="utf-8"))
    return videos, model


class Video:
    __slots__ = ("bvid", "meta", "uid", "late", "pub", "windows", "c", "senders", "early", "scores",
                 "c_72h_stream", "entered", "pscore", "flag", "outcome", "final_w", "h", "h_t", "words", "ticker")

    def __init__(self, meta):
        self.bvid, self.meta, self.uid = meta["bvid"], meta, meta["uid"]
        self.late, self.pub = bool(meta["late"]), int(meta["pub"])
        self.windows = defaultdict(int)  # window start -> comments
        self.c = 0
        self.senders = set()
        self.early = {h: {"c": 0, "u": set(), "rep": 0, "len": 0, "last": 0} for h in HORIZONS}
        self.scores = []  # [{"h", "p", "flag", "at", "src", "raw"}], one per horizon, in order
        self.final_w = set()  # windows whose counts Spark has finalized (append-mode window aggregation)
        self.c_72h_stream = 0
        self.entered = None
        self.pscore = self.flag = self.outcome = None
        self.h, self.h_t = 0.0, 0.0  # decayed heat, valid at time h_t
        self.words = Counter()
        self.ticker = deque(maxlen=6)

    def add_heat(self, n, at):
        """n comments counted at time at (a window midpoint)."""
        if at >= self.h_t:
            self.h = self.h * decay(at - self.h_t) + n
            self.h_t = at
        else:
            self.h += n * decay(self.h_t - at)

    def rt_heat(self, t):
        return self.h * decay(t - self.h_t)

    def total_heat(self):
        return self.meta["base_c"] + self.c


class MultiRadar:
    def __init__(self, videos=None, model=None):
        if videos is None:
            videos, model = load_inputs()
        self.t0, self.t1 = videos["t0"], videos["t1"]
        self.model = model
        self.meta = {v["bvid"]: v for v in videos["videos"]}
        self.uploaders = videos["uploaders"]
        self.pubs = sorted(v["pub"] for v in videos["videos"] if not v["late"])
        self.v: dict[str, Video] = {}
        self.by_up = defaultdict(set)  # uid -> bvids seen
        self.open = set()  # videos still younger than 72 h (prediction and outcome pending)
        self.sim_now = float(self.t0)
        self.batch_id, self.batch_ok = -1, 0
        self.entrants = deque(maxlen=10)
        self.rank_hist = deque()  # (t, {bvid: rank} rt, {bvid: rank} total, {uid: rank} rt, {uid: rank} total)
        self.pwin = defaultdict(int)  # platform: window start -> comments
        self.pwin_v = defaultdict(set)  # platform: window start -> videos with a comment
        self.topic_hour = defaultdict(Counter)  # hour -> token -> mentions
        self.topic_videos = defaultdict(lambda: defaultdict(set))  # hour -> token -> {bvid}
        self.up_final = defaultdict(dict)  # uid -> hour start -> comments (Spark "uploaders" query)
        self.events_ok = 0
        # pipeline metrics, filled by the engine
        self.late = self.dup = self.bad = self.state_rows = 0
        self.watermark = 0
        self.input_rps = 0.0
        self._last_rank_t = None
        self.win_final = self.win_final_upto = self.win_state_rows = 0
        self.up_final_n = self.up_final_upto = self.up_state_rows = 0

    # ---- per micro-batch ---------------------------------------------------------
    def update(self, rows, batch_id):
        self.batch_id, self.batch_ok = batch_id, len(rows)
        label_s = self.model["label_s"]
        for r in rows:
            m = self.meta.get(r.bvid)
            if m is None or r.kind != "comment":  # not in the batch layer: ignore (could be a new crawl target)
                continue
            v = self.v.get(r.bvid)
            if v is None:
                v = self.v[r.bvid] = Video(m)
                v.entered = float(r.sim_arrival or r.event_time)
                self.by_up[v.uid].add(v.bvid)
                if v.entered - v.pub < label_s:
                    self.open.add(v.bvid)
                self.entrants.appendleft({"t": int(v.entered), "bvid": v.bvid, "type": "late" if v.late else "new"})
            et = int(r.event_time)
            self.sim_now = max(self.sim_now, float(r.sim_arrival or et))
            w = et - et % WINDOW_S
            v.windows[w] += 1
            v.add_heat(1, w + WINDOW_S / 2)
            self.pwin[w] += 1
            self.pwin_v[w].add(v.bvid)
            age = et - v.pub
            for h, acc in v.early.items():
                if 0 <= age < h * 3600:
                    acc["c"] += 1
                    acc["u"].add(r.sender)
                    acc["rep"] += bool(getattr(r, "reply", False))
                    acc["len"] += len(r.text or "")
                    acc["last"] += age >= h * 3600 * 2 // 3
            v.c += 1
            if age < label_s:
                v.c_72h_stream += 1
            v.senders.add(r.sender)
            toks = topic_tokens(r.text)
            hour = et - et % 3600
            for tok in toks:
                v.words[tok] += 1
                self.topic_hour[hour][tok] += 1
                self.topic_videos[hour][tok].add(v.bvid)
            v.ticker.append({"et": et, "x": (r.text or "")[:60]})
            self.events_ok += 1
        self._advance()

    def final_windows(self, rows):
        """Counts of closed 10-min windows from Spark's append-mode window aggregation.
        They replace the provisional counts that update() kept for those windows."""
        for r in rows:
            v = self.v.get(r.bvid)
            if v is None:
                continue
            w, n = int(r.w_start), int(r.n_comment)
            diff = n - v.windows.get(w, 0)
            if diff:
                v.windows[w] = n
                v.add_heat(diff, w + WINDOW_S / 2)
                self.pwin[w] += diff
            v.final_w.add(w)
            self.win_final += 1
            self.win_final_upto = max(self.win_final_upto, w + WINDOW_S)

    def final_uploaders(self, rows):
        """Hourly comments per uploader from Spark's stream-static join + window aggregation."""
        for r in rows:
            self.up_final[r.uid][int(r.h_start)] = int(r.n_comment)
            self.up_final_n += 1
            self.up_final_upto = max(self.up_final_upto, int(r.h_start) + 3600)

    def _advance(self):
        t = self.sim_now
        model = self.model
        for b in list(self.open):
            v = self.v[b]
            # re-score at each horizon (1 h, 2 h, 6 h after publish) while the video is younger than 72 h.
            # New videos: stream features, once the horizon plus 15 min of watermark slack has passed.
            # Late entrants: batch-layer features for horizons that ended before the replay started.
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
                                 "raw": {k: raw[k] for k in ("c", "u", "rep", "last")}})
                v.pscore, v.flag = p, p >= hm["cut"]
            if t >= v.pub + model["label_s"]:
                if v.pscore is not None:
                    c72 = v.c_72h_stream + (v.meta["base_c"] if v.late else 0)
                    v.outcome = {"c72": c72, "hit": c72 >= model["label_threshold_c72h"]}
                self.open.discard(b)
        # rank history once per window
        if self._last_rank_t is None or t - self._last_rank_t >= WINDOW_S:
            self._last_rank_t = t
            vrt = self._rt_order(t)
            vtot = sorted(self.v.values(), key=lambda v: (-v.total_heat(), v.bvid))
            urt, utot = self._up_order(t)
            self.rank_hist.append((t, {b: i for i, (b, _) in enumerate(vrt)}, {v.bvid: i for i, v in enumerate(vtot)},
                                   {u: i for i, (u, _) in enumerate(urt)}, {u: i for i, (u, _) in enumerate(utot)}))
            while self.rank_hist and self.rank_hist[0][0] < t - RANK_LAG_S - 2 * WINDOW_S:
                self.rank_hist.popleft()
        for h in [h for h in self.topic_hour if h < t - (TOPIC_WIN_H + TOPIC_BASE_H + 1) * 3600]:
            self.topic_hour.pop(h), self.topic_videos.pop(h)

    def _rt_order(self, t):
        return sorted(((b, v.rt_heat(t)) for b, v in self.v.items()), key=lambda x: (-x[1], x[0]))

    def _up_order(self, t):
        rt, tot = defaultdict(float), defaultdict(int)
        for v in self.v.values():
            rt[v.uid] += v.rt_heat(t)
            tot[v.uid] += v.total_heat()
        return (sorted(rt.items(), key=lambda x: (-x[1], x[0])), sorted(tot.items(), key=lambda x: (-x[1], x[0])))

    # ---- views ----------------------------------------------------------------------
    def _spark(self, windows, t):
        end = int(t) - int(t) % 3600 + 3600
        out = [0] * SPARK_H
        for w, n in windows.items():
            k = (end - w - 1) // 3600
            if 0 <= k < SPARK_H:
                out[SPARK_H - 1 - k] += n
        return out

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

    def snapshot(self, status="running", spark=False):
        """spark=True adds a 12-hour sparkline to each video row."""
        t = self.sim_now
        past = next((r for r in reversed(self.rank_hist) if r[0] <= t - RANK_LAG_S), None)
        delta = lambda i, key, k: None if past is None or key not in past[k] else past[k][key] - i  # noqa: E731
        vrt = self._rt_order(t)[:TOP_N]
        vtot = sorted(self.v.values(), key=lambda v: (-v.total_heat(), v.bvid))[:TOP_N]
        urt, utot = self._up_order(t)

        def vrow(b, heat, i, k):
            r = {"b": b, "heat": round(heat, 1), "d": delta(i, b, k)}
            if spark:
                r["spark"] = self._spark(self.v[b].windows, t)
            return r

        def urow(u, heat, i, k):
            vs = self.by_up[u]
            return {"u": u, "heat": round(heat, 1), "d": delta(i, u, k), "nv": len(vs),
                    "flag": sum(bool(self.v[b].flag) for b in vs),
                    "top": max(vs, key=lambda b: (self.v[b].rt_heat(t), b))}

        scored = sorted((v for v in self.v.values() if v.pscore is not None), key=lambda v: (-v.pscore, v.bvid))
        pred = [{"b": v.bvid, "p": round(v.pscore, 3), "flag": v.flag, "src": v.scores[-1]["src"],
                 "traj": [[x["h"], x["p"]] for x in v.scores], "outcome": v.outcome}
                for v in sorted(scored, key=lambda v: v.outcome is not None)[:TOP_N]]  # open predictions first
        done = [v for v in scored if v.outcome is not None]
        flagged_done = [v for v in done if v.flag]
        last6 = [w for w in self.pwin if t - 3600 <= w + WINDOW_S and w <= t]
        act = set().union(*(self.pwin_v[w] for w in last6)) if last6 else set()
        return {
            "status": status, "t": int(t), "t0": self.t0, "t1": self.t1, "batch_id": self.batch_id,
            "batch_ok": self.batch_ok, "n_seen": len(self.v), "n_new": sum(not v.late for v in self.v.values()),
            "n_late": sum(v.late for v in self.v.values()), "n_videos": len(self.meta), "n_up": len(self.by_up),
            "events_ok": self.events_ok, "last_hour": sum(self.pwin[w] for w in last6),
            "act_v": len(act), "act_u": len({self.v[b].uid for b in act}),
            "new24": bisect.bisect_right(self.pubs, t) - bisect.bisect_right(self.pubs, t - 86400),
            "rt": [vrow(b, h, i, 1) for i, (b, h) in enumerate(vrt)],
            "total": [vrow(v.bvid, v.total_heat(), i, 2) for i, v in enumerate(vtot)],
            "urt": [urow(u, h, i, 3) for i, (u, h) in enumerate(urt[:TOP_N])],
            "utotal": [urow(u, h, i, 4) for i, (u, h) in enumerate(utot[:TOP_N])],
            "pred": pred, "topics": self._topics(t), "entrants": list(self.entrants),
            "pred_stats": {"scored": len(scored), "flagged": sum(bool(v.flag) for v in scored),
                           "resolved": len(done), "flagged_resolved": len(flagged_done),
                           "flagged_hit": sum(v.outcome["hit"] for v in flagged_done),
                           "hits_resolved": sum(v.outcome["hit"] for v in done),
                           "hits_caught": sum(v.outcome["hit"] and bool(v.flag) for v in done)},
            "watermark": self.watermark, "late_dropped": self.late, "dup_dropped": self.dup,
            "bad_dropped": self.bad, "input_rps": self.input_rps, "state_rows": self.state_rows,
            "win_final": self.win_final, "win_final_upto": self.win_final_upto, "win_state_rows": self.win_state_rows,
            "up_final": self.up_final_n, "up_final_upto": self.up_final_upto, "up_state_rows": self.up_state_rows,
        }

    def platform_hourly(self):
        """Comments per hour since the start of the window (platform activity chart, live mode)."""
        n = max(0, int((self.sim_now - self.t0) // 3600) + 1)
        out = [0] * n
        for w, c in self.pwin.items():
            k = (w - self.t0) // 3600
            if 0 <= k < n:
                out[k] += c
        return out

    def detail(self, bvid, ticker=True):
        """Video level. Windows are [index from t0 in 10-min steps, comments]."""
        v = self.v.get(bvid)
        if v is None:
            return None
        t = self.sim_now
        d = {"b": bvid, "uid": v.uid, "entered": int(v.entered), "t": int(t), "c": v.c, "senders": len(v.senders),
             "rt_heat": round(v.rt_heat(t), 2), "total_heat": v.total_heat(),
             "win": [[(w - self.t0) // WINDOW_S, n] for w, n in sorted(v.windows.items())],
             "words": sorted(v.words.items(), key=lambda x: (-x[1], x[0]))[:10],
             "p": v.pscore, "flag": v.flag, "scores": v.scores, "outcome": v.outcome, "final_windows": len(v.final_w)}
        if ticker:
            d["ticker"] = list(v.ticker)[::-1]
        return d

    def uploader(self, uid):
        """Uploader level (live mode): their videos and hourly comments, final where Spark has closed the hour."""
        vs = self.by_up.get(uid)
        if not vs:
            return None
        t = self.sim_now
        hours = defaultdict(int)
        for b in vs:
            for w, n in self.v[b].windows.items():
                hours[w - w % 3600] += n
        hours.update(self.up_final.get(uid, {}))
        rows = [{"b": b, "rt": round(self.v[b].rt_heat(t), 2), "tot": self.v[b].total_heat(), "c": self.v[b].c,
                 "p": self.v[b].pscore, "flag": self.v[b].flag, "outcome": self.v[b].outcome} for b in vs]
        rows.sort(key=lambda r: (-r["rt"], -r["tot"], r["b"]))
        return {"u": uid, "t": int(t), "videos": rows, "final_hours": len(self.up_final.get(uid, {})),
                "hourly": [[(h - self.t0) // 3600, n] for h, n in sorted(hours.items())]}
