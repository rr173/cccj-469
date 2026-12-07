#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
科技馆共享彩灯 / 讲解触发模拟后端（Python + SQLite + 纯标准库 HTTP）

纯数据模拟，不连接任何设备。所有时间均为整数毫秒，服务器使用虚拟时钟
（POST /clock 推进），便于确定性演示。

模型与需求逐条对应：
 1. 展台(booth)登记可见区域(zone)与场景(scene)；场景序列由多路灯在各自
    整数毫秒时刻改变到指定亮级（scene_actions: at_ms -> level）。
 2. 共享同一区域的灯亮级叠加，达到馆方阈值 threshold 才算亮。
 3. 任一区域在任意连续 window_ms 窗口内的亮时长不得超过 max_lit_ms；
    窗口可跨场景，历史一并计算。
 4. 每个已发动作携带实际生效时刻的闭区间 [lo_ms, hi_ms]；控制员回执携带
    真实生效毫秒 confirmed_ms；网络收到回执的时刻 received_at_ms 仅存档，
    不参与亮度计算。
 5. 未收到回执时保守考虑区间内每一个可能生效时刻：同一路灯的动作按发送
    次序生效（sent_seq），先做单调钳制，动作 k 在 [lo_k, hi_{k+1}) 内都可能
    是当前生效动作，每一时刻取所有可能亮级的最大值（保守包络）。
 6. 超过预计区间(hi_ms)仍无回执 -> 区域进入“待核”，禁止新点亮，
    直到现场确认（POST /zones/{id}/site-confirm）。
 7. 临时人工接管只能从实际亮级与近窗历史接起：系统状态只由已发动作与
    回执推导，从不从旧计划虚构灯已灭。接管期间普通触发一律 409，不会
    悄悄推进已冻结场景；结束后可从尚未播放的首段重新预演(resume)，
    已确认段不能重演。
 8. 窗口已超的实际反馈仍记录并单独标记(flagged=1)，在窗口消解出足够
    安全时间前禁止新点亮（earliest_start 自动给出还需等待的毫秒数）。
"""
import json
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

INF = 10 ** 18

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS zones (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE,
  threshold INTEGER NOT NULL,      -- 馆方给定亮级阈值：叠加后达到才算亮
  window_ms INTEGER NOT NULL,      -- 连续时间窗长度
  max_lit_ms INTEGER NOT NULL      -- 窗内允许的最大亮时长
);
CREATE TABLE IF NOT EXISTS lights (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE,
  zone_id INTEGER NOT NULL REFERENCES zones(id),
  ack_slack_ms INTEGER NOT NULL DEFAULT 500  -- 动作生效闭区间宽度（预计回执滞后）
);
CREATE TABLE IF NOT EXISTS booths (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS booth_zones (   -- 展台登记的可见区域
  booth_id INTEGER NOT NULL REFERENCES booths(id),
  zone_id INTEGER NOT NULL REFERENCES zones(id),
  PRIMARY KEY (booth_id, zone_id)
);
CREATE TABLE IF NOT EXISTS scenes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  booth_id INTEGER NOT NULL REFERENCES booths(id),
  name TEXT NOT NULL,
  duration_ms INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'idle'  -- idle/playing/frozen/partial/done
);
CREATE TABLE IF NOT EXISTS scene_actions (  -- 场景序列：各自时刻 -> 指定亮级
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  scene_id INTEGER NOT NULL REFERENCES scenes(id),
  seq INTEGER NOT NULL,
  light_id INTEGER NOT NULL REFERENCES lights(id),
  at_ms INTEGER NOT NULL,
  level INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS issued_actions ( -- 每个已发动作
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  light_id INTEGER NOT NULL REFERENCES lights(id),
  level INTEGER NOT NULL,
  lo_ms INTEGER NOT NULL,            -- 实际生效时刻闭区间下界
  hi_ms INTEGER NOT NULL,            -- 实际生效时刻闭区间上界
  sent_seq INTEGER NOT NULL,         -- 同一路动作按发送次序生效
  source TEXT NOT NULL,              -- scene / takeover
  scene_id INTEGER,
  scene_action_id INTEGER,
  status TEXT NOT NULL DEFAULT 'pending',  -- pending/confirmed/cancelled
  confirmed_ms INTEGER,              -- 回执携带的真实生效毫秒（用于亮度计算）
  received_at_ms INTEGER,            -- 网络收到回执的时刻（仅存档，不参与亮度计算）
  flagged INTEGER NOT NULL DEFAULT 0,-- 窗口已超的实际反馈：单独标记
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS takeover (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  started_ms INTEGER NOT NULL,
  ended_ms INTEGER,
  active INTEGER NOT NULL DEFAULT 1
);
"""


# ---------------------------------------------------------------- 核心算法

def clamp_monotone(actions):
    """同一路灯动作按发送次序生效：对生效闭区间做单调钳制。
    返回 (los, his)，保证 lo 非降、hi 非降、lo_k <= hi_k。
    若现实突破预计区间（如迟到的回执），保守放宽上界。"""
    n = len(actions)
    los = [0] * n
    cur = -INF
    for i, a in enumerate(actions):
        cur = max(cur, a["lo_ms"])
        los[i] = cur
    his = [0] * n
    cur = INF
    for i in range(n - 1, -1, -1):
        cur = min(cur, actions[i]["hi_ms"])
        his[i] = cur
    for i in range(n):
        if his[i] < los[i]:
            his[i] = los[i]
    return los, his


def envelope_pieces(actions, t_from, t_to, base_level=0):
    """保守包络：未回执动作可能在闭区间 [lo,hi] 内任意时刻生效。
    动作 k 在 [lo_k, hi_{{k+1}}) 内可能是当前生效动作；基础亮级作用于 (-inf, hi_0)。
    返回 [(start, end, max_level)]：每段给出该时刻所有可能亮级的最大值。"""
    n = len(actions)
    if n == 0:
        return [(t_from, t_to, base_level)] if t_from < t_to else []
    los, his = clamp_monotone(actions)
    events = {}

    def ev(t, sign, lv):
        events.setdefault(t, []).append((sign, lv))

    s0, e0 = t_from, min(his[0], t_to)
    if s0 < e0:
        ev(s0, +1, base_level)
        ev(e0, -1, base_level)
    for k in range(n):
        s = max(los[k], t_from)
        e = min(his[k + 1] if k + 1 < n else INF, t_to)
        if s < e:
            ev(s, +1, actions[k]["level"])
            ev(e, -1, actions[k]["level"])
    pieces = []
    active = []
    prev = t_from
    for t in sorted(events):
        if prev < t:
            pieces.append((prev, t, max(active) if active else base_level))
        for sign, lv in events[t]:
            if sign == +1:
                active.append(lv)
            else:
                active.remove(lv)
        prev = t
    if prev < t_to:
        pieces.append((prev, t_to, max(active) if active else base_level))
    return pieces


def merge_segs(segs):
    out = []
    for s, e in sorted(segs):
        if out and s <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], e))
        else:
            out.append((s, e))
    return out


def zone_lit_segments(conn, zone_id, t_from, t_to, extras=None, only_confirmed=False):
    """区域“可能亮”时间段：各灯保守包络的最大亮级叠加，达到阈值才算亮。
    extras: {light_id: [(lo_ms, hi_ms, level)]} 追加在已发动作之后（发送次序更靠后）。
    only_confirmed=True 时只用已确认回执（真实生效毫秒）重建实际历史。"""
    thr = conn.execute("SELECT threshold FROM zones WHERE id=?", (zone_id,)).fetchone()["threshold"]
    lights = conn.execute("SELECT id FROM lights WHERE zone_id=?", (zone_id,)).fetchall()
    per_light = []
    for row in lights:
        lid = row["id"]
        if only_confirmed:
            rows = conn.execute(
                "SELECT level, confirmed_ms AS lo_ms, confirmed_ms AS hi_ms FROM issued_actions "
                "WHERE light_id=? AND status='confirmed' ORDER BY sent_seq", (lid,)).fetchall()
        else:
            # 已确认动作的不确定区间坍缩为回执携带的真实生效毫秒；
            # 未回执动作仍保守使用预计闭区间
            rows = conn.execute(
                "SELECT level, COALESCE(confirmed_ms, lo_ms) AS lo_ms, "
                "COALESCE(confirmed_ms, hi_ms) AS hi_ms FROM issued_actions "
                "WHERE light_id=? AND status IN ('pending','confirmed') ORDER BY sent_seq", (lid,)).fetchall()
        acts = [dict(level=r["level"], lo_ms=r["lo_ms"], hi_ms=r["hi_ms"]) for r in rows]
        if extras and lid in extras:
            for lo, hi, lv in extras[lid]:
                acts.append(dict(level=lv, lo_ms=lo, hi_ms=hi))
        per_light.append(envelope_pieces(acts, t_from, t_to))
    times = {t_from, t_to}
    for pieces in per_light:
        for s, e, _ in pieces:
            times.add(s)
            times.add(e)
    ts = sorted(times)
    segs = []
    idx = [0] * len(per_light)
    for i in range(len(ts) - 1):
        a, b = ts[i], ts[i + 1]
        if a >= b:
            continue
        total = 0
        for li, pieces in enumerate(per_light):
            j = idx[li]
            while j < len(pieces) and pieces[j][1] <= a:
                j += 1
            idx[li] = j
            if j < len(pieces) and pieces[j][0] <= a < pieces[j][1]:
                total += pieces[j][2]
        if total >= thr:
            segs.append((a, b))
    return merge_segs(segs)


def lit_between(segs, x, y):
    return sum(max(0, min(e, y) - max(s, x)) for s, e in segs)


def max_lit_in_windows(segs, W, s_lo, s_hi, min_end=-INF, max_end=INF):
    """所有起点在 [s_lo, s_hi] 且 min_end < 右端 <= max_end 的连续窗口中，最大亮时长。
    亮时长关于窗口起点分段线性，最大值只出现在亮段边界及其 -W 平移处。"""
    if s_hi < s_lo:
        return 0, None
    cands = {s_lo}
    for s, e in segs:
        for c in (s, e, s - W, e - W):
            if s_lo <= c <= s_hi:
                cands.add(c)
    best, best_x = -1, None
    for x in sorted(cands):
        if x + W <= min_end or x + W > max_end:
            continue
        v = lit_between(segs, x, x + W)
        if v > best:
            best, best_x = v, x
    return max(best, 0), best_x


def current_window_drain(segs, W, max_lit, now):
    """当前窗口 [t-W, t] 的亮时长降到 max_lit 以下的最早时刻 t >= now。"""
    cands = {now}
    for s, e in segs:
        for c in (s, e, s + W, e + W):
            if c >= now:
                cands.add(c)
    for t in sorted(cands):
        if lit_between(segs, t - W, t) <= max_lit:
            return t
    return None


def evaluate_plan(conn, zone_ids, extras_rel, S, now, end_margin=INF):
    """若新动作于绝对时刻 S+rel 下发（生效闭区间 [S+rel, S+rel+slack]），
    检查所有涉及区域：凡包含新亮（窗口右端 > S）且右端不超过 S+end_margin 的
    连续窗口，亮时长均 <= 上限。
    end_margin=INF 用于场景触发：场景自带完整灭灯序列，包络有界，需对全部
    未来窗口负责（若场景以“开”收尾导致包络无界，则判不可行）。
    有限 end_margin 用于接管手动动作：只对近窗（历史+自身生效区间）负责，
    持续占用窗口由后续动作的近窗检查、待核与越限标记兜底。
    返回 (ok, 违规详情)。"""
    max_end = S + end_margin
    for zid in zone_ids:
        z = conn.execute("SELECT * FROM zones WHERE id=?", (zid,)).fetchone()
        W = z["window_ms"]
        ex = extras_rel.get(zid, {})
        extras_abs = {lid: [(S + at, S + at + slack, lv) for (at, lv, slack) in acts]
                      for lid, acts in ex.items()}
        span = max((at + slack for acts in ex.values() for (at, lv, slack) in acts), default=0)
        horizon = S + span + 1
        t0 = now - W
        segs = zone_lit_segments(conn, zid, t0, horizon + W, extras_abs)
        lit, wx = max_lit_in_windows(segs, W, t0, horizon, min_end=S, max_end=max_end)
        if lit > z["max_lit_ms"]:
            return False, {"zone_id": zid, "zone": z["name"], "lit_ms": lit,
                           "max_lit_ms": z["max_lit_ms"], "window_start_ms": wx}
    return True, None


def earliest_start(conn, zone_ids, extras_rel, now, end_margin=INF):
    """普通演示本地触发的预检：最早可开场时刻 S >= now（不满足窗口约束时给出等待）。
    候选点取历史亮段边界与场景亮段边界的对齐时刻，再对首个通过点二分精化；
    返回值一定经过完整窗口检查（安全），最坏情况仅比理论最早略保守。"""
    cand = {now}
    far_hi = now
    max_W = 0
    for zid in zone_ids:
        z = conn.execute("SELECT * FROM zones WHERE id=?", (zid,)).fetchone()
        W = z["window_ms"]
        max_W = max(max_W, W)
        ex = extras_rel.get(zid, {})
        span = max((at + slack for acts in ex.values() for (at, lv, slack) in acts), default=0)
        row = conn.execute(
            "SELECT MAX(hi_ms) m FROM issued_actions ia JOIN lights l ON l.id=ia.light_id "
            "WHERE l.zone_id=? AND ia.status IN ('pending','confirmed')", (zid,)).fetchone()
        hi_max = row["m"] if row["m"] is not None else now
        far_hi = max(far_hi, hi_max)
        hist_horizon = max(now + W + span + 1, hi_max + 1)
        hist = zone_lit_segments(conn, zid, now - W, hist_horizon)
        hbs = {x for seg in hist for x in seg}
        scs = {0}
        for acts in ex.values():
            for (at, lv, slack) in acts:
                scs.add(at)
                scs.add(at + slack)
        for hb in hbs:
            for sc in scs:
                cand.add(hb - sc)
                cand.add(hb + W - sc)
                cand.add(hb - W - sc)
        td = current_window_drain(hist, W, z["max_lit_ms"], now)
        if td is not None:
            cand.add(td)
    cand.add(far_hi + max_W + 1)  # 历史彻底排出所有窗口之外
    prev = None
    for S in sorted(c for c in cand if c >= now):
        ok, _ = evaluate_plan(conn, zone_ids, extras_rel, S, now, end_margin)
        if ok:
            if prev is not None and S - prev > 1:
                a, b = prev, S  # a 不通过，b 通过
                while b - a > 1:
                    m = (a + b) // 2
                    ok_m, _ = evaluate_plan(conn, zone_ids, extras_rel, m, now, end_margin)
                    if ok_m:
                        b = m
                    else:
                        a = m
                return b
            return S
        prev = S
    return None  # 场景自身越限，或当前窗口已超且无法消解


# ---------------------------------------------------------------- 应用层

class ApiError(Exception):
    def __init__(self, status, code, message, **extra):
        super().__init__(message)
        self.status = status
        self.payload = {"error": code, "message": message, **extra}


class App:
    def __init__(self, db_path):
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.lock = threading.RLock()
        if self._meta("now") is None:
            self._set_meta("now", 0)

    # ---- 基础 ----
    def _meta(self, key):
        r = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return r["value"] if r else None

    def _set_meta(self, key, value):
        self.conn.execute("INSERT INTO meta(key,value) VALUES(?,?) "
                          "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                          (key, str(value)))
        self.conn.commit()

    def now(self):
        return int(self._meta("now"))

    def _zone(self, zid):
        z = self.conn.execute("SELECT * FROM zones WHERE id=?", (zid,)).fetchone()
        if not z:
            raise ApiError(404, "no_such_zone", f"区域 {zid} 不存在")
        return z

    def _light(self, ident):
        if isinstance(ident, int) or (isinstance(ident, str) and ident.isdigit()):
            r = self.conn.execute("SELECT * FROM lights WHERE id=?", (int(ident),)).fetchone()
        else:
            r = self.conn.execute("SELECT * FROM lights WHERE name=?", (ident,)).fetchone()
        if not r:
            raise ApiError(404, "no_such_light", f"灯 {ident} 不存在")
        return r

    def takeover_active(self):
        return self.conn.execute("SELECT id FROM takeover WHERE active=1").fetchone() is not None

    # ---- 安全状态（惰性计算，随虚拟时钟推进自动生效）----
    def overdue_actions(self, zone_id, now):
        """超过预计区间 hi_ms 仍无回执的动作 -> 区域待核。"""
        return self.conn.execute(
            "SELECT ia.* FROM issued_actions ia JOIN lights l ON l.id=ia.light_id "
            "WHERE l.zone_id=? AND ia.status='pending' AND ia.hi_ms < ?",
            (zone_id, now)).fetchall()

    def unconfirmed_offs(self, zone_ids, now):
        """尚未确认灭灯：亮级较前一路动作降低、可能已生效(lo<=now)但仍无回执的动作。
        尚未到达生效区间的未来计划灭灯不在此列（由保守窗口检查覆盖）。"""
        res = []
        for zid in zone_ids:
            for l in self.conn.execute("SELECT * FROM lights WHERE zone_id=?", (zid,)).fetchall():
                acts = self.conn.execute(
                    "SELECT * FROM issued_actions WHERE light_id=? AND status IN ('pending','confirmed') "
                    "ORDER BY sent_seq", (l["id"],)).fetchall()
                prev = 0
                for a in acts:
                    if a["status"] == "pending" and a["level"] < prev and a["lo_ms"] <= now:
                        res.append(dict(a))
                    prev = a["level"]
        return res

    def guard_zone(self, zone_ids, now, will_light):
        """新点亮前的硬性门禁：待核 / 未确认灭灯。"""
        for zid in zone_ids:
            od = self.overdue_actions(zid, now)
            if od:
                z = self._zone(zid)
                raise ApiError(409, "pending_verification",
                               f"区域「{z['name']}」进入待核：超过预计区间未收到回执，"
                               f"禁止新点亮，直到现场确认",
                               zone_id=zid, overdue_action_ids=[a["id"] for a in od])
        if will_light:
            offs = self.unconfirmed_offs(zone_ids, now)
            if offs:
                raise ApiError(409, "unconfirmed_off",
                               "灭灯回执尚未确认：不能虚构灯已灭，需等待回执或现场确认",
                               wait_until_ms=max(a["hi_ms"] for a in offs),
                               pending_off_action_ids=[a["id"] for a in offs])

    def zone_confirmed_excess(self, zone_id, now):
        """用已确认回执重建实际历史，检查已经完全过去的窗口（右端<=now）是否已超。
        未来窗口不做定论（灭灯回执可能随后到达）。"""
        z = self._zone(zone_id)
        W = z["window_ms"]
        row = self.conn.execute(
            "SELECT MIN(confirmed_ms) m FROM issued_actions ia JOIN lights l ON l.id=ia.light_id "
            "WHERE l.zone_id=? AND ia.status='confirmed'", (zone_id,)).fetchone()
        t0 = (row["m"] if row["m"] is not None else now) - W
        segs = zone_lit_segments(self.conn, zone_id, t0, now, only_confirmed=True)
        lit, wx = max_lit_in_windows(segs, W, t0, now - W)
        return lit, wx, z["max_lit_ms"]

    def action_excess(self, zone_id, eff, now):
        """该动作是否落在越限窗口内：存在包含其真实生效时刻 eff、且已完全过去
        （右端<=now）的窗口，亮时长超过上限。用于把越限单独标记到责任动作。"""
        z = self._zone(zone_id)
        W = z["window_ms"]
        segs = zone_lit_segments(self.conn, zone_id, eff - W, now, only_confirmed=True)
        lit, _ = max_lit_in_windows(segs, W, eff - W, min(eff, now - W))
        return lit > z["max_lit_ms"]

    def refresh_scene(self, scene_id):
        total = self.conn.execute("SELECT COUNT(*) c FROM scene_actions WHERE scene_id=?",
                                  (scene_id,)).fetchone()["c"]
        conf = self.conn.execute(
            "SELECT COUNT(DISTINCT scene_action_id) c FROM issued_actions "
            "WHERE scene_id=? AND status='confirmed'", (scene_id,)).fetchone()["c"]
        if total > 0 and conf >= total:
            self.conn.execute("UPDATE scenes SET status='done' WHERE id=?", (scene_id,))
            self.conn.commit()

    # ---- 注册 ----
    def create_zone(self, b):
        for k in ("name", "threshold", "window_ms", "max_lit_ms"):
            if k not in b:
                raise ApiError(400, "bad_request", f"缺少字段 {k}")
        if not (0 < int(b["max_lit_ms"]) <= int(b["window_ms"])):
            raise ApiError(400, "bad_request", "需要 0 < max_lit_ms <= window_ms")
        cur = self.conn.execute(
            "INSERT INTO zones(name,threshold,window_ms,max_lit_ms) VALUES(?,?,?,?)",
            (b["name"], int(b["threshold"]), int(b["window_ms"]), int(b["max_lit_ms"])))
        self.conn.commit()
        return {"id": cur.lastrowid}

    def create_light(self, b):
        z = self.conn.execute("SELECT * FROM zones WHERE name=?", (b["zone"],)).fetchone()
        if not z:
            raise ApiError(404, "no_such_zone", f"区域 {b.get('zone')} 不存在")
        cur = self.conn.execute(
            "INSERT INTO lights(name,zone_id,ack_slack_ms) VALUES(?,?,?)",
            (b["name"], z["id"], int(b.get("ack_slack_ms", 500))))
        self.conn.commit()
        return {"id": cur.lastrowid}

    def create_booth(self, b):
        cur = self.conn.execute("INSERT INTO booths(name) VALUES(?)", (b["name"],))
        bid = cur.lastrowid
        for zn in b.get("zones", []):
            z = self.conn.execute("SELECT * FROM zones WHERE name=?", (zn,)).fetchone()
            if not z:
                raise ApiError(404, "no_such_zone", f"区域 {zn} 不存在")
            self.conn.execute("INSERT INTO booth_zones(booth_id,zone_id) VALUES(?,?)", (bid, z["id"]))
        self.conn.commit()
        return {"id": bid}

    def create_scene(self, b):
        booth = self.conn.execute("SELECT * FROM booths WHERE name=?", (b["booth"],)).fetchone()
        if not booth:
            raise ApiError(404, "no_such_booth", f"展台 {b.get('booth')} 不存在")
        acts = b.get("actions") or []
        if not acts:
            raise ApiError(400, "bad_request", "场景至少需要一个动作")
        cur = self.conn.execute(
            "INSERT INTO scenes(booth_id,name,duration_ms) VALUES(?,?,?)",
            (booth["id"], b["name"], int(b["duration_ms"])))
        sid = cur.lastrowid
        for i, a in enumerate(acts):
            l = self._light(a["light"])
            ok = self.conn.execute("SELECT 1 FROM booth_zones WHERE booth_id=? AND zone_id=?",
                                   (booth["id"], l["zone_id"])).fetchone()
            if not ok:
                raise ApiError(400, "zone_not_registered",
                               f"灯 {a['light']} 所在区域未登记为展台「{b['booth']}」的可见区域")
            self.conn.execute(
                "INSERT INTO scene_actions(scene_id,seq,light_id,at_ms,level) VALUES(?,?,?,?,?)",
                (sid, i + 1, l["id"], int(a["at_ms"]), int(a["level"])))
        self.conn.commit()
        return {"id": sid}

    # ---- 场景触发（普通演示本地触发；dry_run 预检等待时长）----
    def trigger_scene(self, scene_id, b):
        now = self.now()
        dry = bool(b.get("dry_run"))
        mode = b.get("mode", "auto")
        scene = self.conn.execute("SELECT * FROM scenes WHERE id=?", (scene_id,)).fetchone()
        if not scene:
            raise ApiError(404, "no_such_scene", f"场景 {scene_id} 不存在")
        if self.takeover_active():
            # 多余的普通触发不得悄悄推进已冻结的场景：直接拒绝，不改变任何状态
            raise ApiError(409, "takeover_active",
                           "人工接管中：普通触发被拒绝，已冻结场景不会被悄悄推进")
        acts = self.conn.execute(
            "SELECT * FROM scene_actions WHERE scene_id=? ORDER BY seq", (scene_id,)).fetchall()
        # 安全门禁优先于场次状态：待核 / 未确认灭灯一律禁止新点亮
        zone_ids = set()
        for a in acts:
            l = self.conn.execute("SELECT * FROM lights WHERE id=?", (a["light_id"],)).fetchone()
            zone_ids.add(l["zone_id"])
        self.guard_zone(zone_ids, now, will_light=any(a["level"] > 0 for a in acts))
        confirmed = {r["scene_action_id"] for r in self.conn.execute(
            "SELECT DISTINCT scene_action_id FROM issued_actions "
            "WHERE scene_id=? AND status='confirmed'", (scene_id,)).fetchall()}
        if confirmed and len(confirmed) == len(acts):
            raise ApiError(409, "already_completed", "全部段均已确认播放，不能重演已确认段")
        pend = self.conn.execute(
            "SELECT COUNT(*) c FROM issued_actions WHERE scene_id=? AND status='pending'",
            (scene_id,)).fetchone()["c"]
        if pend:
            raise ApiError(409, "run_in_progress", "上一场次动作尚未全部确认，不能再次触发")
        if mode == "start" and confirmed:
            raise ApiError(409, "partial_replay_forbidden",
                           "存在已确认段，不能从头重演；请用 mode=resume 从尚未播放的首段重新预演")
        resuming = bool(confirmed)
        if resuming:
            first = next(a for a in acts if a["id"] not in confirmed)
            tail = [a for a in acts if a["seq"] >= first["seq"]]
            to_issue = [(a, a["at_ms"] - first["at_ms"]) for a in tail]  # 从首段未播放处重定基
        else:
            to_issue = [(a, a["at_ms"]) for a in acts]
        # 涉及区域与动作参数
        extras = {}
        for a, rel in to_issue:
            l = self.conn.execute("SELECT * FROM lights WHERE id=?", (a["light_id"],)).fetchone()
            extras.setdefault(l["zone_id"], {}).setdefault(l["id"], []).append(
                (rel, a["level"], l["ack_slack_ms"]))
        S = earliest_start(self.conn, sorted(zone_ids), extras, now)
        if S is None:
            raise ApiError(409, "infeasible",
                           "场景自身超出窗口限制，或历史已超尚未消解，当前无法给出安全开场时刻")
        if dry:
            return {"can_start_now": S == now, "earliest_start_ms": S,
                    "wait_ms": S - now, "resume": resuming}
        if S > now:
            raise ApiError(409, "too_early", "窗口约束：还需等待才能开场",
                           wait_ms=S - now, earliest_start_ms=S)
        issued = []
        for a, rel in to_issue:
            l = self.conn.execute("SELECT * FROM lights WHERE id=?", (a["light_id"],)).fetchone()
            seq = self.conn.execute("SELECT COALESCE(MAX(sent_seq),0)+1 s FROM issued_actions "
                                    "WHERE light_id=?", (l["id"],)).fetchone()["s"]
            cur = self.conn.execute(
                "INSERT INTO issued_actions(light_id,level,lo_ms,hi_ms,sent_seq,source,"
                "scene_id,scene_action_id,created_ms) VALUES(?,?,?,?,?,?,?,?,?)",
                (l["id"], a["level"], now + rel, now + rel + l["ack_slack_ms"], seq,
                 "scene", scene_id, a["id"], now))
            issued.append({"action_id": cur.lastrowid, "light": l["name"], "level": a["level"],
                           "lo_ms": now + rel, "hi_ms": now + rel + l["ack_slack_ms"]})
        self.conn.execute("UPDATE scenes SET status='playing' WHERE id=?", (scene_id,))
        self.conn.commit()
        return {"started_ms": now, "resume": resuming, "issued": issued}

    # ---- 回执 ----
    def post_receipt(self, b):
        now = self.now()
        a = self.conn.execute("SELECT * FROM issued_actions WHERE id=?",
                              (int(b["action_id"]),)).fetchone()
        if not a:
            raise ApiError(404, "no_such_action", "动作不存在")
        if a["status"] != "pending":
            raise ApiError(409, "not_pending", f"动作状态为 {a['status']}，不能确认回执")
        eff = int(b["effective_ms"])
        # 同一路动作按发送次序生效：生效时刻钳制不早于前一条已确认
        prev = self.conn.execute(
            "SELECT MAX(confirmed_ms) m FROM issued_actions WHERE light_id=? AND sent_seq<? "
            "AND status='confirmed'", (a["light_id"], a["sent_seq"])).fetchone()["m"]
        stored = max(eff, prev) if prev is not None else eff
        # received_at_ms 仅存档；亮度计算只使用 confirmed_ms
        self.conn.execute(
            "UPDATE issued_actions SET status='confirmed', confirmed_ms=?, received_at_ms=? "
            "WHERE id=?", (stored, now, a["id"]))
        self.conn.commit()
        lid_zone = self.conn.execute("SELECT zone_id FROM lights WHERE id=?",
                                     (a["light_id"],)).fetchone()["zone_id"]
        flagged = self.action_excess(lid_zone, stored, now)
        if flagged:
            # 窗口已超的实际反馈：仍记录，并单独标记到责任动作
            self.conn.execute("UPDATE issued_actions SET flagged=1 WHERE id=?", (a["id"],))
            self.conn.commit()
        if a["scene_id"]:
            self.refresh_scene(a["scene_id"])
        lit, _, _ = self.zone_confirmed_excess(lid_zone, now)
        return {"recorded": True, "action_id": a["id"], "effective_ms": stored,
                "received_at_ms": now, "flagged_window_exceeded": flagged,
                "zone_id": lid_zone, "zone_max_lit_ms_in_any_window": lit}

    # ---- 接管 ----
    def takeover_start(self, _b):
        now = self.now()
        if self.takeover_active():
            raise ApiError(409, "takeover_active", "已在人工接管中")
        self.conn.execute("INSERT INTO takeover(started_ms,active) VALUES(?,1)", (now,))
        frozen, cancelled = [], 0
        for s in self.conn.execute("SELECT * FROM scenes WHERE status='playing'").fetchall():
            # 冻结场景；尚未可能生效(lo>now)的计划动作取消——接管只从实际亮级接起，
            # 旧计划不再推进；已可能生效的未回执动作保留（保守包络继续计入）。
            cur = self.conn.execute(
                "UPDATE issued_actions SET status='cancelled' WHERE scene_id=? "
                "AND status='pending' AND lo_ms > ?", (s["id"], now))
            cancelled += cur.rowcount
            self.conn.execute("UPDATE scenes SET status='frozen' WHERE id=?", (s["id"],))
            frozen.append(s["id"])
        self.conn.commit()
        return {"started_ms": now, "frozen_scene_ids": frozen, "cancelled_action_count": cancelled}

    def takeover_action(self, b):
        now = self.now()
        if not self.takeover_active():
            raise ApiError(409, "no_takeover", "当前不在人工接管中")
        l = self._light(b["light"])
        level = int(b["level"])
        zid = l["zone_id"]
        self.guard_zone({zid}, now, will_light=level > 0)
        if level > 0:
            extras = {zid: {l["id"]: [(0, level, l["ack_slack_ms"])]}}
            # 手动动作只对近窗（历史+自身生效区间）负责：end_margin=自身回执滞后
            S = earliest_start(self.conn, [zid], extras, now, end_margin=l["ack_slack_ms"])
            if S is None:
                raise ApiError(409, "infeasible", "窗口约束下无法安全点亮")
            if S > now:
                raise ApiError(409, "too_early", "窗口约束：还需等待才能点亮",
                               wait_ms=S - now, earliest_start_ms=S)
        seq = self.conn.execute("SELECT COALESCE(MAX(sent_seq),0)+1 s FROM issued_actions "
                                "WHERE light_id=?", (l["id"],)).fetchone()["s"]
        cur = self.conn.execute(
            "INSERT INTO issued_actions(light_id,level,lo_ms,hi_ms,sent_seq,source,created_ms) "
            "VALUES(?,?,?,?,?,?,?)",
            (l["id"], level, now, now + l["ack_slack_ms"], seq, "takeover", now))
        self.conn.commit()
        return {"action_id": cur.lastrowid, "light": l["name"], "level": level,
                "lo_ms": now, "hi_ms": now + l["ack_slack_ms"]}

    def takeover_end(self, _b):
        now = self.now()
        t = self.conn.execute("SELECT * FROM takeover WHERE active=1").fetchone()
        if not t:
            raise ApiError(409, "no_takeover", "当前不在人工接管中")
        self.conn.execute("UPDATE takeover SET active=0, ended_ms=? WHERE id=?", (now, t["id"]))
        # 冻结场景转为 partial：可从尚未播放的首段重新预演，已确认段不能重演
        self.conn.execute("UPDATE scenes SET status='partial' WHERE status='frozen'")
        self.conn.commit()
        return {"ended_ms": now}

    # ---- 现场确认（解除待核）----
    def site_confirm(self, zone_id, b):
        now = self.now()
        z = self._zone(zone_id)
        eff = int(b.get("effective_ms", now))
        od = self.overdue_actions(zone_id, now)
        if not od:
            return {"zone_id": zone_id, "confirmed": [], "message": "无待核动作"}
        confirmed = []
        for a in od:
            prev = self.conn.execute(
                "SELECT MAX(confirmed_ms) m FROM issued_actions WHERE light_id=? AND sent_seq<? "
                "AND status='confirmed'", (a["light_id"], a["sent_seq"])).fetchone()["m"]
            stored = max(eff, prev) if prev is not None else eff
            self.conn.execute(
                "UPDATE issued_actions SET status='confirmed', confirmed_ms=?, received_at_ms=? "
                "WHERE id=?", (stored, now, a["id"]))
            confirmed.append({"action_id": a["id"], "effective_ms": stored})
        self.conn.commit()
        flagged_any = False
        for c_item in confirmed:
            if self.action_excess(zone_id, c_item["effective_ms"], now):
                self.conn.execute("UPDATE issued_actions SET flagged=1 WHERE id=?",
                                  (c_item["action_id"],))
                flagged_any = True
        self.conn.commit()
        for sid in {a["scene_id"] for a in od if a["scene_id"]}:
            self.refresh_scene(sid)
        return {"zone_id": zone_id, "zone": z["name"], "confirmed": confirmed,
                "pending_verification": False,
                "flagged_window_exceeded": flagged_any}

    # ---- 查询 ----
    def zone_status(self, zone_id):
        now = self.now()
        z = self._zone(zone_id)
        W = z["window_ms"]
        cons = zone_lit_segments(self.conn, zone_id, now - W, now + 1)
        conf = zone_lit_segments(self.conn, zone_id, now - W, now + 1, only_confirmed=True)
        od = self.overdue_actions(zone_id, now)
        offs = self.unconfirmed_offs({zone_id}, now)
        flagged = self.conn.execute(
            "SELECT ia.id FROM issued_actions ia JOIN lights l ON l.id=ia.light_id "
            "WHERE l.zone_id=? AND ia.flagged=1", (zone_id,)).fetchall()
        lit_now = any(s <= now < e for s, e in cons)
        return {"zone_id": zone_id, "name": z["name"], "now_ms": now,
                "threshold": z["threshold"], "window_ms": W, "max_lit_ms": z["max_lit_ms"],
                "possibly_lit_now": lit_now,
                "lit_ms_in_current_window_conservative": lit_between(cons, now - W, now),
                "lit_ms_in_current_window_confirmed": lit_between(conf, now - W, now),
                "pending_verification": len(od) > 0,
                "overdue_action_ids": [a["id"] for a in od],
                "unconfirmed_off_action_ids": [a["id"] for a in offs],
                "flagged_action_ids": [r["id"] for r in flagged],
                "takeover_active": self.takeover_active()}

    def zone_timeline(self, zone_id, t_from, t_to):
        return {"zone_id": zone_id,
                "conservative_lit": zone_lit_segments(self.conn, zone_id, t_from, t_to),
                "confirmed_lit": zone_lit_segments(self.conn, zone_id, t_from, t_to,
                                                   only_confirmed=True)}

    def scene_detail(self, scene_id):
        s = self.conn.execute("SELECT * FROM scenes WHERE id=?", (scene_id,)).fetchone()
        if not s:
            raise ApiError(404, "no_such_scene", f"场景 {scene_id} 不存在")
        acts = []
        for a in self.conn.execute("SELECT * FROM scene_actions WHERE scene_id=? ORDER BY seq",
                                   (scene_id,)).fetchall():
            issued = self.conn.execute(
                "SELECT * FROM issued_actions WHERE scene_action_id=? ORDER BY id",
                (a["id"],)).fetchall()
            state = "unplayed"
            for ia in issued:
                if ia["status"] == "confirmed":
                    state = "confirmed"
                    break
                if ia["status"] == "pending":
                    state = "pending"
            acts.append({"seq": a["seq"], "light_id": a["light_id"], "at_ms": a["at_ms"],
                         "level": a["level"], "state": state,
                         "issued_action_ids": [ia["id"] for ia in issued]})
        return {"id": s["id"], "name": s["name"], "status": s["status"],
                "duration_ms": s["duration_ms"], "actions": acts}

    def list_actions(self, zone_id=None, flagged=None):
        sql = ("SELECT ia.*, l.name AS light_name, l.zone_id FROM issued_actions ia "
               "JOIN lights l ON l.id=ia.light_id")
        cond, args = [], []
        if zone_id is not None:
            cond.append("l.zone_id=?")
            args.append(zone_id)
        if flagged is not None:
            cond.append("ia.flagged=?")
            args.append(int(flagged))
        if cond:
            sql += " WHERE " + " AND ".join(cond)
        sql += " ORDER BY ia.id"
        return [dict(r) for r in self.conn.execute(sql, args).fetchall()]


# ---------------------------------------------------------------- HTTP 层

def make_handler(app):
    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, obj):
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if not n:
                return {}
            try:
                return json.loads(self.rfile.read(n).decode("utf-8"))
            except Exception:
                raise ApiError(400, "bad_json", "请求体不是合法 JSON")

        def _parts(self):
            p = self.path.split("?", 1)
            seg = [s for s in p[0].split("/") if s]
            query = {}
            if len(p) == 2:
                for kv in p[1].split("&"):
                    if "=" in kv:
                        k, v = kv.split("=", 1)
                        query[k] = v
            return seg, query

        def _route(self, method):
            seg, query = self._parts()
            body = self._body() if method == "POST" else {}
            with app.lock:
                if method == "POST" and seg == ["reset"]:
                    app.conn.executescript(
                        "DELETE FROM issued_actions; DELETE FROM scene_actions; "
                        "DELETE FROM scenes; DELETE FROM booth_zones; DELETE FROM booths; "
                        "DELETE FROM lights; DELETE FROM zones; DELETE FROM takeover; "
                        "DELETE FROM meta;")
                    app._set_meta("now", 0)
                    return {"reset": True}
                if method == "POST" and seg == ["zones"]:
                    return app.create_zone(body)
                if method == "POST" and seg == ["lights"]:
                    return app.create_light(body)
                if method == "POST" and seg == ["booths"]:
                    return app.create_booth(body)
                if method == "POST" and seg == ["scenes"]:
                    return app.create_scene(body)
                if method == "GET" and len(seg) == 2 and seg[0] == "scenes":
                    return app.scene_detail(int(seg[1]))
                if method == "POST" and len(seg) == 3 and seg[0] == "scenes" and seg[2] == "trigger":
                    return app.trigger_scene(int(seg[1]), body)
                if method == "POST" and seg == ["receipts"]:
                    return app.post_receipt(body)
                if method == "POST" and seg == ["takeover", "start"]:
                    return app.takeover_start(body)
                if method == "POST" and seg == ["takeover", "action"]:
                    return app.takeover_action(body)
                if method == "POST" and seg == ["takeover", "end"]:
                    return app.takeover_end(body)
                if method == "POST" and len(seg) == 3 and seg[0] == "zones" and seg[2] == "site-confirm":
                    return app.site_confirm(int(seg[1]), body)
                if method == "GET" and len(seg) == 3 and seg[0] == "zones" and seg[2] == "status":
                    return app.zone_status(int(seg[1]))
                if method == "GET" and len(seg) == 3 and seg[0] == "zones" and seg[2] == "timeline":
                    return app.zone_timeline(int(seg[1]), int(query.get("from_ms", 0)),
                                             int(query.get("to_ms", app.now())))
                if method == "GET" and seg == ["actions"]:
                    return app.list_actions(
                        zone_id=int(query["zone_id"]) if "zone_id" in query else None,
                        flagged=query.get("flagged"))
                if method == "GET" and seg == ["clock"]:
                    return {"now_ms": app.now()}
                if method == "POST" and seg == ["clock"]:
                    now = app.now()
                    if "set_ms" in body:
                        now = int(body["set_ms"])
                    now += int(body.get("advance_ms", 0))
                    app._set_meta("now", now)
                    return {"now_ms": now}
            raise ApiError(404, "not_found", f"未知路由 {method} /{'/'.join(seg)}")

        def do_GET(self):
            try:
                self._send(200, self._route("GET"))
            except ApiError as e:
                self._send(e.status, e.payload)
            except Exception as e:  # noqa
                self._send(500, {"error": "internal", "message": str(e)})

        def do_POST(self):
            try:
                self._send(200, self._route("POST"))
            except ApiError as e:
                self._send(e.status, e.payload)
            except Exception as e:  # noqa
                self._send(500, {"error": "internal", "message": str(e)})

        def log_message(self, *args):
            pass

    return Handler


def create_server(port, db_path="museum.db"):
    return HTTPServer(("127.0.0.1", port), make_handler(App(db_path)))


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="科技馆共享彩灯/讲解触发模拟后端")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--db", default="museum.db")
    args = ap.parse_args()
    srv = create_server(args.port, args.db)
    print(f"listening on http://127.0.0.1:{args.port}  db={args.db}")
    srv.serve_forever()
