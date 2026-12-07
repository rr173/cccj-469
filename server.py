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

另有“停演改签”子系统（见 show_sessions/group_orders/order_stations/tickets/
checkins 表与对应 /sessions、/orders 路由）：馆务为灯光场景登记多个带独立编号、
起止毫秒与人数上限的演示场次；学校团单整团占座、在左闭右开时段内顺序签到；
场次停演撤销受影响团未签票并纳入改签，改签资格按“变动前有资格者优先、其余按
首次登记先后”排队，用联合回溯排程保证所有有资格团能同时排满，确认补场或新登记
团单都不得挤掉他人兑现资格所需的最后一套安排。该子系统不触发任何灯控。

另有“研学预付款结算”子系统（见 prepay_accounts/bank_inflows/bank_refunds/
fee_settlements/fund_uses/fee_supplements/fee_reversals/fund_reservations 表与
/prepay-accounts 路由）：柜台按学校开账户，团单首次签到前纳入并固定每原站序费用
（整数分，允许 0 分）；只录入模拟银行来款/退汇事实。纳入团持有效票且站点费用获
足额付款保障才能签到，回执与核销同事务生效；退汇先冲未支用份额（含保留款），不足
再从最近支用冲回并记为未补款；每轮自动按原签到先后补欠款、按纳入先后与站序重排
资金保障，最晚结束时刻后释放未签到站保障。流水编号全局幂等，并发经全局锁串行化、
失败整体回滚，保障为派生状态、重启后按银行事实重算。
"""
import json
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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
-- ===== 停演改签：演示场次 / 团单 / 票 / 签到回执 =====
CREATE TABLE IF NOT EXISTS show_sessions (   -- 挂在已有灯光场景下的演示场次
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  scene_id INTEGER NOT NULL REFERENCES scenes(id),
  code TEXT NOT NULL UNIQUE,                  -- 独立编号
  start_ms INTEGER NOT NULL,                  -- 起始毫秒（左闭）
  end_ms INTEGER NOT NULL,                    -- 结束毫秒（右开）
  capacity INTEGER NOT NULL,                  -- 人数上限
  status TEXT NOT NULL DEFAULT 'scheduled',   -- scheduled / cancelled
  created_ms INTEGER NOT NULL,
  cancelled_ms INTEGER
);
CREATE TABLE IF NOT EXISTS group_orders (    -- 学校团单
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT,
  headcount INTEGER NOT NULL,                -- 整团人数
  latest_end_ms INTEGER NOT NULL,            -- 团单最晚结束时刻（改签同样受此约束）
  created_ms INTEGER NOT NULL,               -- 首次登记时刻（改签排队次序依据）
  rebooking INTEGER NOT NULL DEFAULT 0,      -- 是否处于待改签
  eligible INTEGER NOT NULL DEFAULT 0,       -- 当前是否有改签资格（存在可行补场）
  suggestion TEXT                            -- 最近一轮排定的建议补场 session id JSON
);
CREATE TABLE IF NOT EXISTS order_stations (  -- 团单依次参观的站（站与原场景绑定，永不改变）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id INTEGER NOT NULL REFERENCES group_orders(id),
  seq INTEGER NOT NULL,
  scene_id INTEGER NOT NULL REFERENCES scenes(id),
  original_session_id INTEGER NOT NULL REFERENCES show_sessions(id),
  UNIQUE(order_id, seq)
);
CREATE TABLE IF NOT EXISTS tickets (         -- 每站一张票：整团在同一场次占座
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id INTEGER NOT NULL REFERENCES group_orders(id),
  station_seq INTEGER NOT NULL,
  scene_id INTEGER NOT NULL,
  session_id INTEGER NOT NULL REFERENCES show_sessions(id),
  generation INTEGER NOT NULL DEFAULT 1,     -- 1=原票，>1=第 N 轮改签票
  kind TEXT NOT NULL,                        -- original / replacement
  headcount INTEGER NOT NULL,                -- 占座人数快照
  status TEXT NOT NULL,                      -- held / checked_in / revoked / expired
  created_ms INTEGER NOT NULL,
  checked_in_ms INTEGER,
  revoked_ms INTEGER,
  revoked_reason TEXT
);
CREATE TABLE IF NOT EXISTS checkins (        -- 签到事实（停演/改签均不删除）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ticket_id INTEGER NOT NULL,
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  session_id INTEGER NOT NULL,
  receipt_no TEXT NOT NULL UNIQUE,           -- 回执编号：重试取回同一张
  checked_in_ms INTEGER NOT NULL
);
-- ===== 预付款结算：学校账户 / 银行来款 / 退汇 / 核销 / 补款 / 冲回 / 资金保障 =====
CREATE TABLE IF NOT EXISTS prepay_accounts (        -- 柜台按学校开的预付款账户
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  school TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS prepay_enrollments (     -- 团单纳入账户（首次签到前；纳入后每站费用固定）
  account_id INTEGER NOT NULL REFERENCES prepay_accounts(id),
  order_id INTEGER NOT NULL PRIMARY KEY REFERENCES group_orders(id),
  seq_no INTEGER NOT NULL,                          -- 纳入先后（资金保障逐站排队依据）
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS prepay_station_fees (    -- 纳入时固定的每原站序费用（允许 0 分）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL REFERENCES prepay_accounts(id),
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  fee_cents INTEGER NOT NULL,
  UNIQUE(order_id, station_seq)
);
CREATE TABLE IF NOT EXISTS bank_inflows (           -- 模拟银行来款事实（只录入事实，不做真实支付）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL REFERENCES prepay_accounts(id),
  flow_no TEXT NOT NULL,                            -- 银行流水编号：全局不可改写
  amount_cents INTEGER NOT NULL,                    -- 正整数（分）
  scope TEXT NOT NULL,                              -- general=账户通用 / directed=限定单一团
  directed_order_id INTEGER,                        -- scope=directed 时限定的团
  created_ms INTEGER NOT NULL,
  UNIQUE(account_id, flow_no)
);
CREATE TABLE IF NOT EXISTS bank_refunds (           -- 模拟银行退汇通知：引用某笔来款
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL REFERENCES prepay_accounts(id),
  flow_no TEXT NOT NULL,
  inflow_id INTEGER NOT NULL REFERENCES bank_inflows(id),
  amount_cents INTEGER NOT NULL,                    -- 正整数；累计不得超过该笔实收
  created_ms INTEGER NOT NULL,
  UNIQUE(account_id, flow_no)
);
CREATE TABLE IF NOT EXISTS bank_journal (           -- 流水幂等账：相同流水+相同内容重送取回原结果
  flow_no TEXT PRIMARY KEY,
  kind TEXT NOT NULL,                               -- inflow / refund
  body_fingerprint TEXT NOT NULL,                   -- 内容指纹；已用编号换内容 -> 409
  result_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fee_settlements (        -- 一站一次核销（凭原站序重试取回原回执）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL,
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  amount_cents INTEGER NOT NULL,
  receipt_no TEXT NOT NULL,                         -- 对应签到回执
  created_ms INTEGER NOT NULL,
  UNIQUE(order_id, station_seq)
);
CREATE TABLE IF NOT EXISTS fund_uses (              -- 每笔来款对每站的实际支用份额（核销/补款）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL,
  inflow_id INTEGER NOT NULL REFERENCES bank_inflows(id),
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  use_kind TEXT NOT NULL,                           -- settlement / supplement
  amount_cents INTEGER NOT NULL,
  use_no INTEGER NOT NULL,                          -- 实际支用先后（冲回从最近一笔开始）
  settlement_id INTEGER,
  supplement_id INTEGER,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS fee_supplements (        -- 补款：用未支用款补已发生的站费欠款
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL,
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  amount_cents INTEGER NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS fee_reversals (          -- 退汇冲回：历史回执/原核销单不改，记为未补款
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL,
  refund_id INTEGER NOT NULL REFERENCES bank_refunds(id),
  fund_use_id INTEGER NOT NULL REFERENCES fund_uses(id),
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  amount_cents INTEGER NOT NULL,
  created_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS fund_reservations (      -- 资金保障（每轮重算：足额才保留）
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  account_id INTEGER NOT NULL,
  order_id INTEGER NOT NULL,
  station_seq INTEGER NOT NULL,
  inflow_id INTEGER NOT NULL REFERENCES bank_inflows(id),
  amount_cents INTEGER NOT NULL,
  UNIQUE(order_id, station_seq, inflow_id)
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
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.executescript(SCHEMA)
        self.lock = threading.RLock()
        if self._meta("now") is None:
            self._set_meta("now", 0)
        # 服务重启后按持久化状态重算一次：团单、资格与回执均可继续使用
        self._recompute_eligibility(self.now())
        # 预付款保障是派生状态：重启后按持久化的银行事实与历史核销重算一轮
        for r in self.conn.execute("SELECT id FROM prepay_accounts ORDER BY id").fetchall():
            self._reconcile_account(r["id"], self.now())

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

    # ==================================================================
    # 停演改签：演示场次 / 团单 / 占座 / 签到 / 停演 / 改签
    # ==================================================================

    # ---- 基础读取 ----
    def _session(self, ident):
        if isinstance(ident, int) or (isinstance(ident, str) and str(ident).isdigit()):
            r = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                  (int(ident),)).fetchone()
        else:
            r = self.conn.execute("SELECT * FROM show_sessions WHERE code=?",
                                  (str(ident),)).fetchone()
        if not r:
            raise ApiError(404, "no_such_session", f"场次 {ident} 不存在")
        return r

    def _order(self, oid):
        r = self.conn.execute("SELECT * FROM group_orders WHERE id=?", (int(oid),)).fetchone()
        if not r:
            raise ApiError(404, "no_such_order", f"团单 {oid} 不存在")
        return r

    def _stations(self, oid):
        return self.conn.execute(
            "SELECT * FROM order_stations WHERE order_id=? ORDER BY seq", (oid,)).fetchall()

    def _latest_ticket(self, oid, seq):
        return self.conn.execute(
            "SELECT * FROM tickets WHERE order_id=? AND station_seq=? "
            "ORDER BY generation DESC, id DESC LIMIT 1", (oid, seq)).fetchone()

    def _active_ticket(self, oid, seq):
        t = self._latest_ticket(oid, seq)
        if t and t["status"] in ("held", "checked_in"):
            return t
        return None

    def _active_loads(self, extra=None):
        """各场次当前有效占座（held + 已签到）。extra: {session_id: 人数} 试探性加座。"""
        loads = {}
        for r in self.conn.execute(
                "SELECT session_id, SUM(headcount) s FROM tickets "
                "WHERE status IN ('held','checked_in') GROUP BY session_id"):
            loads[r["session_id"]] = r["s"]
        for sid, n in (extra or {}).items():
            loads[sid] = loads.get(sid, 0) + n
        return loads

    def _materialize_expirations(self, now):
        """若下一站已经结束仍未签到，余下原票失效（惰性物化，时钟只向前）。"""
        changed = 0
        rows = self.conn.execute(
            "SELECT o.id oid, o.rebooking FROM group_orders o WHERE 1=1").fetchall()
        for r in rows:
            oid = r["oid"]
            if r["rebooking"]:
                continue  # 待改签团没有有效票，无票可失效
            stations = self._stations(oid)
            first_open = None
            for st in stations:
                t = self._active_ticket(oid, st["seq"])
                if t and t["status"] == "held":
                    first_open = (st, t)
                    break
            if first_open is None:
                continue
            st, t = first_open
            sess = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                     (t["session_id"],)).fetchone()
            if sess["end_ms"] <= now:
                cur = self.conn.execute(
                    "UPDATE tickets SET status='expired' WHERE order_id=? AND status='held'",
                    (oid,))
                changed += cur.rowcount
        if changed:
            self.conn.commit()
        return changed

    # ---- 补场排程 ----
    def _chain_candidates(self, oid, headcount, latest_end, now, loads):
        """枚举该团在给定占座下所有可行的完整补场链（仅 revoked/expired 站需要排）。
        每条链为 session id 列表；已签到/仍持票站作为顺序锚点不重排。
        候选按结束时刻升序，使越早越省空间的排法优先返回。"""
        stations = self._stations(oid)
        # 每站可行候选
        per_station, prev_end = [], None
        for st in stations:
            t = self._latest_ticket(oid, st["seq"])
            if t and t["status"] in ("checked_in", "held"):
                cs = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                       (t["session_id"],)).fetchone()
                prev_end = cs["end_ms"]
                continue
            lower = now if prev_end is None else max(now, prev_end)
            rows = self.conn.execute(
                "SELECT * FROM show_sessions WHERE scene_id=? AND status='scheduled' "
                "AND start_ms >= ? ORDER BY end_ms, start_ms, id",
                (st["scene_id"], lower)).fetchall()
            cands = [s for s in rows
                     if s["end_ms"] <= latest_end and
                     loads.get(s["id"], 0) + headcount <= s["capacity"]]
            if not cands:
                return []
            per_station.append(cands)
        chains = [[]]
        prev_ends = [None]
        for cands in per_station:
            new_chains, new_ends = [], []
            for chain, pe in zip(chains, prev_ends):
                for s in cands:
                    if pe is not None and s["start_ms"] < pe:
                        continue
                    new_chains.append(chain + [s["id"]])
                    new_ends.append(s["end_ms"])
            chains, prev_ends = new_chains, new_ends
            if not chains:
                return []
        # 去重并按“总结束尽早”排序
        uniq = sorted({tuple(c) for c in chains},
                      key=lambda c: (len(c), c[-1] if c else 0))
        return [list(c) for c in uniq]

    def _greedy_chain(self, oid, headcount, latest_end, anchor_end, now, loads):
        """单团贪心：取每站结束最早且放得下的候选，构成一条可行链；排不开返回 None。"""
        chains = self._chain_candidates(oid, headcount, latest_end, now, loads)
        return chains[0] if chains else None

    def _joint_schedule(self, groups, now, base_loads):
        """联合回溯排程：按给定团顺序，为每个团选一条完整补场链，使所有团能同时排满。
        前团的每条试探占座都计入后团约束；返回 {order_id: [session_id...]}，失败返回 None。
        每团候选按结束时刻升序，优先尝试最省空间的排法。"""
        loads = dict(base_loads)
        result = {}

        def dfs(i):
            if i == len(groups):
                return True
            o = groups[i]
            for chain in self._chain_candidates(o["id"], o["headcount"],
                                                o["latest_end_ms"], now, loads):
                # 试探占座
                for sid in chain:
                    loads[sid] = loads.get(sid, 0) + o["headcount"]
                result[o["id"]] = chain
                if dfs(i + 1):
                    return True
                for sid in chain:
                    loads[sid] -= o["headcount"]
                    if loads[sid] == 0:
                        del loads[sid]
                result.pop(o["id"], None)
            return False

        return result if dfs(0) else None

    def _joint_pass(self, eligible_rows, now, base_loads):
        """在保留有效原票的前提下，所有有资格团能否同时排出各自完整补场。"""
        return self._joint_schedule(list(eligible_rows), now, base_loads) is not None

    def _recompute_eligibility(self, now):
        """场次登记 / 停演 / 时钟前进后重算改签资格。
        先考虑变动前已有资格的团，再考虑其他待改签团；每组按首次登记先后。
        在保留有效原票与本轮已接纳团的前提下，能同时为大家排出完整补场才给资格。"""
        self._materialize_expirations(now)
        rows = self.conn.execute(
            "SELECT o.*, COALESCE((SELECT s.end_ms FROM tickets t "
            "  JOIN show_sessions s ON s.id=t.session_id "
            "  WHERE t.order_id=o.id AND t.status='checked_in' "
            "  ORDER BY t.station_seq DESC LIMIT 1), 0) AS anchor_end "
            "FROM group_orders o WHERE o.rebooking=1 ORDER BY o.created_ms, o.id").fetchall()
        tier1 = [r for r in rows if r["eligible"]]
        tier2 = [r for r in rows if not r["eligible"]]
        accepted, suggestions = [], {}
        base = self._active_loads()
        for r in tier1 + tier2:
            # 在保留有效原票与本轮已接纳团的前提下，加入该团后仍能联合排满才给资格
            sol = self._joint_schedule(accepted + [r], now, base)
            if sol is not None:
                accepted.append(r)
                suggestions.update(sol)
        eligible_ids = set(suggestions)
        for r in rows:
            if r["id"] in eligible_ids:
                self.conn.execute(
                    "UPDATE group_orders SET eligible=1, suggestion=? WHERE id=?",
                    (json.dumps(suggestions[r["id"]]), r["id"]))
            else:
                self.conn.execute(
                    "UPDATE group_orders SET eligible=0, suggestion=NULL WHERE id=?",
                    (r["id"],))
        self.conn.commit()

    # ---- 馆务：登记演示场次 ----
    def create_session(self, b):
        now = self.now()
        scene = self.conn.execute("SELECT * FROM scenes WHERE id=?",
                                  (int(b["scene"]),)).fetchone()
        if not scene:
            raise ApiError(404, "no_such_scene", f"场景 {b.get('scene')} 不存在")
        start, end = int(b["start_ms"]), int(b["end_ms"])
        cap = int(b["capacity"])
        if end <= start:
            raise ApiError(400, "bad_request", "需要 end_ms > start_ms")
        if cap <= 0:
            raise ApiError(400, "bad_request", "人数上限必须为正")
        code = b.get("code") or f"S{scene['id']}-{start}"
        try:
            cur = self.conn.execute(
                "INSERT INTO show_sessions(scene_id,code,start_ms,end_ms,capacity,created_ms) "
                "VALUES(?,?,?,?,?,?)", (scene["id"], code, start, end, cap, now))
        except sqlite3.IntegrityError:
            raise ApiError(409, "session_code_taken", f"场次编号 {code} 已存在")
        self.conn.commit()
        self._recompute_eligibility(now)  # 新场次可能打开补场空间
        return {"id": cur.lastrowid, "code": code, "scene_id": scene["id"],
                "start_ms": start, "end_ms": end, "capacity": cap}

    def list_sessions(self, scene_id=None, include_cancelled=False):
        sql = "SELECT * FROM show_sessions"
        cond, args = [], []
        if scene_id is not None:
            cond.append("scene_id=?")
            args.append(scene_id)
        if not include_cancelled:
            cond.append("status='scheduled'")
        if cond:
            sql += " WHERE " + " AND ".join(cond)
        sql += " ORDER BY start_ms, id"
        out = []
        for r in self.conn.execute(sql, args).fetchall():
            d = dict(r)
            d["seats_taken"] = self._active_loads().get(r["id"], 0)
            out.append(d)
        return out

    # ---- 馆务：停演 ----
    def cancel_session(self, sid, b=None):
        now = self.now()
        s = self._session(sid)
        if s["status"] == "cancelled":
            raise ApiError(409, "session_cancelled", f"场次 {s['code']} 已停演")
        if s["start_ms"] <= now:
            raise ApiError(409, "session_started",
                           "只能停演开场时刻晚于当前毫秒的场次",
                           session_start_ms=s["start_ms"], now_ms=now)
        reason = (b or {}).get("reason", "馆务停演")
        self.conn.execute(
            "UPDATE show_sessions SET status='cancelled', cancelled_ms=? WHERE id=?",
            (now, s["id"]))
        # 受影响团单：撤销其在该场次上全部尚未签到的原票/改签票，纳入改签；
        # 已签到事实继续保留；其他团的有效原票不受影响。
        affected = [r["order_id"] for r in self.conn.execute(
            "SELECT DISTINCT order_id FROM tickets WHERE session_id=? AND status='held'",
            (s["id"],)).fetchall()]
        if affected:
            self.conn.execute(
                "UPDATE tickets SET status='revoked', revoked_ms=?, revoked_reason=? "
                "WHERE session_id=? AND status='held'", (now, reason, s["id"]))
            self.conn.executemany(
                "UPDATE group_orders SET rebooking=1, eligible=0, suggestion=NULL WHERE id=?",
                [(oid,) for oid in affected])
        self.conn.commit()
        self._recompute_eligibility(now)  # 停演必须生效，即使没有补场
        return {"cancelled_session_id": s["id"], "code": s["code"],
                "affected_order_ids": sorted(set(affected)), "now_ms": now}

    # ---- 学校：登记团单 ----
    def create_order(self, b):
        now = self.now()
        headcount = int(b["headcount"])
        if headcount <= 0:
            raise ApiError(400, "bad_request", "人数必须为正")
        latest_end = int(b["latest_end_ms"])
        picks = b.get("sessions") or []
        if not picks:
            raise ApiError(400, "bad_request", "至少需要一个场次")
        chosen, chain = [], []
        prev_end = 0
        for i, ident in enumerate(picks, start=1):
            s = self._session(ident)
            if s["status"] == "cancelled":
                raise ApiError(409, "session_cancelled",
                               f"第 {i} 站所选场次 {s['code']} 已停演")
            if s["start_ms"] < now:
                raise ApiError(409, "session_started",
                               f"第 {i} 站开场 {s['start_ms']} 早于当前毫秒 {now}",
                               now_ms=now)
            if s["start_ms"] < prev_end:
                raise ApiError(409, "bad_sequence",
                               f"第 {i} 站开场不得早于前站结束 {prev_end}")
            if i == len(picks) and s["end_ms"] > latest_end:
                raise ApiError(409, "deadline_exceeded",
                               "末站须在团单最晚结束时刻内结束",
                               latest_end_ms=latest_end, end_ms=s["end_ms"])
            chosen.append(s)
            chain.append((i, s))
            prev_end = s["end_ms"]
        # 每站给整团在同一场次占座，全程都有座才办票
        loads = self._active_loads()
        for i, s in chain:
            if loads.get(s["id"], 0) + headcount > s["capacity"]:
                raise ApiError(409, "capacity_exceeded",
                               f"第 {i} 站场次 {s['code']} 余座不足",
                               session_code=s["code"], seats_taken=loads.get(s["id"], 0),
                               capacity=s["capacity"], headcount=headcount)
            loads[s["id"]] = loads.get(s["id"], 0) + headcount  # 本团试探性占座计入
        # 新登记团单不能占掉兑现既有改签资格所需的最后一套安排
        eligible = self.conn.execute(
            "SELECT o.*, COALESCE((SELECT s2.end_ms FROM tickets t "
            "  JOIN show_sessions s2 ON s2.id=t.session_id "
            "  WHERE t.order_id=o.id AND t.status='checked_in' "
            "  ORDER BY t.station_seq DESC LIMIT 1), 0) AS anchor_end "
            "FROM group_orders o WHERE o.eligible=1 ORDER BY o.created_ms, o.id").fetchall()
        if not self._joint_pass(eligible, now, loads):
            raise ApiError(409, "blocks_rebooking_guarantee",
                           "该团单会占掉有资格团单兑现补场所需的最后一套安排")
        cur = self.conn.execute(
            "INSERT INTO group_orders(name,headcount,latest_end_ms,created_ms) "
            "VALUES(?,?,?,?)", (b.get("name"), headcount, latest_end, now))
        oid = cur.lastrowid
        for i, s in chain:
            self.conn.execute(
                "INSERT INTO order_stations(order_id,seq,scene_id,original_session_id) "
                "VALUES(?,?,?,?)", (oid, i, s["scene_id"], s["id"]))
            self.conn.execute(
                "INSERT INTO tickets(order_id,station_seq,scene_id,session_id,generation,"
                "kind,headcount,status,created_ms) VALUES(?,?,?,?,1,'original',?,'held',?)",
                (oid, i, s["scene_id"], s["id"], headcount, now))
        self.conn.commit()
        return {"order_id": oid, "created_ms": now,
                "sessions": [{"seq": i, "session_id": s["id"], "code": s["code"],
                              "start_ms": s["start_ms"], "end_ms": s["end_ms"]}
                             for i, s in chain]}

    # ---- 老师：查询团单 ----
    def order_detail(self, oid):
        now = self.now()
        self._materialize_expirations(now)
        o = self._order(oid)
        stations, summary = [], {"open": [], "checked_in": [], "void": []}
        for st in self._stations(oid):
            t = self._latest_ticket(oid, st["seq"])
            sess = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                     (t["session_id"],)).fetchone()
            chk = self.conn.execute(
                "SELECT * FROM checkins WHERE ticket_id=? ORDER BY id",
                (t["id"],)).fetchall()
            state = t["status"]
            if state == "held" and sess["end_ms"] <= now:
                state = "expired"  # 查询视角与惰性物化保持一致
            item = {"seq": st["seq"], "scene_id": st["scene_id"],
                    "ticket_id": t["id"], "generation": t["generation"], "kind": t["kind"],
                    "session_id": sess["id"], "session_code": sess["code"],
                    "session_status": sess["status"],
                    "start_ms": sess["start_ms"], "end_ms": sess["end_ms"],
                    "state": state,
                    "receipt": ({"receipt_no": chk[0]["receipt_no"],
                                 "checked_in_ms": chk[0]["checked_in_ms"]} if chk else None)}
            stations.append(item)
            if state == "held":
                summary["open"].append(st["seq"])
            elif state == "checked_in":
                summary["checked_in"].append(st["seq"])
            else:
                summary["void"].append(st["seq"])
        suggestion = json.loads(o["suggestion"]) if o["suggestion"] else None
        return {"order_id": oid, "name": o["name"], "headcount": o["headcount"],
                "created_ms": o["created_ms"], "latest_end_ms": o["latest_end_ms"],
                "now_ms": now, "rebooking": bool(o["rebooking"]),
                "eligible": bool(o["eligible"]), "suggested_session_ids": suggestion,
                "tickets": summary, "stations": stations,
                "prepay": self._order_prepay_block(oid)}

    def list_orders(self):
        return [self.order_detail(r["id"]) for r in self.conn.execute(
            "SELECT id FROM group_orders ORDER BY created_ms, id").fetchall()]

    # ---- 老师：签到 ----
    def checkin(self, oid, b):
        now = self.now()
        o = self._order(oid)
        if o["rebooking"]:
            raise ApiError(409, "awaiting_rebooking",
                           "团单待改签：原票已撤销，需先确认补场行程")
        # 先定位下一站持票（在惰性失效之前），以便区分“尚未开场 / 已结束失效”
        held_target, last_checked, first_void = None, None, None
        for st in self._stations(oid):
            t = self._latest_ticket(oid, st["seq"])
            if t and t["status"] == "held" and held_target is None:
                held_target = (st, t)
            if t and t["status"] == "checked_in":
                last_checked = (st, t)
            if t and t["status"] in ("expired", "revoked") and first_void is None:
                first_void = (st, t)

        def receipt_response(st_row, t_row):
            chk = self.conn.execute("SELECT * FROM checkins WHERE ticket_id=? ORDER BY id",
                                    (t_row["id"],)).fetchall()
            c0 = chk[0]
            out = {"order_id": oid, "station_seq": st_row["seq"], "retried": True,
                   "receipt_no": c0["receipt_no"], "checked_in_ms": c0["checked_in_ms"],
                   "session_id": t_row["session_id"],
                   "session_code": self._session(t_row["session_id"])["code"]}
            # 纳入预付款账户的团：凭原站序重试，一并取回原核销结果（一站只核销一次）
            if self.conn.execute("SELECT 1 FROM prepay_enrollments WHERE order_id=?",
                                 (oid,)).fetchone():
                out["fee_settlement"] = self._settlement_payload(oid, st_row["seq"])
            return out

        if held_target is None:
            # 没有待签到票
            if first_void is not None:
                vst, vt = first_void
                vsess = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                          (vt["session_id"],)).fetchone()
                if vt["status"] == "expired":
                    raise ApiError(409, "session_closed",
                                   "该站已结束仍未签到，余下原票失效",
                                   end_ms=vsess["end_ms"], now_ms=now)
                raise ApiError(409, "awaiting_rebooking",
                               "该站场次已停演，原票撤销，团单待改签")
            if last_checked is None:
                raise ApiError(409, "nothing_to_check_in",
                               "没有可签到的票（均已签到或已失效）")
            # 全部已签到：重试取回最近一次签到回执
            st, t = last_checked
            if b.get("station_seq") is not None and int(b["station_seq"]) != st["seq"]:
                raise ApiError(409, "wrong_station", "须按顺序签到下一站",
                               next_seq=st["seq"],
                               requested_seq=int(b["station_seq"]))
            return receipt_response(st, t)

        st, t = held_target
        if b.get("station_seq") is not None and int(b["station_seq"]) != st["seq"]:
            raise ApiError(409, "wrong_station",
                           "须按顺序签到下一站", next_seq=st["seq"],
                           requested_seq=int(b["station_seq"]))
        sess = self.conn.execute("SELECT * FROM show_sessions WHERE id=?",
                                 (t["session_id"],)).fetchone()
        if sess["status"] == "cancelled":
            raise ApiError(409, "awaiting_rebooking", "该场次已停演，团单待改签")
        if now < sess["start_ms"]:
            # 下一站尚未开场：若上一站已有回执，则本次为重试，取回上一张原回执
            if last_checked is not None:
                return receipt_response(*last_checked)
            raise ApiError(409, "not_open_yet", "尚未到签到时段（左闭右开）",
                           start_ms=sess["start_ms"], now_ms=now)
        if now >= sess["end_ms"]:
            # 下一站已经结束仍未签到：余下原票失效（惰性物化）
            self._materialize_expirations(now)
            raise ApiError(409, "session_closed",
                           "该站已结束仍未签到，余下原票失效", end_ms=sess["end_ms"],
                           now_ms=now)
        self._materialize_expirations(now)  # 时钟只向前；当前站开放，不会误失效
        old = self.conn.execute("SELECT * FROM checkins WHERE ticket_id=?",
                                (t["id"],)).fetchone()
        if old:
            resp = {"order_id": oid, "station_seq": st["seq"], "retried": True,
                    "receipt_no": old["receipt_no"], "checked_in_ms": old["checked_in_ms"],
                    "session_id": sess["id"], "session_code": sess["code"]}
            # 纳入账户的团：凭原站序重试，一并取回原核销结果（一站只核销一次）
            if self.conn.execute("SELECT 1 FROM prepay_enrollments WHERE order_id=?",
                                 (oid,)).fetchone():
                resp["fee_settlement"] = self._settlement_payload(oid, st["seq"])
            return resp
        receipt_no = f"R-oid{oid}-seq{st['seq']}-t{t['id']}"
        # 纳入预付款账户的团：票与时段通过原合同校验后，还须用当时分给该站的款
        # 足额核销；签到回执与费用核销在同一事务内一起生效（失败不留半笔）。
        enr = self.conn.execute("SELECT * FROM prepay_enrollments WHERE order_id=?",
                                (oid,)).fetchone()
        if enr:
            aid = enr["account_id"]
            fee = self._station_fee(aid, oid, st["seq"])
            free = self._inflow_free_map(aid)
            plan = self._plan_allocation(aid, oid, fee, free) if fee > 0 else []
            if plan is None:
                raise ApiError(409, "payment_not_guaranteed",
                               "该站费用未获足额付款保障，不能签到；票与改签资格不受影响",
                               fee_cents=fee,
                               available_cents=sum(free.get(i["id"], 0)
                                                   for i in self._applicable_inflows(aid, oid)),
                               station_seq=st["seq"])
            scur = self.conn.execute(
                "INSERT INTO fee_settlements(account_id,order_id,station_seq,amount_cents,"
                "receipt_no,created_ms) VALUES(?,?,?,?,?,?)",
                (aid, oid, st["seq"], fee, receipt_no, now))
            # 实际支用（先定向款、再通用款，同类按来款首次入账顺序）
            got = self._allocate(aid, oid, st["seq"], fee, "settlement", now, free,
                                 settlement_id=scur.lastrowid)
            if got != fee:  # 预案与实写之间无其他写入（同锁），不可达
                raise ApiError(500, "settlement_invariant", "核销实分与预案不一致")
        self.conn.execute(
            "UPDATE tickets SET status='checked_in', checked_in_ms=? WHERE id=?", (now, t["id"]))
        self.conn.execute(
            "INSERT INTO checkins(ticket_id,order_id,station_seq,session_id,receipt_no,"
            "checked_in_ms) VALUES(?,?,?,?,?,?)",
            (t["id"], oid, st["seq"], sess["id"], receipt_no, now))
        self.conn.commit()
        resp = {"order_id": oid, "station_seq": st["seq"], "retried": False,
                "receipt_no": receipt_no, "checked_in_ms": now,
                "session_id": sess["id"], "session_code": sess["code"]}
        if enr:
            # 该站保障转为实际核销；随后用释放出的未支用款补欠款、重排其余站保障
            self._reconcile_account(enr["account_id"], now)
            resp["fee_settlement"] = self._settlement_payload(oid, st["seq"])
        return resp

    # ---- 老师：确认补场行程 ----
    def confirm_rebooking(self, oid, b):
        now = self.now()
        o = self._order(oid)
        if not o["rebooking"]:
            raise ApiError(409, "not_rebooking", "该团单不在待改签状态")
        if not o["eligible"]:
            raise ApiError(409, "not_eligible", "暂无可同时满足的完整补场，仍待协调")
        idents = b.get("sessions")
        if not idents:
            raise ApiError(400, "bad_request", "需提交余下各站的具体补场编号")
        # 仅撤销/失效的站需要补场；已签到与仍有效的持票站保留
        stations = []
        for st in self._stations(oid):
            t = self._latest_ticket(oid, st["seq"])
            if t is None or t["status"] in ("revoked", "expired"):
                stations.append(st)
        if len(idents) != len(stations):
            raise ApiError(400, "bad_request",
                           f"需要为 {len(stations)} 个未签站各选一个场次",
                           required=len(stations), given=len(idents))
        # 校验老师提交的具体行程：原场景、未停演、不早于当前、接在已签各站之后、顺序、最晚结束
        # 顺序锚点：所有保留站（已签到 + 仍有效持票）的最晚结束时刻
        anchor = self.conn.execute(
            "SELECT COALESCE(MAX(s.end_ms),0) m FROM tickets t JOIN show_sessions s ON s.id=t.session_id "
            "WHERE t.order_id=? AND t.status IN ('checked_in','held')", (oid,)).fetchone()["m"]
        prev_end, chosen = anchor, []
        for st, ident in zip(stations, idents):
            s = self._session(ident)
            if s["scene_id"] != st["scene_id"]:
                raise ApiError(409, "wrong_scene",
                               f"第 {st['seq']} 站只能改选原场景的场次",
                               required_scene_id=st["scene_id"], got_scene_id=s["scene_id"])
            if s["status"] == "cancelled":
                raise ApiError(409, "session_cancelled", f"场次 {s['code']} 已停演")
            if s["start_ms"] < now:
                raise ApiError(409, "session_started", "补场开场不得早于当前毫秒", now_ms=now)
            if s["start_ms"] < prev_end:
                raise ApiError(409, "bad_sequence", "补场开场不得早于前站结束",
                               previous_end_ms=prev_end)
            chosen.append((st, s))
            prev_end = s["end_ms"]
        if chosen and chosen[-1][1]["end_ms"] > o["latest_end_ms"]:
            raise ApiError(409, "deadline_exceeded",
                           "整条补场须在团单原定最晚结束时刻内完成",
                           latest_end_ms=o["latest_end_ms"])
        # 为该团确认全程新票：自身全程有座
        loads = self._active_loads()
        for st, s in chosen:
            if loads.get(s["id"], 0) + o["headcount"] > s["capacity"]:
                raise ApiError(409, "capacity_exceeded",
                               f"第 {st['seq']} 站场次 {s['code']} 余座不足")
        # 只有其他有资格的团仍能同时排出各自完整补场，才予确认
        others = self.conn.execute(
            "SELECT o.*, COALESCE((SELECT s2.end_ms FROM tickets t "
            "  JOIN show_sessions s2 ON s2.id=t.session_id "
            "  WHERE t.order_id=o.id AND t.status='checked_in' "
            "  ORDER BY t.station_seq DESC LIMIT 1), 0) AS anchor_end "
            "FROM group_orders o WHERE o.eligible=1 AND o.id!=? "
            "ORDER BY o.created_ms, o.id", (oid,)).fetchall()
        trial = dict(loads)
        for st, s in chosen:
            trial[s["id"]] = trial.get(s["id"], 0) + o["headcount"]
        if not self._joint_pass(others, now, trial):
            raise ApiError(409, "blocks_other_rebooking",
                           "确认该行程会挤掉其他有资格团单唯一的补场安排，已拒绝并保留原状态")
        # 通过：出票（旧 revoked 票保留作历史），团单离开待改签
        gen = self.conn.execute("SELECT COALESCE(MAX(generation),0)+1 g FROM tickets "
                                "WHERE order_id=?", (oid,)).fetchone()["g"]
        for st, s in chosen:
            self.conn.execute(
                "INSERT INTO tickets(order_id,station_seq,scene_id,session_id,generation,"
                "kind,headcount,status,created_ms) VALUES(?,?,?,?,?,'replacement',?,'held',?)",
                (oid, st["seq"], s["scene_id"], s["id"], gen, o["headcount"], now))
        self.conn.execute(
            "UPDATE group_orders SET rebooking=0, eligible=0, suggestion=NULL WHERE id=?",
            (oid,))
        self.conn.commit()
        # 刷新其余有资格团的建议（资格不变，只是其可行安排集合可能变化）
        self._recompute_eligibility(now)
        return {"order_id": oid, "confirmed": True, "generation": gen,
                "tickets": [{"seq": st["seq"], "session_id": s["id"], "code": s["code"],
                             "start_ms": s["start_ms"], "end_ms": s["end_ms"]}
                            for st, s in chosen]}

    # ==================================================================
    # 预付款结算：学校账户 / 纳入团单 / 银行来款 / 退汇 / 核销 / 补款 / 资金保障
    #
    # 资金恒等式（每笔来款）：
    #   实收净额 = 来款金额 - 累计退汇
    #   净支用   = 已入账支用(fund_uses) - 已冲回(fee_reversals)
    #   未使用余额(待用) = 实收净额 - 净支用（其中含“已保留给未来站”的份额）
    # 资金保障(fund_reservations) 只是未使用余额上的标注，每轮重算。
    # ==================================================================

    def _prepay_account(self, aid):
        r = self.conn.execute("SELECT * FROM prepay_accounts WHERE id=?",
                              (int(aid),)).fetchone()
        if not r:
            raise ApiError(404, "no_such_account", f"预付款账户 {aid} 不存在")
        return r

    def _station_fee(self, aid, oid, seq):
        r = self.conn.execute(
            "SELECT fee_cents FROM prepay_station_fees WHERE account_id=? AND order_id=? "
            "AND station_seq=?", (aid, oid, seq)).fetchone()
        if not r:
            raise ApiError(404, "no_such_fee", "该团站未登记固定费用")
        return r["fee_cents"]

    def _fingerprint(self, payload):
        return json.dumps(payload, sort_keys=True, ensure_ascii=False)

    def _journal_check(self, flow_no, fingerprint):
        """相同流水编号 + 相同内容重送 -> 取回原办理结果；编号换内容 -> 409。"""
        row = self.conn.execute("SELECT * FROM bank_journal WHERE flow_no=?",
                                (flow_no,)).fetchone()
        if row is None:
            return None
        if row["body_fingerprint"] != fingerprint:
            raise ApiError(409, "flow_no_reused",
                           "该银行流水编号已用于不同内容的办理，已用编号不能改写",
                           flow_no=flow_no, used_kind=row["kind"])
        return json.loads(row["result_json"])

    def _inflow_free_map(self, aid):
        """每笔来款当前未使用余额（分）。保留款(fund_reservations)仍属未使用，
        因为它只是标注、尚未实际支用。"""
        free = {}
        rows = self.conn.execute(
            "SELECT bi.id, "
            " bi.amount_cents "
            " - COALESCE((SELECT SUM(rf.amount_cents) FROM bank_refunds rf "
            "     WHERE rf.inflow_id=bi.id),0) "
            " - COALESCE((SELECT SUM(u.amount_cents) FROM fund_uses u "
            "     WHERE u.inflow_id=bi.id),0) "
            " + COALESCE((SELECT SUM(rv.amount_cents) FROM fee_reversals rv "
            "     JOIN fund_uses u2 ON u2.id=rv.fund_use_id WHERE u2.inflow_id=bi.id),0) AS bal "
            "FROM bank_inflows bi WHERE bi.account_id=?", (aid,)).fetchall()
        for r in rows:
            free[r["id"]] = r["bal"]
        return free

    def _applicable_inflows(self, aid, oid):
        """适用于本团的来款，先定向款（仅本团）后通用款，同类按首次入账顺序(id)。"""
        return self.conn.execute(
            "SELECT * FROM bank_inflows WHERE account_id=? AND "
            "(scope='general' OR (scope='directed' AND directed_order_id=?)) "
            "ORDER BY CASE scope WHEN 'directed' THEN 0 ELSE 1 END, id",
            (aid, oid)).fetchall()

    def _plan_allocation(self, aid, oid, amount, free):
        """不写账的足额分配预案：返回 [(inflow_id, share)...]，排不开返回 None。"""
        plan, remaining = [], amount
        for inf in self._applicable_inflows(aid, oid):
            if remaining <= 0:
                break
            avail = free.get(inf["id"], 0)
            if avail <= 0:
                continue
            take = min(avail, remaining)
            plan.append((inf["id"], take))
            remaining -= take
        return None if remaining > 0 else plan

    def _allocate(self, aid, oid, seq, amount, kind, now, free,
                  settlement_id=None, supplement_id=None):
        """按先定向后通用、同类按入账顺序实际支用 amount，写 fund_uses 并扣减 free。
        返回实分金额（补款允许只补一部分）。"""
        remaining = amount
        for inf in self._applicable_inflows(aid, oid):
            if remaining <= 0:
                break
            avail = free.get(inf["id"], 0)
            if avail <= 0:
                continue
            take = min(avail, remaining)
            use_no = self.conn.execute(
                "SELECT COALESCE(MAX(use_no),0)+1 n FROM fund_uses WHERE account_id=?",
                (aid,)).fetchone()["n"]
            self.conn.execute(
                "INSERT INTO fund_uses(account_id,inflow_id,order_id,station_seq,use_kind,"
                "amount_cents,use_no,settlement_id,supplement_id,created_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (aid, inf["id"], oid, seq, kind, take, use_no,
                 settlement_id, supplement_id, now))
            free[inf["id"]] = avail - take
            remaining -= take
        return amount - remaining

    def _reconcile_account(self, aid, now):
        """一个账户一轮完整重算（来款/退汇/纳入/签到/时钟前进后调用）：
        1) 先用适用的未支用款补已经发生的站费欠款：按原签到先后，同一站先定向款再
           通用款，不足时可补一部分；
        2) 再给未到最晚结束时刻的团保留剩余站费：按纳入先后及团内站序逐站处理，
           每站足额才保留，排不开继续下一站。每轮可挪动此前保留但未支用的款。"""
        self._prepay_account(aid)
        free = self._inflow_free_map(aid)
        # ---- 阶段1：补已发生站费欠款（按原签到先后）----
        debts = self.conn.execute(
            "SELECT e.order_id, c.station_seq, f.fee_cents, "
            " COALESCE((SELECT SUM(fu.amount_cents) FROM fund_uses fu "
            "   WHERE fu.order_id=e.order_id AND fu.station_seq=c.station_seq),0) AS used, "
            " COALESCE((SELECT SUM(fr.amount_cents) FROM fee_reversals fr "
            "   WHERE fr.order_id=e.order_id AND fr.station_seq=c.station_seq),0) AS rev "
            "FROM prepay_enrollments e "
            "JOIN checkins c ON c.order_id=e.order_id "
            "JOIN prepay_station_fees f ON f.order_id=e.order_id "
            "  AND f.station_seq=c.station_seq "
            "ORDER BY c.checked_in_ms, c.id").fetchall()
        for d in debts:
            arrears = d["fee_cents"] - d["used"] + d["rev"]
            if arrears <= 0:
                continue
            cur = self.conn.execute(
                "INSERT INTO fee_supplements(account_id,order_id,station_seq,amount_cents,"
                "created_ms) VALUES(?,?,?,0,?)", (aid, d["order_id"], d["station_seq"], now))
            sid = cur.lastrowid
            got = self._allocate(aid, d["order_id"], d["station_seq"], arrears,
                                 "supplement", now, free, supplement_id=sid)
            if got == 0:
                self.conn.execute("DELETE FROM fee_supplements WHERE id=?", (sid,))
            else:
                self.conn.execute(
                    "UPDATE fee_supplements SET amount_cents=? WHERE id=?", (got, sid))
        # ---- 阶段2：重排资金保障（每轮先清空此前保留但未支用的款）----
        self.conn.execute("DELETE FROM fund_reservations WHERE account_id=?", (aid,))
        for e in self.conn.execute(
                "SELECT * FROM prepay_enrollments WHERE account_id=? ORDER BY seq_no",
                (aid,)).fetchall():
            o = self._order(e["order_id"])
            if now >= o["latest_end_ms"]:
                continue  # 到达团单最晚结束时刻：尚未签到站的保障释放
            for st in self._stations(e["order_id"]):
                if self.conn.execute(
                        "SELECT 1 FROM checkins WHERE order_id=? AND station_seq=?",
                        (e["order_id"], st["seq"])).fetchone():
                    continue  # 已签到站不再需要保障
                fee = self._station_fee(aid, e["order_id"], st["seq"])
                if fee <= 0:
                    continue  # 零分费用站无需资金
                plan = self._plan_allocation(aid, e["order_id"], fee, free)
                if plan is None:
                    continue  # 足额才保留，排不开就继续处理下一站
                for iid, amt in plan:
                    free[iid] -= amt
                    self.conn.execute(
                        "INSERT INTO fund_reservations(account_id,order_id,station_seq,"
                        "inflow_id,amount_cents) VALUES(?,?,?,?,?)",
                        (aid, e["order_id"], st["seq"], iid, amt))
        self.conn.commit()

    # ---- 柜台：开账户 ----
    def create_prepay_account(self, b):
        now = self.now()
        school = str(b.get("school") or "").strip()
        if not school:
            raise ApiError(400, "bad_request", "需要 school（学校名称）")
        cur = self.conn.execute(
            "INSERT INTO prepay_accounts(school,created_ms) VALUES(?,?)", (school, now))
        self.conn.commit()
        return {"account_id": cur.lastrowid, "school": school, "created_ms": now}

    def list_prepay_accounts(self):
        out = []
        for r in self.conn.execute(
                "SELECT * FROM prepay_accounts ORDER BY id").fetchall():
            d = dict(r)
            d["order_ids"] = [x["order_id"] for x in self.conn.execute(
                "SELECT order_id FROM prepay_enrollments WHERE account_id=? ORDER BY seq_no",
                (r["id"],)).fetchall()]
            out.append(d)
        return out

    # ---- 柜台：把已有团单纳入账户（首次签到前；固定每原站序费用）----
    def enroll_order(self, aid, b):
        now = self.now()
        aid = self._prepay_account(aid)["id"]
        oid = int(b["order"])
        self._order(oid)
        if self.conn.execute("SELECT 1 FROM prepay_enrollments WHERE order_id=?",
                             (oid,)).fetchone():
            raise ApiError(409, "order_already_enrolled", "该团单已纳入一个预付款账户")
        if self.conn.execute("SELECT 1 FROM checkins WHERE order_id=?", (oid,)).fetchone():
            raise ApiError(409, "order_already_checked_in",
                           "已有签到记录的团单不能再纳入账户（须在首次签到前纳入）")
        stations = self._stations(oid)
        fees_in = b.get("fees")
        seqs = [st["seq"] for st in stations]
        if isinstance(fees_in, list):
            if len(fees_in) != len(stations):
                raise ApiError(400, "bad_request",
                               "fees 数量须与团单站数一致", required=len(stations),
                               given=len(fees_in))
            fee_map = {st["seq"]: int(fees_in[i]) for i, st in enumerate(stations)}
        elif isinstance(fees_in, dict):
            try:
                fee_map = {int(k): int(v) for k, v in fees_in.items()}
            except (TypeError, ValueError):
                raise ApiError(400, "bad_request", "fees 必须是 站序->费用(分) 的映射")
            if set(fee_map.keys()) != set(seqs):
                raise ApiError(400, "bad_request",
                               "fees 的站序须与团单原站序完全一致", station_seqs=seqs)
        else:
            raise ApiError(400, "bad_request",
                           "需要 fees：按原站序给出每站费用（整数分，允许 0）")
        for seq, v in fee_map.items():
            if v < 0:
                raise ApiError(400, "bad_request", "每站费用须为非负整数分")
        seq_no = self.conn.execute(
            "SELECT COALESCE(MAX(seq_no),0)+1 n FROM prepay_enrollments WHERE account_id=?",
            (aid,)).fetchone()["n"]
        self.conn.execute(
            "INSERT INTO prepay_enrollments(account_id,order_id,seq_no,created_ms) "
            "VALUES(?,?,?,?)", (aid, oid, seq_no, now))
        for st in stations:
            self.conn.execute(
                "INSERT INTO prepay_station_fees(account_id,order_id,station_seq,fee_cents) "
                "VALUES(?,?,?,?)", (aid, oid, st["seq"], fee_map[st["seq"]]))
        self.conn.commit()
        self._reconcile_account(aid, now)  # 新团单进入保障排队
        return {"account_id": aid, "order_id": oid, "enroll_seq_no": seq_no,
                "fees": [{"station_seq": s, "fee_cents": fee_map[s]} for s in seqs]}

    # ---- 柜台：登记模拟银行来款 ----
    def register_inflow(self, aid, b):
        now = self.now()
        aid = self._prepay_account(aid)["id"]
        flow_no = str(b.get("flow_no") or "").strip()
        if not flow_no:
            raise ApiError(400, "bad_request", "需要 flow_no（银行流水编号）")
        amount = int(b["amount_cents"])
        if amount <= 0:
            raise ApiError(400, "bad_request", "来款金额必须为正整数分")
        scope = b.get("scope", "general")
        if scope not in ("general", "directed"):
            raise ApiError(400, "bad_request", "scope 只能是 general 或 directed")
        directed_order_id = None
        if scope == "directed":
            if b.get("order") is None:
                raise ApiError(400, "bad_request",
                               "scope=directed 时需要 order 指定限定的团单")
            directed_order_id = int(b["order"])
            if not self.conn.execute(
                    "SELECT 1 FROM prepay_enrollments WHERE account_id=? AND order_id=?",
                    (aid, directed_order_id)).fetchone():
                raise ApiError(404, "order_not_in_account",
                               "定向来款所限定的团单不在本账户内",
                               order_id=directed_order_id)
        fp = self._fingerprint({"kind": "inflow", "amount_cents": amount,
                                "scope": scope, "order": directed_order_id})
        dup = self._journal_check(flow_no, fp)
        if dup is not None:
            dup["idempotent_replay"] = True
            return dup
        cur = self.conn.execute(
            "INSERT INTO bank_inflows(account_id,flow_no,amount_cents,scope,"
            "directed_order_id,created_ms) VALUES(?,?,?,?,?,?)",
            (aid, flow_no, amount, scope, directed_order_id, now))
        iid = cur.lastrowid
        result = {"inflow_id": iid, "account_id": aid, "flow_no": flow_no,
                  "amount_cents": amount, "scope": scope,
                  "directed_order_id": directed_order_id, "recorded_ms": now,
                  "idempotent_replay": False}
        self.conn.execute(
            "INSERT INTO bank_journal(flow_no,kind,body_fingerprint,result_json) "
            "VALUES(?,?,?,?)", (flow_no, "inflow", fp, json.dumps(result, ensure_ascii=False)))
        self.conn.commit()
        self._reconcile_account(aid, now)  # 新来款先补欠款、再排保障
        return result

    # ---- 柜台：登记模拟银行退汇通知 ----
    def register_refund(self, aid, b):
        now = self.now()
        aid = self._prepay_account(aid)["id"]
        flow_no = str(b.get("flow_no") or "").strip()
        ref_flow = str(b.get("ref_flow_no") or "").strip()
        if not flow_no or not ref_flow:
            raise ApiError(400, "bad_request",
                           "需要 flow_no（退汇通知流水）与 ref_flow_no（引用的来款流水）")
        amount = int(b["amount_cents"])
        if amount <= 0:
            raise ApiError(400, "bad_request", "退汇金额必须为正整数分")
        fp = self._fingerprint({"kind": "refund", "ref_flow_no": ref_flow,
                                "amount_cents": amount})
        # 幂等检查先于业务校验：合法退汇的重放即使累计已达上限也要取回原结果
        dup = self._journal_check(flow_no, fp)
        if dup is not None:
            dup["idempotent_replay"] = True
            return dup
        inf = self.conn.execute(
            "SELECT * FROM bank_inflows WHERE account_id=? AND flow_no=?",
            (aid, ref_flow)).fetchone()
        if not inf:
            raise ApiError(404, "no_such_inflow",
                           f"被退汇的来款流水 {ref_flow} 不存在")
        refunded = self.conn.execute(
            "SELECT COALESCE(SUM(amount_cents),0) s FROM bank_refunds WHERE inflow_id=?",
            (inf["id"],)).fetchone()["s"]
        if refunded + amount > inf["amount_cents"]:
            raise ApiError(409, "refund_exceeds_inflow",
                           "退汇累计不能超过该笔实收",
                           ref_flow_no=ref_flow, inflow_amount_cents=inf["amount_cents"],
                           already_refunded_cents=refunded, amount_cents=amount)
        # 先算清账（此时新退汇尚未落库，free map 与净支用只反映既有银行事实）：
        remaining = amount
        free = self._inflow_free_map(aid)
        # 第一步：先从这笔来款仍未实际核销也未用于补款的份额扣除（含暂时保留给
        # 未来站的款——保障只是未使用余额上的标注）。
        avail_unused = max(0, free.get(inf["id"], 0))
        from_free = min(remaining, avail_unused)
        remaining -= from_free
        # 第二步：不足部分从该来款已经支用且尚未冲回的份额扣除，从最近实际支用的
        # 一笔开始冲回，允许只冲回一部分。
        reversal_plan = []
        if remaining > 0:
            uses = self.conn.execute(
                "SELECT u.*, COALESCE((SELECT SUM(rv.amount_cents) FROM fee_reversals rv "
                "  WHERE rv.fund_use_id=u.id),0) AS rev FROM fund_uses u "
                "WHERE u.inflow_id=? ORDER BY u.use_no DESC, u.id DESC",
                (inf["id"],)).fetchall()
            for u in uses:
                if remaining <= 0:
                    break
                outstanding = u["amount_cents"] - u["rev"]
                if outstanding <= 0:
                    continue
                rv = min(outstanding, remaining)
                reversal_plan.append((u, rv))
                remaining -= rv
        if remaining > 0:
            # 恒等式保证不可达：退汇 <= 实收，而实收 = 未使用余额 + 净支用
            raise ApiError(500, "refund_broken_invariant",
                           "退汇金额超过该来款可用与净支用之和")
        # 账算平后再落库（失败整体回滚，不留半笔）
        cur = self.conn.execute(
            "INSERT INTO bank_refunds(account_id,flow_no,inflow_id,amount_cents,created_ms) "
            "VALUES(?,?,?,?,?)", (aid, flow_no, inf["id"], amount, now))
        rid = cur.lastrowid
        reversals = []
        for u, rv in reversal_plan:
            self.conn.execute(
                "INSERT INTO fee_reversals(account_id,refund_id,fund_use_id,order_id,"
                "station_seq,amount_cents,created_ms) VALUES(?,?,?,?,?,?,?)",
                (aid, rid, u["id"], u["order_id"], u["station_seq"], rv, now))
            reversals.append({"order_id": u["order_id"], "station_seq": u["station_seq"],
                              "amount_cents": rv, "use_kind": u["use_kind"],
                              "fund_use_id": u["id"]})
        result = {"refund_id": rid, "account_id": aid, "flow_no": flow_no,
                  "ref_flow_no": ref_flow, "inflow_id": inf["id"],
                  "amount_cents": amount, "deducted_from_unused_cents": from_free,
                  "reversals": reversals, "recorded_ms": now,
                  "idempotent_replay": False}
        self.conn.execute(
            "INSERT INTO bank_journal(flow_no,kind,body_fingerprint,result_json) "
            "VALUES(?,?,?,?)", (flow_no, "refund", fp, json.dumps(result, ensure_ascii=False)))
        self.conn.commit()
        # 合法退汇是已经发生的银行事实，即使造成欠款也须入账；
        # 重算：尝试用其他未支用款补欠款，并释放/重排资金保障。
        self._reconcile_account(aid, now)
        return result

    def _settlement_payload(self, oid, seq):
        s = self.conn.execute(
            "SELECT * FROM fee_settlements WHERE order_id=? AND station_seq=?",
            (oid, seq)).fetchone()
        if not s:
            return None
        shares = []
        for u in self.conn.execute(
                "SELECT u.amount_cents, u.use_kind, i.id AS inflow_id, i.flow_no, i.scope "
                "FROM fund_uses u JOIN bank_inflows i ON i.id=u.inflow_id "
                "WHERE u.settlement_id=? ORDER BY u.use_no", (s["id"],)).fetchall():
            shares.append({"inflow_id": u["inflow_id"], "flow_no": u["flow_no"],
                           "scope": u["scope"], "amount_cents": u["amount_cents"]})
        return {"settlement_id": s["id"], "station_seq": seq,
                "fee_cents": s["amount_cents"], "receipt_no": s["receipt_no"],
                "created_ms": s["created_ms"], "shares": shares}

    def _order_prepay_block(self, oid):
        e = self.conn.execute("SELECT * FROM prepay_enrollments WHERE order_id=?",
                              (oid,)).fetchone()
        if not e:
            return None
        aid = e["account_id"]
        stations = []
        for st in self._stations(oid):
            seq = st["seq"]
            fee = self._station_fee(aid, oid, seq)
            used = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM fund_uses "
                "WHERE order_id=? AND station_seq=?", (oid, seq)).fetchone()["s"]
            rev = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM fee_reversals "
                "WHERE order_id=? AND station_seq=?", (oid, seq)).fetchone()["s"]
            reserved = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM fund_reservations "
                "WHERE order_id=? AND station_seq=?", (oid, seq)).fetchone()["s"]
            checked = self.conn.execute(
                "SELECT 1 FROM checkins WHERE order_id=? AND station_seq=?",
                (oid, seq)).fetchone() is not None
            # 应补款只针对已经签到（站费已发生）的站
            arrears = max(0, fee - used + rev) if checked else 0
            guaranteed = checked or fee == 0 or reserved == fee
            stations.append({"station_seq": seq, "fee_cents": fee,
                             "checked_in": checked, "guaranteed": guaranteed,
                             "reserved_cents": reserved,
                             "paid_cents": used - rev, "arrears_cents": arrears})
        return {"account_id": aid, "enroll_seq_no": e["seq_no"], "stations": stations}

    # ---- 柜台：账户核对查询（实收 / 待用 / 已核销 / 应补款）----
    def account_detail(self, aid):
        now = self.now()
        acc = self._prepay_account(aid)
        aid = acc["id"]
        inflows = []
        for i in self.conn.execute(
                "SELECT * FROM bank_inflows WHERE account_id=? ORDER BY id", (aid,)).fetchall():
            refunded = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM bank_refunds WHERE inflow_id=?",
                (i["id"],)).fetchone()["s"]
            used = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM fund_uses WHERE inflow_id=?",
                (i["id"],)).fetchone()["s"]
            rev = self.conn.execute(
                "SELECT COALESCE(SUM(rv.amount_cents),0) s FROM fee_reversals rv "
                "JOIN fund_uses u ON u.id=rv.fund_use_id WHERE u.inflow_id=?",
                (i["id"],)).fetchone()["s"]
            reserved = self.conn.execute(
                "SELECT COALESCE(SUM(amount_cents),0) s FROM fund_reservations WHERE inflow_id=?",
                (i["id"],)).fetchone()["s"]
            refunds = [dict(r) for r in self.conn.execute(
                "SELECT id, flow_no, amount_cents, created_ms FROM bank_refunds "
                "WHERE inflow_id=? ORDER BY id", (i["id"],)).fetchall()]
            net_received = i["amount_cents"] - refunded
            unused = net_received - used + rev
            inflows.append({"inflow_id": i["id"], "flow_no": i["flow_no"],
                            "amount_cents": i["amount_cents"], "scope": i["scope"],
                            "directed_order_id": i["directed_order_id"],
                            "recorded_ms": i["created_ms"],
                            "refunded_cents": refunded, "refunds": refunds,
                            "net_received_cents": net_received,
                            "used_cents": used, "reversed_cents": rev,
                            "unused_balance_cents": unused,
                            "reserved_cents": reserved})
        orders = []
        total_settled = total_supplemented = total_reversed = total_arrears = 0
        total_reserved = 0
        for e in self.conn.execute(
                "SELECT * FROM prepay_enrollments WHERE account_id=? ORDER BY seq_no",
                (aid,)).fetchall():
            oid = e["order_id"]
            o = self._order(oid)
            st_items = []
            for st in self._stations(oid):
                seq = st["seq"]
                fee = self._station_fee(aid, oid, seq)
                checked = self.conn.execute(
                    "SELECT 1 FROM checkins WHERE order_id=? AND station_seq=?",
                    (oid, seq)).fetchone() is not None
                used = self.conn.execute(
                    "SELECT COALESCE(SUM(amount_cents),0) s FROM fund_uses "
                    "WHERE order_id=? AND station_seq=?", (oid, seq)).fetchone()["s"]
                rev = self.conn.execute(
                    "SELECT COALESCE(SUM(amount_cents),0) s FROM fee_reversals "
                    "WHERE order_id=? AND station_seq=?", (oid, seq)).fetchone()["s"]
                # 应补款只针对已经签到（站费已发生）的站；未签到站由资金保障覆盖
                arrears = max(0, fee - used + rev) if checked else 0
                total_arrears += arrears
                reservation = [{"inflow_id": r["inflow_id"],
                                "flow_no": self.conn.execute(
                                    "SELECT flow_no FROM bank_inflows WHERE id=?",
                                    (r["inflow_id"],)).fetchone()["flow_no"],
                                "amount_cents": r["amount_cents"]}
                               for r in self.conn.execute(
                                    "SELECT * FROM fund_reservations WHERE order_id=? "
                                    "AND station_seq=? ORDER BY id", (oid, seq)).fetchall()]
                reserved_sum = sum(r["amount_cents"] for r in reservation)
                total_reserved += reserved_sum
                supplements = [dict(r) for r in self.conn.execute(
                    "SELECT id, amount_cents, created_ms FROM fee_supplements "
                    "WHERE order_id=? AND station_seq=? ORDER BY id", (oid, seq)).fetchall()]
                total_supplemented += sum(r["amount_cents"] for r in supplements)
                reversals = [dict(r) for r in self.conn.execute(
                    "SELECT id, fund_use_id, amount_cents, created_ms FROM fee_reversals "
                    "WHERE order_id=? AND station_seq=? ORDER BY id", (oid, seq)).fetchall()]
                total_reversed += sum(r["amount_cents"] for r in reversals)
                st_items.append({
                    "station_seq": seq, "fee_cents": fee, "checked_in": checked,
                    "guaranteed": checked or fee == 0 or reserved_sum == fee,
                    "reserved_cents": reserved_sum, "reservation": reservation,
                    "settlement": self._settlement_payload(oid, seq),
                    "supplements": supplements, "reversals": reversals,
                    "paid_cents": used - rev, "arrears_cents": arrears})
                if checked:
                    total_settled += fee
            orders.append({"order_id": oid, "name": o["name"],
                           "enroll_seq_no": e["seq_no"],
                           "latest_end_ms": o["latest_end_ms"],
                           "guarantee_open": now < o["latest_end_ms"],
                           "stations": st_items})
        gross = sum(i["amount_cents"] for i in inflows)
        refunded_all = sum(i["refunded_cents"] for i in inflows)
        net_all = gross - refunded_all
        unused_all = sum(i["unused_balance_cents"] for i in inflows)
        return {"account_id": aid, "school": acc["school"], "now_ms": now,
                "summary": {
                    "received_cents": gross,                 # 来款总额
                    "refunded_cents": refunded_all,          # 累计退汇
                    "net_received_cents": net_all,           # 实收（银行事实净额）
                    "settled_cents": total_settled,          # 已核销
                    "supplemented_cents": total_supplemented,  # 已补款
                    "reversed_cents": total_reversed,        # 累计冲回
                    "outstanding_arrears_cents": total_arrears,  # 应补款
                    "reserved_cents": total_reserved,        # 待用款中已保留的金额
                    "unused_balance_cents": unused_all},      # 待用（未使用余额）
                "inflows": inflows, "orders": orders}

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
                        "DELETE FROM checkins; DELETE FROM tickets; DELETE FROM order_stations; "
                        "DELETE FROM group_orders; DELETE FROM show_sessions; "
                        "DELETE FROM fee_reversals; DELETE FROM fund_reservations; "
                        "DELETE FROM fee_supplements; DELETE FROM fund_uses; "
                        "DELETE FROM fee_settlements; DELETE FROM bank_journal; "
                        "DELETE FROM bank_refunds; DELETE FROM bank_inflows; "
                        "DELETE FROM prepay_station_fees; DELETE FROM prepay_enrollments; "
                        "DELETE FROM prepay_accounts; DELETE FROM meta;")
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
                # ---- 停演改签 ----
                if method == "POST" and seg == ["sessions"]:
                    return app.create_session(body)
                if method == "GET" and seg == ["sessions"]:
                    return app.list_sessions(
                        scene_id=int(query["scene_id"]) if "scene_id" in query else None,
                        include_cancelled=query.get("include_cancelled") in ("1", "true"))
                if method == "POST" and len(seg) == 3 and seg[0] == "sessions" \
                        and seg[2] == "cancel":
                    return app.cancel_session(seg[1], body)
                if method == "POST" and seg == ["orders"]:
                    return app.create_order(body)
                if method == "GET" and seg == ["orders"]:
                    return app.list_orders()
                if method == "GET" and len(seg) == 2 and seg[0] == "orders":
                    return app.order_detail(int(seg[1]))
                if method == "POST" and len(seg) == 3 and seg[0] == "orders" \
                        and seg[2] == "checkin":
                    return app.checkin(int(seg[1]), body)
                if method == "POST" and len(seg) == 3 and seg[0] == "orders" \
                        and seg[2] == "rebook":
                    return app.confirm_rebooking(int(seg[1]), body)
                # ---- 预付款结算 ----
                if method == "POST" and seg == ["prepay-accounts"]:
                    return app.create_prepay_account(body)
                if method == "GET" and seg == ["prepay-accounts"]:
                    return app.list_prepay_accounts()
                if method == "GET" and len(seg) == 3 and seg[0] == "prepay-accounts" \
                        and seg[2] == "detail":
                    return app.account_detail(int(seg[1]))
                if method == "POST" and len(seg) == 3 and seg[0] == "prepay-accounts" \
                        and seg[2] == "enrollments":
                    return app.enroll_order(int(seg[1]), body)
                if method == "POST" and len(seg) == 3 and seg[0] == "prepay-accounts" \
                        and seg[2] == "inflows":
                    return app.register_inflow(int(seg[1]), body)
                if method == "POST" and len(seg) == 3 and seg[0] == "prepay-accounts" \
                        and seg[2] == "refunds":
                    return app.register_refund(int(seg[1]), body)
                if method == "GET" and seg == ["clock"]:
                    return {"now_ms": app.now()}
                if method == "POST" and seg == ["clock"]:
                    now = app.now()
                    if "set_ms" in body:
                        target = int(body["set_ms"])
                        if target < now:
                            raise ApiError(409, "clock_backward",
                                           "模拟时钟只向前运营，不能回拨",
                                           now_ms=now, requested_ms=target)
                        now = target
                    now += int(body.get("advance_ms", 0))
                    app._set_meta("now", now)
                    # 时钟前进可能使未签到票失效，并改变补场可行性与排队次序
                    app._recompute_eligibility(now)
                    # 时钟前进也可能释放/保留预付款资金保障（最晚结束时刻、补欠款）
                    for r in app.conn.execute(
                            "SELECT id FROM prepay_accounts ORDER BY id").fetchall():
                        app._reconcile_account(r["id"], now)
                    return {"now_ms": now}
            raise ApiError(404, "not_found", f"未知路由 {method} /{'/'.join(seg)}")

        def do_GET(self):
            try:
                self._send(200, self._route("GET"))
            except ApiError as e:
                app.conn.rollback()
                self._send(e.status, e.payload)
            except Exception as e:  # noqa
                app.conn.rollback()
                self._send(500, {"error": "internal", "message": str(e)})

        def do_POST(self):
            try:
                self._send(200, self._route("POST"))
            except ApiError as e:
                app.conn.rollback()
                self._send(e.status, e.payload)
            except Exception as e:  # noqa
                app.conn.rollback()
                self._send(500, {"error": "internal", "message": str(e)})

        def log_message(self, *args):
            pass

    return Handler


def create_server(port, db_path="museum.db"):
    # ThreadingHTTPServer 接受并发连接；App.lock 与 SQLite 串行化所有写操作，
    # 任意并发请求的最终状态都等价于某个完整办理顺序。
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(App(db_path)))
    srv.daemon_threads = True
    return srv


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="科技馆共享彩灯/讲解触发模拟后端")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--db", default="museum.db")
    args = ap.parse_args()
    srv = create_server(args.port, args.db)
    print(f"listening on http://127.0.0.1:{args.port}  db={args.db}")
    srv.serve_forever()
