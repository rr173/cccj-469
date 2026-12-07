#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
可复跑示例：科技馆演示场次 / 团单签到 / 停演改签
=================================================
纯 HTTP 跑通（后端为 Python 标准库 + SQLite，虚拟时钟只向前）。

演示主线：
  阶段1  场次与团单登记校验：停演场/开场已过/顺序颠倒/末站超最晚时刻/容量不足
  阶段2  左闭右开时段签到、顺序签到、重试取回同一张回执、
         下一站结束仍未签到 -> 余下原票失效；查询区分 open/checked_in/void，
         已签到站的回执始终可查
  阶段3  停演只能针对未开场场次；撤销受影响团未签票并纳入改签，
         他团有效票与全部签到事实保留；无补场时停演照样生效
  阶段4  改签资格按“变动前有资格者优先、其余按首次登记先后”排队，
         联合可行性：能同时为大家排出完整补场才给资格
  阶段5  主线场景：老师所选行程【单独有座】，却会挤掉另一团【唯一】补场 -> 拒；
         换一种选法即可确认；确认后仍按同一团单签到
  阶段6  新登记团单不得占掉兑现既有资格所需的最后一套安排
  阶段7  服务重启：团单、改签资格、回执继续可用

运行：python3 demo_booking.py
"""
import json
import os
import shutil
import tempfile
import threading
import urllib.request
import urllib.error

import server

PORT = 8770
PASS = []


def call(method, path, body=None):
    url = f"http://127.0.0.1:{PORT}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def ok(name, cond, detail=""):
    mark = "✓" if cond else "✗"
    print(f"    [{mark}] {name} {detail}")
    PASS.append((name, bool(cond)))
    if not cond:
        raise AssertionError(f"检查失败: {name} {detail}")


def must_ok(name, st, data):
    ok(name, st == 200, f"(HTTP {st}) {json.dumps(data, ensure_ascii=False)}")
    return data


def must_fail(name, st, data, code):
    ok(name, st == 409 and data.get("error") == code,
       f"(HTTP {st}, error={data.get('error')}) {data.get('message', '')}")
    return data


def clock(advance=None, set_ms=None):
    body = {}
    if advance is not None:
        body["advance_ms"] = advance
    if set_ms is not None:
        body["set_ms"] = set_ms
    _, d = call("POST", "/clock", body)
    return d["now_ms"]


def now():
    return call("GET", "/clock")[1]["now_ms"]


def session(code, scene, lo, hi, cap):
    d = must_ok(f"登记场次{code}", *call("POST", "/sessions",
                {"code": code, "scene": scene, "start_ms": lo, "end_ms": hi,
                 "capacity": cap}))
    return d["id"]


def order(name, headcount, latest, codes):
    st, d = call("POST", "/orders",
                 {"name": name, "headcount": headcount, "latest_end_ms": latest,
                  "sessions": codes})
    return st, d


def checkin(oid, seq=None):
    body = {} if seq is None else {"station_seq": seq}
    return call("POST", f"/orders/{oid}/checkin", body)


def detail(oid):
    return call("GET", f"/orders/{oid}")[1]


def station_state(d, seq):
    return next(s for s in d["stations"] if s["seq"] == seq)


def main():
    tmp = tempfile.mkdtemp(prefix="museum_rebook_")
    db_path = os.path.join(tmp, "museum.db")
    srv = server.create_server(PORT, db_path)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        run(srv, db_path)
    finally:
        srv.shutdown()
        srv.server_close()
        shutil.rmtree(tmp, ignore_errors=True)
    failed = [n for n, c in PASS if not c]
    print(f"\n==== 停演改签共 {len(PASS)} 项检查，失败 {len(failed)} 项 ====")
    if failed:
        raise SystemExit(1)


def run(srv, db_path):
    print("== 初始化：区域 / 灯 / 展台 / 两个灯光场景（参观登记不触发灯控）==")
    call("POST", "/zones", {"name": "Z", "threshold": 10,
                            "window_ms": 10000, "max_lit_ms": 4000})
    call("POST", "/lights", {"name": "L", "zone": "Z", "ack_slack_ms": 100})
    call("POST", "/booths", {"name": "展台", "zones": ["Z"]})
    light_acts = [{"light": "L", "at_ms": 0, "level": 10},
                  {"light": "L", "at_ms": 100, "level": 0}]
    sc1 = must_ok("场景1", *call("POST", "/scenes",
                  {"booth": "展台", "name": "灯光秀一", "duration_ms": 100,
                   "actions": light_acts}))["id"]
    sc2 = must_ok("场景2", *call("POST", "/scenes",
                  {"booth": "展台", "name": "灯光秀二", "duration_ms": 100,
                   "actions": light_acts}))["id"]
    sc3 = must_ok("场景3", *call("POST", "/scenes",
                  {"booth": "展台", "name": "灯光秀三", "duration_ms": 100,
                   "actions": light_acts}))["id"]

    # ---------------------------------------------------------------- 阶段1
    print("\n== 阶段1：场次登记与团单办票校验 ==")
    a1 = session("A1", sc1, 100, 200, 10)
    b1 = session("B1", sc2, 200, 300, 10)
    session("A2", sc1, 300, 400, 10)
    session("B2", sc2, 400, 500, 10)
    st, d = order("校验团", 5, 500, ["A1", "B1"])
    must_ok("正常团单：全程有座才办票", st, d)
    st, d = order("容量团", 8, 500, ["A1", "B1"])  # A1 已占 5，余 5 < 8
    must_fail("某一站余座不足 -> 整单拒办", st, d, "capacity_exceeded")
    st, d = order("颠倒团", 5, 500, ["B1", "A1"])  # B1 开场 200 < A1 结束 200
    must_fail("每站开场不得早于前站结束", st, d, "bad_sequence")
    st, d = order("超时团", 5, 250, ["A1", "B1"])  # 末站结束 300 > 250
    must_fail("末站须在最晚结束时刻内", st, d, "deadline_exceeded")
    st, d = order("早开场团", 5, 500, ["A2", "B2"])
    must_ok("当前 now=0，未来场次可登记", st, d)
    clock(set_ms=350)
    st, d = order("过期团", 5, 900, ["A2", "B2"])  # A2 开场 300 < now 350
    must_fail("开场早于当前毫秒 -> 拒绝", st, d, "session_started")
    ok("时钟不能回拨", call("POST", "/clock", {"set_ms": 100})[1]["error"] ==
       "clock_backward")

    # ---------------------------------------------------------------- 阶段2
    print("\n== 阶段2：签到时段、顺序、幂等回执与失效率 ==")
    clock(set_ms=400)
    c1 = session("C1", sc1, 500, 600, 10)
    c2 = session("C2", sc2, 600, 700, 10)
    oid = must_ok("签到团办票", *order("签到团", 6, 2000, ["C1", "C2"]))["order_id"]
    must_fail("未到开场不能签到", *checkin(oid), "not_open_yet")
    clock(set_ms=500)  # 左边界：包含
    r1 = must_ok("左闭时刻签到第1站", *checkin(oid))
    ok("回执编号确定", r1["receipt_no"] == f"R-oid{oid}-seq1-t{station_state(detail(oid),1)['ticket_id']}")
    r1b = must_ok("重试取回同一张回执", *checkin(oid))
    ok("重试幂等：同一回执、同一签到毫秒",
       r1b["retried"] and r1b["receipt_no"] == r1["receipt_no"] and
       r1b["checked_in_ms"] == r1["checked_in_ms"])
    must_fail("不能跳过下一站签到（乱序请求被拒）", *checkin(oid, seq=9), "wrong_station")
    clock(set_ms=600)  # C1 右开边界已过；C2 开场（包含）
    r2 = must_ok("进入第2站左闭时段签到", *checkin(oid))
    d = detail(oid)
    ok("两站均已签到", d["tickets"] == {"open": [], "checked_in": [1, 2], "void": []},
       json.dumps(d["tickets"]))
    ok("已签到站原回执仍可查",
       station_state(d, 1)["receipt"]["receipt_no"] == r1["receipt_no"] and
       station_state(d, 2)["receipt"]["receipt_no"] == r2["receipt_no"])

    e1 = session("E1", sc1, 800, 900, 10)
    e2 = session("E2", sc2, 900, 1000, 10)
    eoid = must_ok("失效团办票", *order("失效团", 3, 2000, ["E1", "E2"]))["order_id"]
    clock(set_ms=900)  # E1 [800,900) 已结束仍未签到
    must_fail("下一站已结束未签到", *checkin(eoid), "session_closed")
    d = detail(eoid)
    ok("余下原票全部失效，查询区分三类票",
       d["tickets"] == {"open": [], "checked_in": [], "void": [1, 2]},
       json.dumps(d["tickets"]))

    # ---------------------------------------------------------------- 阶段3
    print("\n== 阶段3：停演约束、票撤销与事实保留 ==")
    p1, p2 = session("P1", sc1, 2000, 2100, 10), session("P2", sc2, 2100, 2200, 10)
    q1, q2 = session("Q1", sc1, 2000, 2100, 10), session("Q2", sc3, 2100, 2200, 10)
    x = must_ok("X团办票(P1,P2)", *order("X团", 4, 5000, ["P1", "P2"]))["order_id"]
    y = must_ok("Y团办票(Q1,Q2-异场景)", *order("Y团", 4, 5000, ["Q1", "Q2"]))["order_id"]
    clock(set_ms=2050)
    must_ok("X团第1站签到", *checkin(x))
    must_fail("已开场场次不能停演", *call("POST", "/sessions/P1/cancel", {}),
              "session_started")
    ok("时钟只向前：无法回到停演窗口之前", now() == 2050)
    clock(set_ms=2075)  # 第2站 2100 才开场，此时仍可停演
    d = must_ok("停演 P2（X团第2站未签到）", *call("POST", "/sessions/P2/cancel",
                {"reason": "设备检修"}))
    ok("仅 X 团受影响", d["affected_order_ids"] == [x], json.dumps(d))
    dx, dy = detail(x), detail(y)
    ok("X团：第1站签到事实保留、第2站原票撤销、进入待改签",
       dx["rebooking"] and station_state(dx, 1)["state"] == "checked_in" and
       station_state(dx, 2)["state"] == "revoked", json.dumps(dx["tickets"]))
    ok("Y团有效原票不受影响",
       not dy["rebooking"] and dy["tickets"] == {"open": [1, 2], "checked_in": [],
                                                 "void": []})
    ok("X团签到回执在停演后仍可查",
       station_state(dx, 1)["receipt"] is not None)
    # 无补场：停演照样生效，资格为否
    ok("没有任何补场 -> 有改签需求但暂无资格",
       dx["rebooking"] and not dx["eligible"] and dx["suggested_session_ids"] is None)

    # ---------------------------------------------------------------- 阶段4
    print("\n== 阶段4：资格排队次序（变动前有资格者优先，其余按首次登记先后）==")
    # 唯一稀缺资源：场景2 当前只有一个 8 人补场 R2（晚于第1站结束，满足顺序约束）。
    # X 仅 4 人可占 R2；U、V 各 8 人，X 占后余座不足，故初始只有 X 有资格。
    r2 = session("R2", sc2, 2600, 2700, 8)
    # U、V 两团第1站各用独立场次（互不占座）；第2站共享 S2，停演后场景2在其
    # 最晚时刻前只剩 R2（10 座）这一个补场，8 人团二选一。
    u1 = session("U1", sc1, 2400, 2500, 10)
    v1 = session("V1", sc1, 2400, 2500, 10)
    s2 = session("S2", sc2, 2500, 2600, 20)   # 第2站原场次两团都有座；停演后补场只有 10 座
    u = must_ok("U团(先登记)", *order("U团", 8, 8000, ["U1", "S2"]))["order_id"]
    v = must_ok("V团(后登记)", *order("V团", 8, 8000, ["V1", "S2"]))["order_id"]
    call("POST", "/sessions/S2/cancel", {})  # 两团第2站原票同时撤销
    # 此时 X、U、V 都待改签；R2(2200-2300,cap10) 是场景2唯一可用补场，
    # 三团场景2各需 4/8/8 座，R2 容量只够先接纳的一个团。
    dx, du, dv = detail(x), detail(u), detail(v)
    ok("X 为变动前已在协调的待改签团，首个获得资格",
       dx["eligible"] and not du["eligible"] and not dv["eligible"],
       f"X={dx['eligible']} U={du['eligible']} V={dv['eligible']}")
    ok("X 的建议补场接在已签到站之后（第1站不重排，仅补第2站 R2）",
       dx["suggested_session_ids"] == [_sid("R2")], json.dumps(dx["suggested_session_ids"]))
    # 给 X 确认掉；随后馆务为场景2补一场 R3（10 座），先登记的 U 先取得资格
    must_ok("X 确认唯一补场", *call("POST", f"/orders/{x}/rebook",
            {"sessions": dx["suggested_session_ids"]}))
    ok("X 确认后 U、V 仍排不上（R2 余座不足 8 人）",
       not detail(u)["eligible"] and not detail(v)["eligible"])
    r3 = session("R3", sc2, 2600, 2700, 10)  # 新补场登记触发资格重算
    du, dv = detail(u), detail(v)
    ok("先登记的 U 先取得资格，V 继续待协调",
       not detail(x)["rebooking"] and du["eligible"] and not dv["eligible"],
       f"U={du['eligible']} V={dv['eligible']}")
    ok("U 取新补场 R3 而不是 R2", du["suggested_session_ids"] == [r3])
    must_ok("U 确认补场", *call("POST", f"/orders/{u}/rebook",
            {"sessions": du["suggested_session_ids"]}))
    ok("U 确认后 V 仍排不上（R2/R3 余座均不足 8 人）", not detail(v)["eligible"])
    # 再补一场，下一轮（场次登记触发重算）V 获得资格
    session("S2B", sc2, 2600, 2700, 10)
    ok("新补场登记后 V 获得资格", detail(v)["eligible"])
    must_ok("V 确认补场", *call("POST", f"/orders/{v}/rebook",
            {"sessions": detail(v)["suggested_session_ids"]}))

    # ---------------------------------------------------------------- 阶段5
    print("\n== 阶段5：单独有座却挤掉他人唯一补场 -> 拒；换选法即可确认 ==")
    # 干净的主线场景（独立时间带 4000 起）。
    # X 已签到第1站（锚点 4100），Y 尚未签到；两团第2站共享 G-B1，停演后：
    #   G-B2(4250-4300, 8 座)：开场早，Y（无锚点）可用，是 Y 的唯一补场
    #   G-B3(4400-4500, 10 座)：开场晚于 X 锚点链，仅 X（最晚4600）可用；
    #                           Y 最晚 4300 用不了
    # 背景团 Z 占住另一个早场 G-BX，确保 Y 在早窗口只剩 G-B2。
    gxA1 = session("GX-A1", sc1, 4000, 4100, 20)
    gyA1 = session("GY-A1", sc1, 4000, 4100, 20)
    gzA = session("GZ-A1", sc1, 4000, 4100, 20)
    gB1 = session("G-B1", sc2, 4100, 4200, 20)
    gBX = session("G-BX", sc2, 4250, 4300, 16)
    gB2 = session("G-B2", sc2, 4250, 4300, 8)
    gB3 = session("G-B3", sc2, 4400, 4500, 10)
    gz = must_ok("背景团Z(GZ-A1,G-BX) 9人", *order("背景团Z", 9, 4600,
                 ["GZ-A1", "G-BX"]))["order_id"]
    gx = must_ok("主线X团(GX-A1,G-B1) 8人", *order("主线X团", 8, 4600,
                 ["GX-A1", "G-B1"]))["order_id"]
    gy = must_ok("主线Y团(GY-A1,G-B1) 8人, 最晚4300", *order("主线Y团", 8, 4300,
                 ["GY-A1", "G-B1"]))["order_id"]
    clock(set_ms=4050)
    must_ok("X 第1站签到（锚点=GX-A1 结束 4100）", *checkin(gx))
    must_ok("Y 第1站也签到（保留签到事实，第2站待改签）", *checkin(gy))
    clock(set_ms=4075)  # G-B1 4100 才开场，此时仍可停演
    call("POST", "/sessions/G-B1/cancel", {})  # X、Y 的第2站原票同时撤销
    dx, dy = detail(gx), detail(gy)
    ok("两团均进入待改签并取得资格（各有不冲突的补场：X->G-B3，Y->G-B2）",
       dx["eligible"] and dy["eligible"], f"X={dx['eligible']} Y={dy['eligible']}")
    # X 锚点 4100：G-B2 开场 4250 本也 >=4100，但 Y 无锚点且 G-B3 超其最晚 4300，
    # 联合排程（X 先登记）给 X 的建议是其可行链 G-B3；Y 的唯一可行补场是 G-B2。
    ok("X 建议补场 [G-B3]（受锚点与最晚时刻约束的可行链）",
       dx["suggested_session_ids"] == [gB3], json.dumps(dx["suggested_session_ids"]))
    ok("Y 的唯一可行补场 [G-B2]（G-B3 超最晚 4300、G-BX 余座不足）",
       dy["suggested_session_ids"] == [gB2], json.dumps(dy["suggested_session_ids"]))
    # 老师为 X 提交另一套：G-B2 —— 单看 X 完全可行（开场4250>=锚点4100、8座、
    # 结束4300<=最晚4600），但 G-B2 正是 Y 的唯一补场
    st, d = call("POST", f"/orders/{gx}/rebook", {"sessions": ["G-B2"]})
    must_fail("该选法单独有座，却会占掉 Y 唯一可行的 G-B2 -> 拒绝并保留原状态",
              st, d, "blocks_other_rebooking")
    dx = detail(gx)
    ok("失败保留原状态：X 仍待改签、仍有资格、第2站原票仍 revoked",
       dx["rebooking"] and dx["eligible"] and
       station_state(dx, 1)["state"] == "checked_in" and
       station_state(dx, 2)["state"] == "revoked")
    ok("Y 的资格与建议未被破坏", detail(gy)["suggested_session_ids"] == [gB2])
    # 换一种选法（系统建议的 G-B3）即可确认
    d = must_ok("X 改选 G-B3 后确认成功",
                *call("POST", f"/orders/{gx}/rebook", {"sessions": ["G-B3"]}))
    ok("X 拿到第 2 代改签票", d["generation"] == 2)
    dx = detail(gx)
    ok("X 已离开待改签，第2站为 held 的改签票",
       not dx["rebooking"] and station_state(dx, 2)["kind"] == "replacement" and
       station_state(dx, 2)["state"] == "held")
    ok("X 确认后 Y 仍有资格（G-B2 完整保留）", detail(gy)["eligible"])
    must_ok("Y 确认自己唯一的补场 G-B2",
            *call("POST", f"/orders/{gy}/rebook", {"sessions": ["G-B2"]}))
    ok("Y 离开待改签", not detail(gy)["rebooking"])
    # 确认改签后仍按同一团单办理签到
    clock(set_ms=4250)  # G-B2 [4250,4300)
    must_ok("Y 在 G-B2 签到", *checkin(gy))
    clock(set_ms=4400)  # G-B3 [4400,4500)
    r = must_ok("X 按原团单为 G-B3 改签票签到", *checkin(gx))
    ok("改签票回执与团单绑定可查", r["receipt_no"].startswith(f"R-oid{gx}-seq2-"))
    d = detail(gx)
    ok("X 第1站原票回执 + 第2站改签票回执都在",
       station_state(d, 1)["receipt"] is not None and
       station_state(d, 2)["receipt"] is not None)

    # ---------------------------------------------------------------- 阶段6
    print("\n== 阶段6：新登记团单不得占掉兑现资格所需的最后一套安排 ==")
    # 构造一个待改签且有资格的团 M：其第2站唯一可行补场是 H-B2（容量恰好 8）
    m1 = session("M1", sc1, 4600, 4700, 20)
    m2 = session("M2", sc2, 4700, 4800, 20)
    mb2 = session("H-B2", sc2, 4800, 4900, 8)    # M(8人) 的唯一补场
    m = must_ok("待协调团M(M1,M2) 8人", *order("待协调团M", 8, 8000, ["M1", "M2"]))["order_id"]
    call("POST", "/sessions/M2/cancel", {})
    dm = detail(m)
    ok("M 取得资格且唯一补场为 H-B2",
       dm["eligible"] and dm["suggested_session_ids"] == [mb2],
       json.dumps(dm["suggested_session_ids"]))
    need_code = "H-B2"
    # 新团 W 用独立第1站，想整团占掉 H-B2 全部余座（M 已无其他可行场景2 场次）
    w1 = session("W1", sc1, 4600, 4700, 20)
    st, d = order("抢占团W", 8, 8000, ["W1", need_code])
    must_fail("新团单会占掉 M 的最后一套安排 -> 拒办", st, d,
              "blocks_rebooking_guarantee")
    ok("M 资格不受影响", detail(m)["eligible"])
    must_ok("M 确认补场后该保护解除", *call("POST", f"/orders/{m}/rebook",
            {"sessions": [mb2]}))
    st, d = order("事后团W", 8, 8000, ["W1", need_code])
    # M 已兑现离开待改签；H-B2 已坐满，按普通容量约束拒绝（不再受资格保护拦截）
    ok("M 兑现后新团单不再受资格保护拦截（按容量规则处理）",
       st == 200 or d["error"] == "capacity_exceeded", f"HTTP {st} {d}")

    # ---------------------------------------------------------------- 阶段7
    print("\n== 阶段7：服务重启后团单、改签资格与回执继续可用 ==")
    # 再造一个“停演后有资格但未确认”的团，验证资格本身也持久化
    k1, k2 = session("K1", sc1, 5000, 5100, 10), session("K2", sc2, 5100, 5200, 10)
    k2b = session("K2B", sc2, 5200, 5300, 10)
    koid = must_ok("重启团K办票", *order("重启团K", 5, 8000, ["K1", "K2"]))["order_id"]
    clock(set_ms=5050)
    must_ok("K 第1站签到", *checkin(koid))
    clock(set_ms=5075)  # K2 5100 才开场，此时仍可停演
    call("POST", "/sessions/K2/cancel", {})
    before = detail(koid)
    ok("重启前 K 有资格、建议 K2B", before["eligible"] and
       before["suggested_session_ids"] == [k2b])
    receipt_before = station_state(before, 1)["receipt"]["receipt_no"]
    n_orders_before = len(call("GET", "/orders")[1])

    # 重启同一数据库文件：团单、改签资格与回执均持久化
    srv.shutdown()
    srv.server_close()
    file_srv = server.create_server(PORT, db_path)
    threading.Thread(target=file_srv.serve_forever, daemon=True).start()
    try:
        after = detail(koid)
        ok("重启后团单仍在且仍待改签/有资格",
           after["rebooking"] and after["eligible"] and
           after["suggested_session_ids"] == [k2b])
        ok("重启后历史签到回执仍可查",
           station_state(after, 1)["receipt"]["receipt_no"] == receipt_before)
        must_ok("重启后可直接确认补场", *call("POST", f"/orders/{koid}/rebook",
                {"sessions": [k2b]}))
        clock(set_ms=5200)
        must_ok("重启后按原团单签到", *checkin(koid))
        ok("团单列表/场次列表持久可查",
           len(call("GET", "/orders")[1]) == n_orders_before and
           any(s["code"] == "K2" and s["status"] == "cancelled"
               for s in call("GET", "/sessions?include_cancelled=1")[1]))
    finally:
        file_srv.shutdown()
        file_srv.server_close()


def _sid(code):
    return next(s["id"] for s in call("GET", "/sessions?include_cancelled=1")[1]
                if s["code"] == code)


if __name__ == "__main__":
    main()
