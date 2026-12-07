#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
可复跑示例：研学预付款结算（学校账户 / 模拟银行来款 / 部分退汇 / 核销 / 补款 / 资金保障）
=====================================================================================
纯 HTTP 跑通（Python 标准库 + SQLite，虚拟时钟只向前，金额统一为整数分）。

演示主线（柜台沿 HTTP 接口跟踪一次部分退汇）：
  阶段1  开账户、团单首次签到前纳入并固定每原站序费用（允许 0 分）；
         已签到/已纳入团单的拒绝规则；未纳入团单照常签到
  阶段2  银行来款（通用/定向）、流水幂等与“已用编号不能改写”；
         资金保障按纳入先后、团内站序足额保留，排不开的站无保障
  阶段3  老团第1站签到核销（核销单可查各笔来款实付份额，重试取回原回执/原核销单）；
         部分退汇先冲最近支用 -> 产生欠款 -> 自动补款，补款挪动了另一团的保障
  阶段4  一笔新来款恢复另一团的资金保障
  阶段5  继续签到后，退回“用于补款的那笔来款”：补款被冲回、同一分站费只欠一次，
         历史回执与原核销单不改，欠款逐站可核对
  阶段6  再来款先补欠款；最晚结束时刻到达后，未签到站保障释放
  阶段7  定向款优先于通用款、零分费用站正常核销
  阶段8  无足额保障不能签到（票不撤销），来款后即可签到
  阶段9  并发：并行来款账目一致；同流水并发重送只有一笔登记、其余取回同结果
  阶段10 重启同一数据库：账目、回执、保障与补款历史继续可用

运行：python3 demo_prepay.py
"""
import json
import os
import shutil
import tempfile
import threading
import urllib.request
import urllib.error

import server

PORT = 8780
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
    ok(name, st in (400, 404, 409) and data.get("error") == code,
       f"(HTTP {st}, error={data.get('error')}) {data.get('message', '')}")
    return data


def clock(set_ms=None, advance=None):
    body = {}
    if set_ms is not None:
        body["set_ms"] = set_ms
    if advance is not None:
        body["advance_ms"] = advance
    return call("POST", "/clock", body)[1]["now_ms"]


def session(code, scene, lo, hi, cap=20):
    return must_ok(f"登记场次{code}", *call("POST", "/sessions",
                   {"code": code, "scene": scene, "start_ms": lo, "end_ms": hi,
                    "capacity": cap}))["id"]


def order(name, codes, latest, headcount=5):
    return must_ok(f"团单{name}办票", *call("POST", "/orders",
                   {"name": name, "headcount": headcount, "latest_end_ms": latest,
                    "sessions": codes}))["order_id"]


def acc(aid):
    return call("GET", f"/prepay-accounts/{aid}/detail")[1]


def order_pre(oid):
    return call("GET", f"/orders/{oid}")[1]["prepay"]


def st_pre(oid, seq):
    return next(s for s in order_pre(oid)["stations"] if s["station_seq"] == seq)


def acc_order(a, oid):
    return next(o for o in a["orders"] if o["order_id"] == oid)


def acc_st(a, oid, seq):
    return next(s for s in acc_order(a, oid)["stations"] if s["station_seq"] == seq)


def inflow(aid, flow_no, amount, scope="general", order_id=None):
    body = {"flow_no": flow_no, "amount_cents": amount, "scope": scope}
    if order_id is not None:
        body["order"] = order_id
    return call("POST", f"/prepay-accounts/{aid}/inflows", body)


def refund(aid, flow_no, ref_flow_no, amount):
    return call("POST", f"/prepay-accounts/{aid}/refunds",
                {"flow_no": flow_no, "ref_flow_no": ref_flow_no,
                 "amount_cents": amount})


def checkin(oid):
    return call("POST", f"/orders/{oid}/checkin", {})


def main():
    tmp = tempfile.mkdtemp(prefix="museum_prepay_")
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
    print(f"\n==== 预付款结算共 {len(PASS)} 项检查，失败 {len(failed)} 项 ====")
    if failed:
        raise SystemExit(1)


def run(srv, db_path):
    print("== 初始化：区域 / 灯 / 展台 / 灯光场景（参观登记不触发灯控）==")
    call("POST", "/zones", {"name": "Z", "threshold": 10,
                            "window_ms": 10000, "max_lit_ms": 4000})
    call("POST", "/lights", {"name": "L", "zone": "Z", "ack_slack_ms": 100})
    call("POST", "/booths", {"name": "展台", "zones": ["Z"]})
    acts = [{"light": "L", "at_ms": 0, "level": 10},
            {"light": "L", "at_ms": 100, "level": 0}]
    sc = must_ok("灯光场景", *call("POST", "/scenes",
                 {"booth": "展台", "name": "研学讲解", "duration_ms": 100,
                  "actions": acts}))["id"]

    # ---------------------------------------------------------------- 阶段1
    print("\n== 阶段1：开账户、首次签到前纳入团单并固定每站费用 ==")
    session("A1", sc, 1000, 1100)
    session("A2", sc, 1100, 1200)
    session("B1", sc, 1200, 1300)
    session("B2", sc, 1300, 1400)
    session("P1", sc, 900, 1000)
    o = order("老团O", ["A1", "A2"], 3000)
    y = order("新团Y", ["B1", "B2"], 3000)
    p = order("已签到团P", ["P1"], 1000)
    aid = must_ok("柜台按学校开账户", *call("POST", "/prepay-accounts",
                  {"school": "示例小学"}))["account_id"]
    d = must_ok("老团纳入账户，固定每原站序费用（含列表写法）",
                *call("POST", f"/prepay-accounts/{aid}/enrollments",
                      {"order": o, "fees": [100, 100]}))
    ok("纳入返回固定费用", d["fees"] == [{"station_seq": 1, "fee_cents": 100},
                                         {"station_seq": 2, "fee_cents": 100}])
    must_ok("新团随后纳入（纳入先后决定保障排队）",
            *call("POST", f"/prepay-accounts/{aid}/enrollments",
                  {"order": y, "fees": {"1": 100, "2": 100}}))
    must_fail("同一团单不能重复纳入", *call(
        "POST", f"/prepay-accounts/{aid}/enrollments",
        {"order": o, "fees": [100, 100]}), "order_already_enrolled")
    clock(set_ms=950)
    must_ok("未纳入团单照常签到", *checkin(p))
    must_fail("已有签到的团单不能再纳入", *call(
        "POST", f"/prepay-accounts/{aid}/enrollments",
        {"order": p, "fees": [100]}), "order_already_checked_in")
    session("Q1", sc, 1300, 1400)
    session("Q2", sc, 1400, 1500)
    q = order("负费团Q", ["Q1", "Q2"], 3000)
    must_fail("费用不能为负分", *call(
        "POST", f"/prepay-accounts/{aid}/enrollments",
        {"order": q, "fees": [-1, 10]}), "bad_request")
    ok("被拒团单未纳入账户（仍可照常办理）",
       call("GET", f"/orders/{q}")[1]["prepay"] is None)
    ok("未纳入团单详情无 prepay 块", call("GET", f"/orders/{p}")[1]["prepay"] is None)

    # ---------------------------------------------------------------- 阶段2
    print("\n== 阶段2：银行来款登记、流水幂等与资金保障排队 ==")
    must_ok("来款 IN-1 通用 100 分", *inflow(aid, "IN-1", 100))
    must_ok("来款 IN-2 通用 100 分", *inflow(aid, "IN-2", 100))
    must_ok("来款 IN-3 通用 100 分", *inflow(aid, "IN-3", 100))
    must_fail("来款金额必须为正整数分", *inflow(aid, "IN-0", 0), "bad_request")
    st, d = inflow(aid, "IN-1", 100)  # 同流水同内容重送
    must_ok("相同流水+内容重送取回原办理结果", st, d)
    ok("重送标记为幂等回放且 inflow_id 不变",
       d["idempotent_replay"] and d["inflow_id"] == 1)
    must_fail("已用流水编号换内容不能改写", *inflow(aid, "IN-1", 200),
              "flow_no_reused")
    a = acc(aid)
    ok("柜台核对：实收 300、待用 300、已核销 0、应补 0",
       a["summary"]["net_received_cents"] == 300 and
       a["summary"]["unused_balance_cents"] == 300 and
       a["summary"]["settled_cents"] == 0 and
       a["summary"]["outstanding_arrears_cents"] == 0, json.dumps(a["summary"]))
    ok("按纳入先后+站序足额保留：老团两站、新团第1站有保障，新团第2站排不开",
       st_pre(o, 1)["guaranteed"] and st_pre(o, 2)["guaranteed"] and
       st_pre(y, 1)["guaranteed"] and not st_pre(y, 2)["guaranteed"])
    ok("待用款中 300 分已标注为保留", a["summary"]["reserved_cents"] == 300)

    # ---------------------------------------------------------------- 阶段3
    print("\n== 阶段3：签到核销 + 部分退汇 -> 补款挪动另一团保障 ==")
    clock(set_ms=1000)
    r = must_ok("老团第1站签到：回执与核销一起生效", *checkin(o))
    ok("核销单可查各笔来款实付份额（通用款按入账顺序，IN-1 付 100）",
       [(s["flow_no"], s["amount_cents"]) for s in r["fee_settlement"]["shares"]] ==
       [("IN-1", 100)], json.dumps(r["fee_settlement"], ensure_ascii=False))
    receipt_o1 = r["receipt_no"]
    r2 = must_ok("凭原站序重试取回原回执与原核销单", *checkin(o))
    ok("重试幂等：同一回执、同一核销单、retried=true",
       r2["retried"] and r2["receipt_no"] == receipt_o1 and
       r2["fee_settlement"]["settlement_id"] == r["fee_settlement"]["settlement_id"])
    # 部分退汇：IN-1 的 100 分已全部实际核销，先冲最近（也是唯一）一笔支用
    st, d = refund(aid, "RF-1", "IN-1", 60)
    must_ok("退汇 60 分：未用份额为 0，全额从已支用份额冲回", st, d)
    ok("冲回从最近实际支用开始，记为老团第1站未补款",
       d["deducted_from_unused_cents"] == 0 and
       [(x["order_id"], x["station_seq"], x["amount_cents"]) for x in d["reversals"]] ==
       [(o, 1, 60)], json.dumps(d, ensure_ascii=False))
    must_fail("退汇累计不能超过该笔实收（已退 60，再退 50 > 剩 40）",
              *refund(aid, "RF-X", "IN-1", 50), "refund_exceeds_inflow")
    st, d = refund(aid, "RF-1", "IN-1", 60)
    must_ok("退汇通知同流水同内容重送取回原结果", st, d)
    ok("退汇重放幂等", d["idempotent_replay"] and d["refund_id"] == 1)
    a = acc(aid)
    s1 = acc_st(a, o, 1)
    ok("退汇造成的欠款已用未支用款补掉：本站应补款为 0，留有一笔 60 分补款",
       s1["arrears_cents"] == 0 and
       [x["amount_cents"] for x in s1["supplements"]] == [60] and
       len(s1["reversals"]) == 1 and s1["reversals"][0]["amount_cents"] == 60)
    ok("原核销单不改：仍记录 IN-1 实付 100 分",
       [(x["flow_no"], x["amount_cents"]) for x in s1["settlement"]["shares"]] ==
       [("IN-1", 100)])
    ok("补款优先吃掉了 IN-2：新团第1站保障被挪动而消失",
       not st_pre(y, 1)["guaranteed"] and st_pre(y, 1)["reserved_cents"] == 0)
    ok("老团第2站仍足额保留（IN-2 余 40 + IN-3 60，合计 100）",
       st_pre(o, 2)["guaranteed"] and st_pre(o, 2)["reserved_cents"] == 100,
       json.dumps(st_pre(o, 2), ensure_ascii=False))
    ok("银行事实净额已减少：IN-1 实收净额 40、待用 0",
       next(i for i in a["inflows"] if i["flow_no"] == "IN-1")
       ["net_received_cents"] == 40)

    # ---------------------------------------------------------------- 阶段4
    print("\n== 阶段4：新来款恢复另一团的资金保障 ==")
    must_ok("新来款 IN-4 通用 100 分", *inflow(aid, "IN-4", 100))
    ok("新团第1站重新获得足额保障（IN-3 余 40 + IN-4 60，合计 100）",
       st_pre(y, 1)["guaranteed"] and st_pre(y, 1)["reserved_cents"] == 100,
       json.dumps(st_pre(y, 1), ensure_ascii=False))
    ok("新团第2站费用仍排不开（只剩 IN-4 的 40 分）",
       not st_pre(y, 2)["guaranteed"])

    # ---------------------------------------------------------------- 阶段5
    print("\n== 阶段5：退回用于补款的来款，核对欠款与原回执 ==")
    clock(set_ms=1100)
    r_o2 = must_ok("老团第2站签到核销", *checkin(o))
    ok("老团第2站核销份额 = IN-2 40 + IN-3 60",
       sorted((s["flow_no"], s["amount_cents"]) for s in
              r_o2["fee_settlement"]["shares"]) == [("IN-2", 40), ("IN-3", 60)])
    clock(set_ms=1200)  # B1 [1200,1300)
    r_y1 = must_ok("新团第1站签到核销", *checkin(y))
    ok("新团第1站核销份额 = IN-3 40 + IN-4 60",
       sorted((s["flow_no"], s["amount_cents"]) for s in
              r_y1["fee_settlement"]["shares"]) == [("IN-3", 40), ("IN-4", 60)])
    # IN-2 的 100 分 = 60 分补款（老团1站）+ 40 分核销（老团2站），未用余额 0
    st, d = refund(aid, "RF-2", "IN-2", 100)
    must_ok("全额退回补款来源来款 IN-2", st, d)
    ok("未用份额为 0；从最近支用开始冲回：先老团2站核销 40，再老团1站补款 60",
       d["deducted_from_unused_cents"] == 0 and
       [(x["station_seq"], x["amount_cents"], x["use_kind"]) for x in d["reversals"]] ==
       [(2, 40, "settlement"), (1, 60, "supplement")],
       json.dumps(d["reversals"], ensure_ascii=False))
    a = acc(aid)
    s1, s2 = acc_st(a, o, 1), acc_st(a, o, 2)
    ok("补款被冲回后同一分站费只欠一次：老团1站欠 20（仅余 IN-4 的 40 分可补 60 中的 40）",
       s1["arrears_cents"] == 20 and
       [x["amount_cents"] for x in s1["supplements"]] == [60, 40],
       json.dumps({"arrears": s1["arrears_cents"], "supp": s1["supplements"]}))
    ok("老团2站欠 40；账户应补款合计 60",
       s2["arrears_cents"] == 40 and
       a["summary"]["outstanding_arrears_cents"] == 60)
    ok("历史回执与原核销单不改（两站回执编号不变、原份额不变）",
       s1["settlement"]["receipt_no"] == receipt_o1 and
       [(x["flow_no"], x["amount_cents"]) for x in s1["settlement"]["shares"]] ==
       [("IN-1", 100)] and
       [(x["flow_no"], x["amount_cents"]) for x in s2["settlement"]["shares"]] ==
       [("IN-2", 40), ("IN-3", 60)])
    ok("冲回历史逐站可查（老团1站两次冲回 60+60，老团2站一次 40）",
       [x["amount_cents"] for x in s1["reversals"]] == [60, 60] and
       [x["amount_cents"] for x in s2["reversals"]] == [40])
    od = call("GET", f"/orders/{o}")[1]
    ok("团单查询里两站回执都还在",
       [x["receipt"]["receipt_no"] for x in od["stations"]] ==
       [receipt_o1, r_o2["receipt_no"]])

    # ---------------------------------------------------------------- 阶段6
    print("\n== 阶段6：再来款先补欠款；最晚结束时刻后保障释放 ==")
    must_ok("来款 IN-5 通用 100 分", *inflow(aid, "IN-5", 100))
    a = acc(aid)
    ok("先来后到补欠款：按原签到先后，老团1站先补 20、老团2站再补 40",
       acc_st(a, o, 1)["arrears_cents"] == 0 and
       acc_st(a, o, 2)["arrears_cents"] == 0 and
       a["summary"]["outstanding_arrears_cents"] == 0)
    ok("补掉 60 后 IN-5 仅剩 40，新团第2站（100 分）仍无保障",
       not st_pre(y, 2)["guaranteed"])
    must_ok("再来款 IN-6 通用 100 分", *inflow(aid, "IN-6", 100))
    ok("资金到位后新团第2站获得足额保障", st_pre(y, 2)["guaranteed"])
    in5 = next(i for i in acc(aid)["inflows"] if i["flow_no"] == "IN-5")
    ok("保留金额体现在来款余额查询中（IN-5 待用 40，其中 40 已保留）",
       in5["unused_balance_cents"] == 40 and in5["reserved_cents"] == 40)
    clock(set_ms=3000)  # 到达团单最晚结束时刻
    a = acc(aid)
    ok("最晚结束时刻后未签到站保障释放，全站保留金额归零",
       a["summary"]["reserved_cents"] == 0 and not st_pre(y, 2)["guaranteed"])
    in6 = next(i for i in a["inflows"] if i["flow_no"] == "IN-6")
    ok("释放的款仍是账户内待用款（未核销款只在本账户内使用）",
       in6["unused_balance_cents"] == 100 and in6["reserved_cents"] == 0)
    ok("票随原合同规则失效，但付款保障变化不撤销任何签到事实",
       call("GET", f"/orders/{y}")[1]["tickets"]["void"] == [2])

    # ---------------------------------------------------------------- 阶段7
    print("\n== 阶段7：定向款优先于通用款、零分费用站 ==")
    session("C1", sc, 3200, 3300)
    session("C2", sc, 3300, 3400)
    d_o = order("定向团D", ["C1", "C2"], 4000)
    aid2 = must_ok("开第二个学校账户", *call("POST", "/prepay-accounts",
                    {"school": "隔壁小学"}))["account_id"]
    must_ok("D 纳入账户，第2站费用 0 分",
            *call("POST", f"/prepay-accounts/{aid2}/enrollments",
                  {"order": d_o, "fees": [100, 0]}))
    must_fail("定向款只能限定给本账户内的团",
              *inflow(aid2, "ID-X", 50, scope="directed", order_id=o),
              "order_not_in_account")
    must_ok("定向来款 50 分给 D", *inflow(aid2, "ID-1", 50,
                                          scope="directed", order_id=d_o))
    must_ok("通用来款 100 分", *inflow(aid2, "IG-1", 100))
    clock(set_ms=3200)
    r = must_ok("D 第1站签到：定向款优先，不足才用通用款", *checkin(d_o))
    ok("核销份额 = 定向 50 + 通用 50",
       sorted((s["scope"], s["amount_cents"]) for s in
              r["fee_settlement"]["shares"]) == [("directed", 50), ("general", 50)],
       json.dumps(r["fee_settlement"]["shares"], ensure_ascii=False))
    clock(set_ms=3300)
    r = must_ok("零分费用站照常签到并生成 0 分核销单", *checkin(d_o))
    ok("0 分核销单无实付份额，一站仍只核销一次",
       r["fee_settlement"]["fee_cents"] == 0 and
       r["fee_settlement"]["shares"] == [])

    # ---------------------------------------------------------------- 阶段8
    print("\n== 阶段8：无足额保障不能签到，票不撤销；未纳入团单不受影响 ==")
    session("E1", sc, 3500, 3600)
    e = order("无保障团E", ["E1"], 4000)
    aid3 = must_ok("开第三个账户", *call("POST", "/prepay-accounts",
                    {"school": "第三小学"}))["account_id"]
    must_ok("E 纳入账户，费用 100 分",
            *call("POST", f"/prepay-accounts/{aid3}/enrollments",
                  {"order": e, "fees": [100]}))
    clock(set_ms=3500)
    must_fail("未获足额付款保障不能签到", *checkin(e), "payment_not_guaranteed")
    ok("拒签不留半笔：票仍 held、无核销单、无欠款",
       call("GET", f"/orders/{e}")[1]["tickets"]["open"] == [1] and
       acc_st(acc(aid3), e, 1)["settlement"] is None and
       acc(aid3)["summary"]["outstanding_arrears_cents"] == 0)
    must_ok("来款 100 分后立即有保障", *inflow(aid3, "IE-1", 100))
    ok("保障到位后签到成功", st_pre(e, 1)["guaranteed"])
    must_ok("持保障签到", *checkin(e))
    session("N1", sc, 3650, 3700)
    n = order("未纳入团N", ["N1"], 4000)
    clock(set_ms=3650)
    r = must_ok("未纳入账户的团单照常办理、无核销块", *checkin(n))
    ok("响应不含 fee_settlement", "fee_settlement" not in r)

    # ---------------------------------------------------------------- 阶段9
    print("\n== 阶段9：并发下来款账目与幂等 ==")
    errors = []

    def post_inflow(flow_no, amount):
        st, d = inflow(aid3, flow_no, amount)
        if st != 200:
            errors.append((flow_no, st, d))

    threads = [threading.Thread(target=post_inflow, args=(f"IC-{i:02d}", 10))
               for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok("20 笔并发不同流水全部成功", not errors, str(errors[:3]))
    a3 = acc(aid3)
    ok("20 笔各 10 分全部入账：来款合计 200、待用 200（IE-1 已核销）",
       sum(i["amount_cents"] for i in a3["inflows"] if i["flow_no"].startswith("IC-")) == 200
       and a3["summary"]["unused_balance_cents"] == 200)
    dup_ids, dup_err = [], []

    def post_dup():
        st, d = inflow(aid3, "IDUP", 7)
        if st != 200:
            dup_err.append((st, d))
        else:
            dup_ids.append(d["inflow_id"])

    threads = [threading.Thread(target=post_dup) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    ok("同流水并发重送无失败", not dup_err, str(dup_err[:3]))
    ok("只有一笔登记，10 个响应取回同一办理结果",
       len(set(dup_ids)) == 1 and len(dup_ids) == 10)

    # ---------------------------------------------------------------- 阶段10
    print("\n== 阶段10：重启同一数据库后账目、回执、保障与补款历史继续可用 ==")
    before = acc(aid)
    n_supp_before = sum(len(s["supplements"]) for o in before["orders"]
                        for s in o["stations"])
    n_rev_before = sum(len(s["reversals"]) for o in before["orders"]
                       for s in o["stations"])
    receipts_before = [s["receipt"]["receipt_no"]
                       for x in call("GET", "/orders")[1]
                       for s in x["stations"] if s["receipt"]]
    srv.shutdown()
    srv.server_close()
    file_srv = server.create_server(PORT, db_path)
    threading.Thread(target=file_srv.serve_forever, daemon=True).start()
    try:
        after = acc(aid)
        ok("重启后柜台核对口径不变（实收/待用/已核销/应补）",
           after["summary"] == before["summary"],
           json.dumps({"before": before["summary"], "after": after["summary"]},
                      ensure_ascii=False))
        n_supp_after = sum(len(s["supplements"]) for o in after["orders"]
                           for s in o["stations"])
        n_rev_after = sum(len(s["reversals"]) for o in after["orders"]
                          for s in o["stations"])
        ok("重启重算不产生重复补款/冲回",
           n_supp_after == n_supp_before and n_rev_after == n_rev_before)
        receipts_after = [s["receipt"]["receipt_no"]
                          for x in call("GET", "/orders")[1]
                          for s in x["stations"] if s["receipt"]]
        ok("历史签到回执全部可查", receipts_after == receipts_before)
        ok("最晚结束时刻已过：重启后保障仍为释放状态",
           after["summary"]["reserved_cents"] == 0)
        ok("原核销单份额重启后可查",
           [(x["flow_no"], x["amount_cents"])
            for x in acc_st(after, o, 1)["settlement"]["shares"]] ==
           [("IN-1", 100)])
        # 重启后仍可继续办理：新流水登记 + 退汇幂等重放
        must_ok("重启后可登记新来款", *inflow(aid3, "IAFTER", 11))
        st, d = refund(aid, "RF-2", "IN-2", 100)
        must_ok("重启后退汇重放仍取回原结果", st, d)
        ok("退汇重放为幂等回放", d["idempotent_replay"])
    finally:
        file_srv.shutdown()
        file_srv.server_close()


if __name__ == "__main__":
    main()
