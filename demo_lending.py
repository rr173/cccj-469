#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
可复跑示例：研学器材借还（中心 / 独立柜台 / 断网借还 / 乱序回传核对）
=====================================================================
纯标准库 + 独立 SQLite 文件，三个 HTTP 服务各自独立运行、各自持久化。

演示主线：
  阶段1  中心登记类别、器材、场景（一种类别）、柜台（签发 HMAC 密钥）与签到领用凭据；
         凭据只属于一个柜台、中央初配后不可重新配发
  阶段2  两柜台联网预置（库存/凭据/场景/全量柜台密钥/全量器材主数据）后断网
  阶段3  甲台按编号借出 EQ-1 给一团，记录签到回执并指定乙台归还；请求级幂等、
         同号换内容拒绝、凭据不可再领、类别不符拒绝
  阶段4  乙台在联系不上中心与甲台时核验回执：真回执通过、篡改回执识别、
         非指定归还台拒绝；验收完好即入乙台可借库存并当场借给下一团
  阶段5  同一笔借出只能归还一次；损坏验收隔离且不能再借
  阶段6  持久化重启：新进程对象打开同一数据库，重送原请求取回原结果，
         不重复领用/归还/恢复已用掉的权利
  阶段7  乱序回传：中心先收到乙台（归还+第二次借出）记录，缺前置挂待补、不覆盖；
         再补甲台首次借出后自动成链，顺序与实际一致；旧批次重送不回退、
         批次号换内容拒绝、冲突重送不改原记录
  阶段8  中心重启后可接着核对；最终按器材编号查到完整经手顺序

运行：python3 demo_lending.py
"""
import json
import os
import shutil
import sys
import tempfile
import threading
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import center as center_mod
import counter as counter_mod

CENTER_PORT = 8820
A_PORT = 8821
B_PORT = 8822

PASS = []


def call(port, method, path, body=None):
    url = f"http://127.0.0.1:{port}{path}"
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


C = lambda m, p, b=None: call(CENTER_PORT, m, p, b)
A = lambda m, p, b=None: call(A_PORT, m, p, b)
B = lambda m, p, b=None: call(B_PORT, m, p, b)


def ok(name, cond, detail=""):
    mark = "✓" if cond else "✗"
    print(f"    [{mark}] {name} {detail}")
    PASS.append((name, bool(cond)))
    if not cond:
        raise AssertionError(f"检查失败: {name} {detail}")


def must_ok(name, st, data):
    ok(name, st == 200, f"(HTTP {st}) {json.dumps(data, ensure_ascii=False)[:300]}")
    return data


def must_fail(name, st, data, code):
    ok(name, st in (400, 404, 409) and data.get("error") == code,
       f"(HTTP {st}, error={data.get('error')}) {data.get('message', '')[:160]}")
    return data


def serve(srv):
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return t


def main():
    tmp = tempfile.mkdtemp(prefix="lending_demo_")
    center_db = os.path.join(tmp, "center.db")
    a_db = os.path.join(tmp, "counter_a.db")
    b_db = os.path.join(tmp, "counter_b.db")
    try:
        center_srv = center_mod.create_server(CENTER_PORT, center_db)
        a_srv = counter_mod.create_server(A_PORT, a_db, "A",
                                          f"http://127.0.0.1:{CENTER_PORT}")
        b_srv = counter_mod.create_server(B_PORT, b_db, "B",
                                          f"http://127.0.0.1:{CENTER_PORT}")
        serve(center_srv)
        serve(a_srv)
        serve(b_srv)

        print("阶段1 中心登记：类别/器材/场景/柜台/签到领用凭据/初配")
        must_ok("登记类别 光学类", *C("POST", "/categories", {"name": "光学类"}))
        must_ok("登记类别 力学类", *C("POST", "/categories", {"name": "力学类"}))
        must_ok("场景 S1 配置光学类", *C("POST", "/scenes",
                {"code": "S1", "name": "光的色散", "category": "光学类"}))
        must_ok("场景 S2 配置力学类", *C("POST", "/scenes",
                {"code": "S2", "name": "简单机械", "category": "力学类"}))
        must_ok("注册柜台 甲台 A", *C("POST", "/counters", {"code": "A", "name": "甲台"}))
        must_ok("注册柜台 乙台 B", *C("POST", "/counters", {"code": "B", "name": "乙台"}))
        must_ok("登记器材 EQ-1（光学）", *C("POST", "/equipment",
                {"code": "EQ-1", "name": "分光镜", "category": "光学类"}))
        must_ok("登记器材 EQ-2（光学，损坏流程用）", *C("POST", "/equipment",
                {"code": "EQ-2", "name": "三棱镜", "category": "光学类"}))
        must_ok("登记器材 EQ-3（力学，类别不符用）", *C("POST", "/equipment",
                {"code": "EQ-3", "name": "滑轮组", "category": "力学类"}))
        for rcpt, ctr in [("R-G1", "A"), ("R-G3", "A"), ("R-G4", "A"), ("R-G2", "B")]:
            must_ok(f"登记签到凭据 {rcpt}", *C("POST", "/vouchers",
                    {"checkin_receipt_no": rcpt, "scene": "S1"}))
            must_ok(f"凭据 {rcpt} 分配给柜台 {ctr}", *C("POST", "/vouchers/assign",
                    {"checkin_receipt_no": rcpt, "counter": ctr}))
        # 每个签到回执只能分配给一个柜台
        st, d = C("POST", "/vouchers/assign",
                  {"checkin_receipt_no": "R-G1", "counter": "B"})
        must_fail("R-G1 改派其他柜台被拒", st, d, "voucher_already_assigned")
        st, d = C("POST", "/vouchers/assign",
                  {"checkin_receipt_no": "R-G1", "counter": "A"})
        must_ok("同柜台重复分配幂等取回", st, d)
        ok("重复分配标记 retried", d.get("retried") is True)
        # 初配：EQ-1/EQ-2 -> 甲台
        alloc1 = must_ok("EQ-1 初配甲台", *C("POST", "/equipment/allocate",
                         {"equipment": "EQ-1", "counter": "A"}))
        must_ok("EQ-2 初配甲台", *C("POST", "/equipment/allocate",
                {"equipment": "EQ-2", "counter": "A"}))
        must_ok("EQ-3 初配甲台（用于类别不符校验）", *C("POST", "/equipment/allocate",
                {"equipment": "EQ-3", "counter": "A"}))
        st, d = C("POST", "/equipment/allocate",
                  {"equipment": "EQ-1", "counter": "B"})
        must_fail("已配发器材中央不能重新配发", st, d, "equipment_not_central")
        ok("拒绝时仍指向原持有柜台", d.get("holder") == "A")

        print("阶段2 柜台联网预置，随后断网")
        pa = must_ok("甲台预置", *A("POST", "/provision"))
        pb = must_ok("乙台预置（含全量器材主数据，库存为 0）", *B("POST", "/provision"))
        ok("甲台库存 3 件", pa["equipment"] == 3)
        ok("预置含两台柜台的 HMAC 密钥目录", pa["peers"] == 2 and pb["peers"] == 2)
        ok("全量器材主数据 3 件", pb["equipment_catalog"] == 3)
        ok("乙台当前可借库存为 0", B("GET", "/inventory")[1]["inventory"] == [])
        must_ok("甲台切到断网模式", *A("POST", "/mode", {"mode": "offline"}))
        must_ok("乙台切到断网模式", *B("POST", "/mode", {"mode": "offline"}))
        st, d = A("POST", "/provision")
        must_fail("断网时不能预置/同步", st, d, "counter_offline")

        print("阶段3 断网：甲台首次借出 EQ-1（指定乙台归还）")
        lend_body_1 = {"request_id": "REQ-L1", "equipment": "EQ-1",
                       "checkin_receipt_no": "R-G1", "return_counter": "B"}
        lend1 = must_ok("甲台借出 EQ-1", *A("POST", "/lend", lend_body_1))
        lend_hash_1 = lend1["record_hash"]
        receipt1 = lend1["lend_receipt"]
        ok("借出回执带 HMAC 签名", bool(receipt1["signature"]))
        ok("回执指定归还柜台为乙台", receipt1["record"]["return_counter"] == "B")
        ok("回执内含前序哈希（接续初配 genesis）",
           receipt1["record"]["prev_hash"] == alloc1["genesis_hash"])
        # 请求级幂等
        st, d = A("POST", "/lend", lend_body_1)
        must_ok("同请求重送取回原借出结果", st, d)
        ok("重放标记且哈希不变", d.get("idempotent_replay") is True
           and d["record_hash"] == lend_hash_1)
        st, d = A("POST", "/lend", {**lend_body_1, "return_counter": "A"})
        must_fail("同一请求编号更换内容被拒", st, d, "request_id_reused")
        # 已用掉的权利不能恢复
        st, d = A("POST", "/lend", {"request_id": "REQ-L1B", "equipment": "EQ-2",
                                    "checkin_receipt_no": "R-G1", "return_counter": "B"})
        must_fail("签到凭据只能领一次（换器材也不行）", st, d, "voucher_consumed")
        # 借出后原柜台不能再借这件器材
        st, d = A("POST", "/lend", {"request_id": "REQ-L1C", "equipment": "EQ-1",
                                    "checkin_receipt_no": "R-G3", "return_counter": "B"})
        must_fail("器材在外，甲台不能再借", st, d, "already_lent")
        # 类别不符
        st, d = A("POST", "/lend", {"request_id": "REQ-L1D", "equipment": "EQ-3",
                                    "checkin_receipt_no": "R-G4", "return_counter": "A"})
        must_fail("器材类别与场景配套类别不符", st, d, "category_mismatch")
        inv_a = {r["code"]: r["state"] for r in A("GET", "/inventory")[1]["inventory"]}
        ok("借出后甲台视角：EQ-1=lent，其余仍 available",
           inv_a == {"EQ-1": "lent", "EQ-2": "available", "EQ-3": "available"})

        print("阶段4 断网：乙台核验回执、验收完好、当场再借下一团")
        st, d = B("POST", "/receipts/verify", {"lend_receipt": receipt1})
        must_ok("乙台只验不办：真回执通过", st, d)
        ok("签名与哈希均通过", d["signature_ok"] and d["hash_ok"] and d["valid"])
        ok("确认本台就是指定归还台", d["returnable_here"] is True)
        # 篡改回执
        tampered = json.loads(json.dumps(receipt1))
        tampered["record"]["return_counter"] = "A"
        st, d = B("POST", "/return", {"request_id": "REQ-BAD",
                                      "lend_receipt": tampered, "condition": "ok"})
        must_fail("改动过的回执被识别（先撞指定柜台校验）", st, d,
                  "wrong_return_counter")
        tampered2 = json.loads(json.dumps(receipt1))
        tampered2["record"]["checkin_receipt_no"] = "R-FAKE"
        st, d = B("POST", "/return", {"request_id": "REQ-BAD2",
                                      "lend_receipt": tampered2, "condition": "ok"})
        must_fail("改动业务字段致签名失效被识别", st, d, "receipt_tampered")
        # 非指定归还台
        st, d = A("POST", "/return", {"request_id": "REQ-WRONG",
                                      "lend_receipt": receipt1, "condition": "ok"})
        must_fail("甲台不是指定归还台，拒绝办理", st, d, "wrong_return_counter")
        # 乙台验收完好
        ret_body_1 = {"request_id": "REQ-R1", "lend_receipt": receipt1,
                      "condition": "ok"}
        ret1 = must_ok("乙台断网验收 EQ-1 完好", *B("POST", "/return", ret_body_1))
        ret_hash_1 = ret1["record_hash"]
        ok("验收完好后状态 available 且在乙台",
           ret1["state"] == "available" and ret1["at_counter"] == "B")
        inv_b = {r["code"]: r["state"] for r in B("GET", "/inventory")[1]["inventory"]}
        ok("器材立即进入乙台可借库存", inv_b == {"EQ-1": "available"})
        # 同一笔借出只能记一次归还
        st, d = B("POST", "/return", {"request_id": "REQ-R1DUP",
                                      "lend_receipt": receipt1, "condition": "ok"})
        must_fail("同一笔借出重复归还被拒（换新请求号也不行）", st, d,
                  "already_returned")
        st, d = B("POST", "/return", ret_body_1)
        must_ok("归还请求重送取回原结果", st, d)
        ok("归还重放哈希不变", d.get("idempotent_replay") is True
           and d["record_hash"] == ret_hash_1)
        # 当场借给下一团（仍断网）
        lend2 = must_ok("乙台把 EQ-1 再借给下一团（指定甲台归还）",
                        *B("POST", "/lend",
                           {"request_id": "REQ-L2", "equipment": "EQ-1",
                            "checkin_receipt_no": "R-G2", "return_counter": "A"}))
        lend_hash_2 = lend2["record_hash"]
        ok("第二次借出的前序是乙台验收记录",
           lend2["lend_receipt"]["record"]["prev_hash"] == ret_hash_1)
        ok("乙台凭据 R-G2 已核销",
           all(v["state"] == "consumed"
               for v in B("GET", "/vouchers")[1]["vouchers"]
               if v["checkin_receipt_no"] == "R-G2"))

        print("阶段5 损坏验收：隔离且不能再借")
        must_ok("甲台借出 EQ-2 并指定本台归还", *A("POST", "/lend",
                {"request_id": "REQ-L2X", "equipment": "EQ-2",
                 "checkin_receipt_no": "R-G3", "return_counter": "A"}))
        # 取甲台自己开的回执
        lend2x = A("GET", "/lends")[1]["lends"]
        receipt_eq2 = next(r for r in A("GET", "/records")[1]["records"]
                           if r["equipment"] == "EQ-2" and r["kind"] == "lend")
        st, d = A("POST", "/return",
                  {"request_id": "REQ-R2X",
                   "lend_receipt": {"record": receipt_eq2["payload"],
                                    "signature": receipt_eq2["signature"],
                                    "signer_counter": receipt_eq2["signer_counter"]},
                   "condition": "damaged"})
        must_ok("甲台验收 EQ-2 损坏", st, d)
        ok("EQ-2 进入 quarantined",
           {r["code"]: r["state"] for r in A("GET", "/inventory")[1]["inventory"]}
           ["EQ-2"] == "quarantined")
        st, d = A("POST", "/lend", {"request_id": "REQ-L2Y", "equipment": "EQ-2",
                                    "checkin_receipt_no": "R-G4", "return_counter": "A"})
        must_fail("隔离器材不能再借", st, d, "equipment_quarantined")

        print("阶段6 持久化重启：同库重放送回原结果，不重复领用/归还")
        # 用新对象模拟柜台进程重启（同一 SQLite 文件）
        a2 = counter_mod.CounterApp(a_db, "A", f"http://127.0.0.1:{CENTER_PORT}")
        replay = a2.lend({"request_id": "REQ-L2X", "equipment": "EQ-2",
                          "checkin_receipt_no": "R-G3", "return_counter": "A"})
        ok("甲台重启后借出请求重放取回原结果",
           replay.get("idempotent_replay") is True)
        b2 = counter_mod.CounterApp(b_db, "B", f"http://127.0.0.1:{CENTER_PORT}")
        replay_ret = b2.receive_return(ret_body_1)
        ok("乙台重启后归还请求重放取回原结果",
           replay_ret.get("idempotent_replay") is True
           and replay_ret["record_hash"] == ret_hash_1)
        replay_lend2 = b2.lend({"request_id": "REQ-L2", "equipment": "EQ-1",
                                "checkin_receipt_no": "R-G2", "return_counter": "A"})
        ok("乙台重启后第二次借出重放不产生新记录",
           replay_lend2.get("idempotent_replay") is True
           and replay_lend2["record_hash"] == lend_hash_2)
        ok("重启后库存/隔离状态保持",
           {r["code"]: r["state"] for r in b2.inventory()["inventory"]}
           == {"EQ-1": "lent"})

        print("阶段7 恢复联网：乱序回传（乙台先到、甲台后补）与冲突保护")
        A("POST", "/mode", {"mode": "online"})
        B("POST", "/mode", {"mode": "online"})
        # 7.1 乙台先回传：验收(return1) + 第二次借出(lend2)，前置首次借出缺失
        sync_b = must_ok("乙台批次 B-1 回传", *B("POST", "/sync",
                         {"batch_no": "B-1"}))
        ok("乙台回传 2 条记录", sync_b["sent"] == 2)
        cr = sync_b["center_result"]
        ok("中心对两条都挂待补（缺前置）", cr["verified"] == 0
           and cr["pending"] == 2 and cr["pending_remaining"] == 2)
        chain = C("GET", "/equipment/EQ-1/chain")[1]
        ok("已核对链仍只有 genesis，未被后段覆盖",
           len(chain["verified_chain"]) == 1 and chain["tip_seq"] == 0)
        ok("待补区可见两条交接及其缺口原因",
           len(chain["pending_records"]) == 2
           and all("missing_predecessor" in p["reason"]
                   for p in chain["pending_records"]))
        # 7.2 旧批次重送：柜台与中心双侧幂等，取回首次结果，不回退状态
        sync_b2 = must_ok("乙台批次 B-1 重送", *B("POST", "/sync",
                          {"batch_no": "B-1"}))
        ok("重放取回首次回传结果（sent=2、中心结果不变）",
           sync_b2.get("idempotent_replay") is True
           and sync_b2["sent"] == sync_b["sent"]
           and sync_b2["center_result"]["batch_no"] == "B-1")
        st, d = B("POST", "/sync", {"batch_no": "B-1", "extra": 1})
        must_fail("批次号换内容被拒绝", st, d, "request_id_reused")
        # 中心侧同样按批次号幂等：直接向中心重送同号不同内容也被拒绝
        st, d = C("POST", "/sync/batch",
                  {"batch_no": "B-1", "counter": "B", "records": []})
        must_fail("中心拒绝同批次号更换内容", st, d, "batch_no_reused")
        # 7.3 甲台补传首次借出（含 EQ-1 借出、EQ-2 借出与损坏验收）
        sync_a = must_ok("甲台批次 A-1 回传", *A("POST", "/sync",
                         {"batch_no": "A-1"}))
        ok("甲台回传 3 条记录", sync_a["sent"] == 3)
        # 首次借出成链后，乙台两条待补应自动补齐成链
        chain = C("GET", "/equipment/EQ-1/chain")[1]
        kinds = [(e["kind"], e["signer_counter_code"]) for e in chain["verified_chain"]]
        ok("EQ-1 经手顺序：初配→甲台借出→乙台验收→乙台再借",
           kinds == [("allocation", "CENTRAL"), ("lend", "A"),
                     ("return", "B"), ("lend", "B")], str(kinds))
        ok("待补已清空", chain["pending_records"] == [] and chain["tip_seq"] == 3)
        ok("链上每一步 prev_hash 指向前一条哈希",
           all(chain["verified_chain"][i]["record_hash"]
               == chain["verified_chain"][i + 1]["prev_hash"]
               for i in range(len(chain["verified_chain"]) - 1)))
        # 7.4 冲突重送不改变原记录：持乙台密钥构造一条业务上不成立的归还
        # （签名真实、哈希自洽，但引用的借出哈希与链尖不符）
        bad_rec = {"kind": "return", "equipment": "EQ-1", "seq": 99,
                   "counter": "B", "lend_hash": "X" * 43,
                   "condition": "ok",
                   "prev_hash": chain["verified_chain"][-1]["record_hash"],
                   "at_ms": 1}
        from lending_common import record_hash, sign
        bad_rec["hash"] = record_hash(bad_rec)
        b_secret = b2._secret_of("B")
        bad_sig = sign(b_secret, bad_rec)
        st, d = C("POST", "/sync/batch",
                  {"batch_no": "X-1", "counter": "B",
                   "records": [{"record": bad_rec, "signature": bad_sig,
                                "signer": "B"}]})
        must_ok("冲突批次被接收并逐条留痕", st, d)
        ok("错误归还记为 conflict 且未上链",
           d["conflict"] == 1 and d["verified"] == 0)
        chain2 = C("GET", "/equipment/EQ-1/chain")[1]
        ok("冲突重送不改变原链（仍 4 条、尖哈希不变）",
           len(chain2["verified_chain"]) == 4
           and chain2["tip_hash"] == chain["tip_hash"])
        conflicts = C("GET", "/conflicts")[1]["conflicts"]
        ok("冲突表可查原因", len(conflicts) >= 1 and all(
           c["reason"] in ("wrong_return_counter", "return_lend_hash_mismatch",
                           "return_without_lend", "bad_signature") for c in conflicts))
        # 7.5 验签失败的记录当场拒绝留痕（用不同内容形成独立记录哈希）
        bad_rec2 = dict(bad_rec)
        bad_rec2["at_ms"] = 2
        bad_rec2["hash"] = record_hash(bad_rec2)
        st, d = C("POST", "/sync/batch",
                  {"batch_no": "X-2", "counter": "B",
                   "records": [{"record": bad_rec2, "signature": "deadbeef",
                                "signer": "B"}]})
        ok("坏签名记录记为 conflict", st == 200 and d["conflict"] == 1)

        print("阶段8 中心重启续核与最终查询")
        boot_before = C("GET", "/status")[1]["boot_count"]
        c2 = center_mod.CenterApp(center_db)
        ok("中心重启 boot_count 增加",
           c2.status()["boot_count"] == boot_before + 1)
        final = c2.equipment_chain("EQ-1")
        seq_summary = [{"seq": e["seq"], "kind": e["kind"],
                        "counter": e["signer_counter_code"],
                        "hash": e["record_hash"][:10]}
                       for e in final["verified_chain"]]
        print("      EQ-1 已核对经手顺序：")
        for s in seq_summary:
            print(f"        seq={s['seq']} {s['kind']:<10} {s['counter']}  {s['hash']}…")
        ok("重启后链完整可查（4 条事件）", len(final["verified_chain"]) == 4)
        ok("当前状态：在外（lent），持有/应还柜台为甲台",
           final["status"] == "lent"
           and final["holder_counter"]["code"] == "A")
        eq2_chain = c2.equipment_chain("EQ-2")
        ok("EQ-2 顺序含损坏验收且当前 quarantined",
           [e["kind"] for e in eq2_chain["verified_chain"]]
           == ["allocation", "lend", "return"]
           and eq2_chain["status"] == "quarantined")
        ok("中心待补清零、冲突留痕保留",
           c2.list_pending()["pending"] == []
           and len(c2.list_conflicts()["conflicts"]) >= 1)
        # 凭据在中心侧也对齐为 consumed
        vouchers = {v["checkin_receipt_no"]: v["state"]
                    for v in c2.list_vouchers()["vouchers"]}
        ok("已用凭据中心侧均为 consumed",
           all(vouchers[r] == "consumed" for r in ("R-G1", "R-G2", "R-G3")))

        n_pass = sum(1 for _, p in PASS if p)
        print(f"\n自检 {n_pass}/{len(PASS)} 项通过；临时库目录：{tmp}")
        print("主线核对：甲台借出 → 断网乙台验收完好并借给下一团 → "
              "乙台记录先到、甲台后补，仍依次查到 首次借出/乙台验收/第二次借出。")
        return 0 if n_pass == len(PASS) else 1
    finally:
        center_srv.shutdown()
        a_srv.shutdown()
        b_srv.shutdown()
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
