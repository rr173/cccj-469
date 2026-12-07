#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
可运行示例：科技馆共享彩灯 / 讲解触发模拟
==========================================
演示内容（与需求逐条对应）：
  阶段0  共享区域的灯亮级叠加，达到馆方阈值才算亮（单灯 60 不亮，60+60 才亮）
  阶段1  两台灯单独都不越限，合放超限 -> 本地触发预检给出还需等待多久
  阶段2  人工接管：从实际亮级接起；未确认灭灯应等待；冻结场景不悄悄推进；
         结束后从尚未播放的首段重新预演，已确认段不能重演
  阶段3  超过预计区间无回执 -> 区域待核、禁止新点亮；现场确认解除；
         后续分区可独立前进
  阶段4  窗口已超的实际反馈仍记录并单独标记；没有足够安全时间前禁止新点亮
运行：python3 demo.py
"""
import json
import threading
import urllib.request
import urllib.error

import server

PORT = 8765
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


def must_409(name, st, data, code):
    ok(name, st == 409 and data.get("error") == code,
       f"(HTTP {st}, error={data.get('error')}) {data.get('message', '')}")
    return data


def now():
    return call("GET", "/clock")[1]["now_ms"]


def advance(ms):
    _, d = call("POST", "/clock", {"advance_ms": ms})
    print(f"  >> 时钟推进 {ms}ms -> now={d['now_ms']}")
    return d["now_ms"]


def receipt(action_id, eff, tag=""):
    st, d = call("POST", "/receipts", {"action_id": action_id, "effective_ms": eff})
    flag = " 【窗口已超，单独标记!】" if d.get("flagged_window_exceeded") else ""
    print(f"    回执: 动作#{action_id} 真实生效 {eff}ms{tag}{flag}")
    assert st == 200, d
    return d


def zone_status(zid, label=""):
    d = call("GET", f"/zones/{zid}/status")[1]
    print(f"    区域[{d['name']}]状态{label}: 待核={d['pending_verification']} "
          f"当前窗亮时长(保守/确认)={d['lit_ms_in_current_window_conservative']}/"
          f"{d['lit_ms_in_current_window_confirmed']}ms "
          f"标记动作={d['flagged_action_ids']} 未确认灭灯={d['unconfirmed_off_action_ids']}")
    return d


def main():
    srv = server.create_server(PORT, ":memory:")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        run()
    finally:
        srv.shutdown()
    failed = [n for n, c in PASS if not c]
    print(f"\n==== 共 {len(PASS)} 项检查，失败 {len(failed)} 项 ====")
    if failed:
        raise SystemExit(1)


def run():
    print("== 初始化：区域 / 灯 / 展台 / 场景 ==")
    # 馆方约束：任意连续 10000ms 窗口内，区域亮时长不得超过 4000ms；叠加到 100 才算亮
    zA = must_ok("区域A", *call("POST", "/zones",
                 {"name": "A", "threshold": 100, "window_ms": 10000, "max_lit_ms": 4000}))["id"]
    zB = must_ok("区域B", *call("POST", "/zones",
                 {"name": "B", "threshold": 100, "window_ms": 10000, "max_lit_ms": 4000}))["id"]
    for name, zone in [("L1", "A"), ("L2", "A"), ("L3", "B")]:
        must_ok(f"灯{name}", *call("POST", "/lights",
                {"name": name, "zone": zone, "ack_slack_ms": 200}))
    must_ok("展台1", *call("POST", "/booths", {"name": "展台1", "zones": ["A"]}))
    must_ok("展台2", *call("POST", "/booths", {"name": "展台2", "zones": ["A"]}))
    must_ok("展台3", *call("POST", "/booths", {"name": "展台3", "zones": ["B"]}))

    def scene(name, booth, dur, acts):
        return must_ok(f"场景{name}", *call("POST", "/scenes",
                       {"booth": booth, "name": name, "duration_ms": dur, "actions": acts}))["id"]

    # 阶段0：叠加演示（单灯 60 < 阈值 100 不亮，两灯 60+60 >= 100 才亮）
    s0 = scene("S0-叠加", "展台1", 200, [{"light": "L1", "at_ms": 0, "level": 60},
                                         {"light": "L1", "at_ms": 150, "level": 0},
                                         {"light": "L2", "at_ms": 50, "level": 60},
                                         {"light": "L2", "at_ms": 200, "level": 0}])
    # 阶段1：两台灯各自的场景（单放 3500ms <= 4000ms 不越限）
    sA1 = scene("SA1", "展台1", 3500, [{"light": "L1", "at_ms": 0, "level": 100},
                                       {"light": "L1", "at_ms": 3500, "level": 0}])
    sB1 = scene("SB1", "展台2", 3500, [{"light": "L2", "at_ms": 0, "level": 100},
                                       {"light": "L2", "at_ms": 3500, "level": 0}])
    # 阶段2：两段式场景（用于接管冻结/恢复）
    sA2 = scene("SA2", "展台1", 4800, [{"light": "L1", "at_ms": 0, "level": 100},
                                       {"light": "L1", "at_ms": 1800, "level": 0},
                                       {"light": "L1", "at_ms": 3000, "level": 100},
                                       {"light": "L1", "at_ms": 4800, "level": 0}])
    # 阶段3/4 使用的场景
    sA3 = scene("SA3", "展台1", 3500, [{"light": "L1", "at_ms": 0, "level": 100},
                                       {"light": "L1", "at_ms": 3500, "level": 0}])
    sB4 = scene("SB4", "展台3", 3000, [{"light": "L3", "at_ms": 0, "level": 100},
                                       {"light": "L3", "at_ms": 3000, "level": 0}])
    sB5 = scene("SB5", "展台3", 1000, [{"light": "L3", "at_ms": 0, "level": 100},
                                       {"light": "L3", "at_ms": 1000, "level": 0}])
    sA6 = scene("SA6", "展台1", 3500, [{"light": "L1", "at_ms": 0, "level": 100},
                                       {"light": "L1", "at_ms": 3500, "level": 0}])
    sA7 = scene("SA7", "展台1", 3500, [{"light": "L1", "at_ms": 0, "level": 100},
                                       {"light": "L1", "at_ms": 3500, "level": 0}])

    print("\n== 阶段0：共享区域亮级叠加，达到馆方阈值才算亮 ==")
    d = must_ok("触发S0", *call("POST", f"/scenes/{s0}/trigger", {}))
    a = {(x["light"], x["level"]): x["action_id"] for x in d["issued"]}
    advance(900)
    receipt(a[("L1", 60)], 20, "(L1->60)")
    receipt(a[("L2", 60)], 60, "(L2->60)")
    receipt(a[("L1", 0)], 160, "(L1->0)")
    receipt(a[("L2", 0)], 210, "(L2->0)")
    tl = call("GET", f"/zones/{zA}/timeline?from_ms=0&to_ms=500")[1]
    print(f"    时间线(确认): {tl['confirmed_lit']}  时间线(保守): {tl['conservative_lit']}")
    ok("单灯60不亮、双灯叠加才亮",
       tl["confirmed_lit"] == [[60, 160]],
       f"确认亮段={tl['confirmed_lit']}（仅两灯同时在亮级60时叠加到120>=100）")

    print("\n== 阶段1：两台灯单独都不越限，合放超限 -> 预检等待时长 ==")
    advance(1100)  # now=2000
    d = must_ok("触发SA1(L1)", *call("POST", f"/scenes/{sA1}/trigger", {}))
    a1 = {x["level"]: x["action_id"] for x in d["issued"]}
    advance(100)   # now=2100
    receipt(a1[100], 2030)
    advance(2900)  # now=5000
    st, d = call("POST", f"/scenes/{sB1}/trigger", {"dry_run": True})
    print(f"    预检SB1(L2): {json.dumps(d, ensure_ascii=False)}")
    ok("SB1预检：现在不能开场", st == 200 and not d["can_start_now"])
    ok("SB1预检：需等待6700ms（合放将超4000ms上限）",
       d["wait_ms"] == 6700 and d["earliest_start_ms"] == 11700, json.dumps(d))
    st, d = call("POST", f"/scenes/{sB1}/trigger", {})
    must_409("SB1直接触发被拒(too_early)", st, d, "too_early")
    advance(600)   # now=5600
    receipt(a1[0], 5560, "(SA1灭灯；收到时刻5600不参与亮度计算，只用真实生效5560)")
    advance(6100)  # now=11700
    d = must_ok("等待后触发SB1成功", *call("POST", f"/scenes/{sB1}/trigger", {}))
    b1 = {x["level"]: x["action_id"] for x in d["issued"]}
    advance(100)   # now=11800
    receipt(b1[100], 11730)
    advance(3500)  # now=15300
    receipt(b1[0], 15280)
    zone_status(zA, "(阶段1末)")

    print("\n== 阶段2：人工接管 ==")
    advance(8700)  # now=24000，历史已排出窗口
    d = must_ok("触发SA2(两段式)", *call("POST", f"/scenes/{sA2}/trigger", {}))
    c = {x["level"]: x["action_id"] for x in d["issued"]}
    c100 = [x["action_id"] for x in d["issued"] if x["level"] == 100]
    c0 = [x["action_id"] for x in d["issued"] if x["level"] == 0]
    advance(100)   # now=24100
    receipt(c100[0], 24040)
    advance(2000)  # now=26100
    receipt(c0[0], 25980)
    d = must_ok("接管开始", *call("POST", "/takeover/start", {}))
    ok("冻结SA2并取消尚未可能生效的旧计划动作",
       d["frozen_scene_ids"] == [sA2] and d["cancelled_action_count"] == 2, json.dumps(d))
    st, d = call("POST", f"/scenes/{sA2}/trigger", {})
    must_409("接管期间普通触发被拒，冻结场景不悄悄推进", st, d, "takeover_active")
    d = must_ok("接管动作 L1->100", *call("POST", "/takeover/action", {"light": "L1", "level": 100}))
    d1 = d["action_id"]
    advance(200)   # now=26300
    receipt(d1, 26180)
    d = must_ok("接管动作 L1->0(灭灯)", *call("POST", "/takeover/action", {"light": "L1", "level": 0}))
    d2 = d["action_id"]
    advance(100)   # now=26400
    st, d = call("POST", "/takeover/action", {"light": "L2", "level": 100})
    must_409("灭灯未确认->新点亮应等待", st, d, "unconfirmed_off")
    ok("等待至回执或最迟26500ms", d["wait_until_ms"] == 26500, json.dumps(d))
    receipt(d2, 26360, "(灭灯真实生效)")
    d = must_ok("回执后 L2->100 允许", *call("POST", "/takeover/action", {"light": "L2", "level": 100}))
    d3 = d["action_id"]
    advance(200)   # now=26600
    receipt(d3, 26440)
    d = must_ok("接管动作 L2->0", *call("POST", "/takeover/action", {"light": "L2", "level": 0}))
    d4 = d["action_id"]
    advance(100)   # now=26700
    receipt(d4, 26660)
    must_ok("接管结束", *call("POST", "/takeover/end", {}))
    sc = call("GET", f"/scenes/{sA2}")[1]
    print(f"    SA2状态={sc['status']} 各段: " +
          ", ".join(f"#{a['seq']}:{a['state']}" for a in sc["actions"]))
    ok("前两段已确认、后两段未播放", [a["state"] for a in sc["actions"]] ==
       ["confirmed", "confirmed", "unplayed", "unplayed"])
    st, d = call("POST", f"/scenes/{sA2}/trigger", {"mode": "start"})
    must_409("已确认段不能从头重演", st, d, "partial_replay_forbidden")
    st, d = call("POST", f"/scenes/{sA2}/trigger", {"dry_run": True, "mode": "resume"})
    print(f"    预演(resume): {json.dumps(d, ensure_ascii=False)}")
    ok("从尚未播放的首段重新预演", st == 200 and d["resume"] and d["wait_ms"] == 5680,
       json.dumps(d))
    advance(5680)  # now=32380
    d = must_ok("resume触发SA2尾段", *call("POST", f"/scenes/{sA2}/trigger", {"mode": "resume"}))
    ok("尾段重定基：仅剩未播放两段", len(d["issued"]) == 2 and d["resume"], json.dumps(d["issued"]))
    r3, r4 = d["issued"][0]["action_id"], d["issued"][1]["action_id"]
    advance(100)   # now=32480
    receipt(r3, 32410)
    advance(1820)  # now=34300
    receipt(r4, 34220)
    sc = call("GET", f"/scenes/{sA2}")[1]
    ok("SA2全部确认完成", sc["status"] == "done")
    st, d = call("POST", f"/scenes/{sA2}/trigger", {})
    must_409("完成后不能重演", st, d, "already_completed")

    print("\n== 阶段3：超时无回执 -> 待核；现场确认；分区独立前进 ==")
    advance(15700)  # now=50000
    d = must_ok("触发SB4(区域B)", *call("POST", f"/scenes/{sB4}/trigger", {}))
    e1 = d["issued"][0]["action_id"]
    advance(100)    # now=50100
    receipt(e1, 50060)
    advance(3200)   # now=53300，SB4灭灯动作hi=53200已超，无回执
    zs = zone_status(zB, "(区域B)")
    ok("区域B进入待核", zs["pending_verification"] and len(zs["overdue_action_ids"]) == 1)
    st, d = call("POST", f"/scenes/{sB4}/trigger", {"dry_run": True})
    must_409("待核区域禁止新点亮", st, d, "pending_verification")
    d = must_ok("区域A独立前进：触发SA3", *call("POST", f"/scenes/{sA3}/trigger", {}))
    f1 = d["issued"][0]["action_id"]
    f2 = d["issued"][1]["action_id"]
    advance(100)    # now=53400
    receipt(f1, 53330)
    advance(3500)   # now=56900
    receipt(f2, 56860)
    d = must_ok("区域B现场确认", *call("POST", f"/zones/{zB}/site-confirm", {"effective_ms": 53100}))
    ok("待核解除", not d["pending_verification"], json.dumps(d))
    zs = zone_status(zB, "(确认后)")
    ok("状态已清除", not zs["pending_verification"])
    st, d = call("POST", f"/scenes/{sB5}/trigger", {"dry_run": True})
    ok("区域B恢复点亮但需等窗口消解", st == 200 and d["wait_ms"] == 2200, json.dumps(d))
    advance(2200)   # now=59100
    d = must_ok("触发SB5", *call("POST", f"/scenes/{sB5}/trigger", {}))
    g1, g2 = d["issued"][0]["action_id"], d["issued"][1]["action_id"]
    advance(100)    # now=59200
    receipt(g1, 59130)
    advance(1000)   # now=60200
    receipt(g2, 60150)

    print("\n== 阶段4：窗口已超的实际反馈仍记录并单独标记 ==")
    st, d = call("POST", f"/scenes/{sA6}/trigger", {"dry_run": True})
    ok("SA6预检需等待", st == 200 and d["wait_ms"] == 2660, json.dumps(d))
    advance(2660)   # now=62860
    d = must_ok("触发SA6", *call("POST", f"/scenes/{sA6}/trigger", {}))
    h1, h2 = d["issued"][0]["action_id"], d["issued"][1]["action_id"]
    advance(100)    # now=62960
    receipt(h1, 62890)
    advance(4640)   # now=67600，h2 hi=66560 已超
    zs = zone_status(zA, "(灭灯回执迟到)")
    ok("迟到期间区域A进入待核", zs["pending_verification"])
    d = receipt(h2, 67500, "(真实生效67500，实际亮了4610ms>4000ms)")
    ok("窗口已超的回执仍记录并单独标记", d["flagged_window_exceeded"], json.dumps(d))
    zs = zone_status(zA, "(标记后)")
    ok("待核解除但保留越限标记", (not zs["pending_verification"]) and h2 in zs["flagged_action_ids"])
    st, d = call("POST", f"/scenes/{sA7}/trigger", {"dry_run": True})
    ok("没有足够安全时间前禁止新点亮", st == 200 and not d["can_start_now"]
       and d["wait_ms"] == 5900, json.dumps(d))
    st, d = call("POST", f"/scenes/{sA7}/trigger", {})
    must_409("直接触发被拒", st, d, "too_early")
    advance(5900)   # now=73500
    d = must_ok("消解后触发SA7", *call("POST", f"/scenes/{sA7}/trigger", {}))
    i1, i2 = d["issued"][0]["action_id"], d["issued"][1]["action_id"]
    advance(100)    # now=73600
    receipt(i1, 73530)
    advance(3600)   # now=77200
    receipt(i2, 77120)
    zone_status(zA, "(结束)")
    zone_status(zB, "(结束)")
    fl = call("GET", "/actions?flagged=1")[1]
    ok("越限标记持久可查", len(fl) == 1 and fl[0]["id"] == h2,
       f"flagged动作=#{fl[0]['id']} confirmed_ms={fl[0]['confirmed_ms']}")


if __name__ == "__main__":
    main()
