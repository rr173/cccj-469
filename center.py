#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
研学器材借还 —— 中心服务（Python + SQLite + 纯标准库 HTTP）。

中心在联网准备阶段负责：
  1. 按编号登记每件器材及类别；为演示场景配置一种类别；登记柜台并签发 HMAC 密钥；
  2. 把尚未交给柜台的器材初配到指定柜台；把已有签到回执登记为“领用凭据”并
     分配给指定柜台（每个签到回执只属于一个柜台、只能领一次该场景的配套器材，
     归还后也不能再领）；
  3. 恢复联网后分批接收各柜台回传的借出/验收记录，按器材编号核对哈希链：
     - 先收到后一段（借出/归还）时不得覆盖尚未核对的前一段，挂为“待补前置”；
     - 资料补齐后按实际借还顺序成链，结果与实际顺序一致；
     - 旧批次重送不回退状态，冲突重送不改变原记录；
  4. 按器材编号查询：已核对的经手顺序、当前核对到的状态、已收到但缺前置的交接。

与团单、票、付款账完全独立：中心只登记/引用已有签到回执编号，不修改
server.py 中的任何团单、票或结算数据。纯数据模拟，不连接设备。
"""
import argparse
import json
import os
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lending_common import (ApiError, canonical, connect, fingerprint,
                            record_hash, verify_sig)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- 器材类别
CREATE TABLE IF NOT EXISTS categories (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL UNIQUE
);
-- 器材：馆务按编号登记
CREATE TABLE IF NOT EXISTS equipment (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  code TEXT NOT NULL UNIQUE,              -- 器材编号
  category_id INTEGER NOT NULL REFERENCES categories(id),
  name TEXT NOT NULL,
  status TEXT NOT NULL,                   -- central=中央在库 / counter=已在柜台 /
                                          -- lent=核对中的在外 / quarantined=隔离
  holder_counter_id INTEGER REFERENCES counters(id),  -- 当前持有柜台（中央在库时为 NULL）
  tip_hash TEXT,                          -- 已核对链尖哈希（初始初配为 genesis）
  tip_seq INTEGER NOT NULL DEFAULT 0,     -- 已核对到的链上序号
  genesis_hash TEXT NOT NULL,             -- 初配记录哈希，一切借出链的根
  assigned_ms INTEGER,                    -- 初配时刻
  updated_ms INTEGER NOT NULL
);
-- 演示场景：配置一种类别
CREATE TABLE IF NOT EXISTS demo_scenes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  code TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  category_id INTEGER NOT NULL REFERENCES categories(id)
);
-- 柜台：注册时签发 HMAC 密钥
CREATE TABLE IF NOT EXISTS counters (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  code TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  hmac_secret TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
-- 签到领用凭据：引用既有签到回执编号，与团单/票/付款账独立
CREATE TABLE IF NOT EXISTS vouchers (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  checkin_receipt_no TEXT NOT NULL UNIQUE,  -- 既有签到回执编号
  scene_code TEXT NOT NULL REFERENCES demo_scenes(code),
  assigned_counter_id INTEGER REFERENCES counters(id), -- NULL=尚未分配
  state TEXT NOT NULL DEFAULT 'registered', -- registered/assigned/consumed
  assignment_ms INTEGER,
  updated_ms INTEGER NOT NULL
);
-- 已核对的交接事件（每件器材一条哈希链，只追加、不回退）
CREATE TABLE IF NOT EXISTS equipment_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  equipment_code TEXT NOT NULL REFERENCES equipment(code),
  seq INTEGER NOT NULL,                   -- 该器材链上序号（genesis=0）
  kind TEXT NOT NULL,                     -- allocation/lend/return
  record_hash TEXT NOT NULL UNIQUE,       -- 内容哈希（去重/冲突识别）
  prev_hash TEXT NOT NULL,
  payload_json TEXT NOT NULL,             -- 柜台回传的完整记录
  signature TEXT NOT NULL,
  signer_counter_code TEXT NOT NULL,
  received_batch_id INTEGER,
  verified_ms INTEGER NOT NULL,
  UNIQUE(equipment_code, seq)
);
-- 已收到但尚缺前置、暂时无法核对的记录
CREATE TABLE IF NOT EXISTS pending_records (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  equipment_code TEXT NOT NULL,
  kind TEXT NOT NULL,
  record_hash TEXT NOT NULL UNIQUE,
  prev_hash TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  signature TEXT NOT NULL,
  signer_counter_code TEXT NOT NULL,
  batch_id INTEGER NOT NULL,
  reason TEXT NOT NULL,                   -- 缺的前置哈希
  received_ms INTEGER NOT NULL
);
-- 批次回执（幂等：同批次编号重送取回原结果；换内容拒绝）
CREATE TABLE IF NOT EXISTS sync_batches (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_no TEXT NOT NULL UNIQUE,
  counter_code TEXT NOT NULL,
  body_fingerprint TEXT NOT NULL,
  result_json TEXT NOT NULL,
  received_ms INTEGER NOT NULL
);
-- 冲突留痕：重送的同哈希记录若内容/签名与已存档不一致，拒绝并登记
CREATE TABLE IF NOT EXISTS conflicts (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_no TEXT NOT NULL,
  equipment_code TEXT NOT NULL,
  record_hash TEXT NOT NULL,
  reason TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  received_ms INTEGER NOT NULL
);
"""


class CenterApp:
    def __init__(self, db_path):
        self.conn = connect(db_path)
        self.conn.executescript(SCHEMA)
        self.lock = threading.RLock()
        if self._meta("boot_count") is None:
            self._set_meta("boot_count", 1)
        else:
            self._set_meta("boot_count", int(self._meta("boot_count")) + 1)
        # 重启后可接着核对：尝试把待补前置的记录再消化一轮（资料可能已补齐）
        self._drain_pending()

    # ------------------------------------------------------------ 基础
    def _meta(self, key):
        r = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return r["value"] if r else None

    def _set_meta(self, key, value):
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    def _now(self):
        import time
        return int(time.time() * 1000)

    def _category(self, ident):
        if isinstance(ident, int) or str(ident).isdigit():
            r = self.conn.execute("SELECT * FROM categories WHERE id=?",
                                  (int(ident),)).fetchone()
        else:
            r = self.conn.execute("SELECT * FROM categories WHERE name=?",
                                  (ident,)).fetchone()
        if not r:
            raise ApiError(404, "no_such_category", f"类别 {ident} 不存在")
        return r

    def _counter(self, ident):
        col = "id" if isinstance(ident, int) or str(ident).isdigit() else "code"
        r = self.conn.execute(f"SELECT * FROM counters WHERE {col}=?", (ident,)).fetchone()
        if not r:
            raise ApiError(404, "no_such_counter", f"柜台 {ident} 不存在")
        return r

    def _equipment(self, code):
        r = self.conn.execute("SELECT * FROM equipment WHERE code=?", (code,)).fetchone()
        if not r:
            raise ApiError(404, "no_such_equipment", f"器材 {code} 不存在")
        return r

    def _scene(self, code):
        r = self.conn.execute("SELECT * FROM demo_scenes WHERE code=?", (code,)).fetchone()
        if not r:
            raise ApiError(404, "no_such_scene", f"演示场景 {code} 不存在")
        return r

    # ------------------------------------------------------------ 登记
    def create_category(self, body):
        name = str(body.get("name") or "").strip()
        if not name:
            raise ApiError(400, "bad_request", "需要 name")
        try:
            cur = self.conn.execute("INSERT INTO categories(name) VALUES(?)", (name,))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise ApiError(409, "category_name_taken", f"类别 {name} 已登记")
        return {"category_id": cur.lastrowid, "name": name}

    def list_categories(self):
        return {"categories": [dict(r) for r in
                self.conn.execute("SELECT * FROM categories ORDER BY id")]}

    def register_equipment(self, body):
        code = str(body.get("code") or "").strip()
        name = str(body.get("name") or code).strip()
        if not code:
            raise ApiError(400, "bad_request", "需要 code（器材编号）")
        cat = self._category(body.get("category"))
        if self.conn.execute("SELECT 1 FROM equipment WHERE code=?", (code,)).fetchone():
            raise ApiError(409, "equipment_code_taken", f"器材 {code} 已登记")
        now = self._now()
        self.conn.execute(
            "INSERT INTO equipment(code,category_id,name,status,holder_counter_id,"
            "tip_hash,tip_seq,genesis_hash,updated_ms) VALUES(?,?,?, 'central',"
            "NULL, NULL, 0, '', ?)", (code, cat["id"], name, now))
        self.conn.commit()
        return {"equipment_code": code, "name": name,
                "category": cat["name"], "status": "central"}

    def list_equipment(self):
        rows = self.conn.execute(
            "SELECT e.*, c.name AS category_name FROM equipment e "
            "JOIN categories c ON c.id=e.category_id ORDER BY e.id").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if r["holder_counter_id"]:
                hc = self.conn.execute("SELECT code,name FROM counters WHERE id=?",
                                       (r["holder_counter_id"],)).fetchone()
                d["holder_counter"] = dict(hc) if hc else None
            else:
                d["holder_counter"] = None
            out.append(d)
        return {"equipment": out}

    def create_scene(self, body):
        code = str(body.get("code") or "").strip()
        name = str(body.get("name") or code).strip()
        if not code:
            raise ApiError(400, "bad_request", "需要 code（场景编号）")
        cat = self._category(body.get("category"))
        try:
            cur = self.conn.execute(
                "INSERT INTO demo_scenes(code,name,category_id) VALUES(?,?,?)",
                (code, name, cat["id"]))
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise ApiError(409, "scene_code_taken", f"场景 {code} 已登记")
        return {"scene_code": code, "name": name, "category": cat["name"]}

    def list_scenes(self):
        rows = self.conn.execute(
            "SELECT s.*, c.name AS category_name FROM demo_scenes s "
            "JOIN categories c ON c.id=s.category_id ORDER BY s.id").fetchall()
        return {"scenes": [dict(r) for r in rows]}

    def register_counter(self, body):
        from lending_common import new_secret
        code = str(body.get("code") or "").strip()
        name = str(body.get("name") or code).strip()
        if not code:
            raise ApiError(400, "bad_request", "需要 code（柜台编号）")
        if self.conn.execute("SELECT 1 FROM counters WHERE code=?", (code,)).fetchone():
            raise ApiError(409, "counter_code_taken", f"柜台 {code} 已注册")
        secret = new_secret()
        now = self._now()
        self.conn.execute(
            "INSERT INTO counters(code,name,hmac_secret,created_ms) VALUES(?,?,?,?)",
            (code, name, secret, now))
        self.conn.commit()
        return {"counter_code": code, "name": name, "hmac_secret": secret,
                "note": "密钥仅在注册时返回一次；预置柜台时由中心另行下发"}

    def list_counters(self):
        return {"counters": [{"id": r["id"], "code": r["code"], "name": r["name"]}
                             for r in self.conn.execute(
                                 "SELECT * FROM counters ORDER BY id")]}

    # ------------------------------------------------- 签到领用凭据
    def register_voucher(self, body):
        """登记一个既有签到回执作为领用凭据（不触碰团单/票/付款账）。"""
        rcpt = str(body.get("checkin_receipt_no") or "").strip()
        scene_code = str(body.get("scene") or "").strip()
        if not rcpt or not scene_code:
            raise ApiError(400, "bad_request",
                           "需要 checkin_receipt_no（既有签到回执编号）与 scene")
        self._scene(scene_code)
        if self.conn.execute("SELECT 1 FROM vouchers WHERE checkin_receipt_no=?",
                             (rcpt,)).fetchone():
            raise ApiError(409, "voucher_registered", f"签到回执 {rcpt} 已登记为领用凭据")
        now = self._now()
        self.conn.execute(
            "INSERT INTO vouchers(checkin_receipt_no,scene_code,state,updated_ms) "
            "VALUES(?,?,'registered',?)", (rcpt, scene_code, now))
        self.conn.commit()
        return {"voucher_id": self.conn.execute(
            "SELECT id FROM vouchers WHERE checkin_receipt_no=?", (rcpt,)).fetchone()["id"],
            "checkin_receipt_no": rcpt, "scene": scene_code, "state": "registered"}

    def assign_voucher(self, body):
        """把已有签到回执交给指定柜台办理一次领用。每个回执只属于一个柜台。"""
        rcpt = str(body.get("checkin_receipt_no") or "").strip()
        counter = self._counter(body.get("counter"))
        v = self.conn.execute("SELECT * FROM vouchers WHERE checkin_receipt_no=?",
                              (rcpt,)).fetchone()
        if not v:
            raise ApiError(404, "no_such_voucher", f"签到回执 {rcpt} 未登记为领用凭据")
        if v["state"] == "consumed":
            raise ApiError(409, "voucher_consumed", "该签到回执已领用，不能再次分配或领用")
        if v["assigned_counter_id"] is not None:
            if v["assigned_counter_id"] != counter["id"]:
                raise ApiError(409, "voucher_already_assigned",
                               "每个签到回执只能分配给一个柜台",
                               assigned_counter_id=v["assigned_counter_id"])
            # 重复分配给同一柜台：幂等取回
            return {"checkin_receipt_no": rcpt, "counter": counter["code"],
                    "state": v["state"], "retried": True}
        now = self._now()
        self.conn.execute(
            "UPDATE vouchers SET assigned_counter_id=?, state='assigned', "
            "assignment_ms=?, updated_ms=? WHERE id=?",
            (counter["id"], now, now, v["id"]))
        self.conn.commit()
        return {"checkin_receipt_no": rcpt, "counter": counter["code"],
                "state": "assigned", "retried": False}

    def list_vouchers(self):
        rows = self.conn.execute(
            "SELECT v.*, c.code AS counter_code FROM vouchers v "
            "LEFT JOIN counters c ON c.id=v.assigned_counter_id ORDER BY v.id").fetchall()
        return {"vouchers": [dict(r) for r in rows]}

    # ------------------------------------------------------------ 初配
    def allocate_equipment(self, body):
        """把尚未交给柜台的器材配到指定柜台（中央初配，只允许一次）。"""
        code = str(body.get("equipment") or "").strip()
        eq = self._equipment(code)
        counter = self._counter(body.get("counter"))
        if eq["status"] != "central" or eq["holder_counter_id"] is not None:
            holder = self.conn.execute("SELECT code FROM counters WHERE id=?",
                                       (eq["holder_counter_id"],)).fetchone()
            raise ApiError(409, "equipment_not_central",
                           "器材已交给柜台，中央不能重新配发；即使柜台长时间未回传，"
                           "也不是中央可重新配发的库存",
                           equipment=code, holder=holder["code"] if holder else None)
        now = self._now()
        genesis = {
            "kind": "allocation",
            "equipment": code,
            "counter": counter["code"],
            "at_ms": now,
            "note": "central initial allocation",
        }
        gh = record_hash(genesis)
        self.conn.execute(
            "UPDATE equipment SET status='counter', holder_counter_id=?, tip_hash=?, "
            "tip_seq=0, genesis_hash=?, assigned_ms=?, updated_ms=? WHERE id=?",
            (counter["id"], gh, gh, now, now, eq["id"]))
        # genesis 也作为已核对事件落库（seq=0），重启后链可重建
        self.conn.execute(
            "INSERT INTO equipment_events(equipment_code,seq,kind,record_hash,prev_hash,"
            "payload_json,signature,signer_counter_code,verified_ms) "
            "VALUES(?,0,'allocation',?,'',?,'CENTRAL','CENTRAL',?)",
            (code, gh, canonical(genesis), now))
        self.conn.commit()
        return {"equipment": code, "counter": counter["code"],
                "genesis_hash": gh, "status": "counter"}

    def provisioning_bundle(self, counter_code):
        """柜台预置/刷新资料：本台库存、凭据、场景类别、全量柜台目录与各自密钥。
        柜台据此在完全断网时也能验签任何柜台开出的借据。"""
        counter = self._counter(counter_code)
        equipment = [dict(r) for r in self.conn.execute(
            "SELECT e.code, e.name, c.name AS category, e.genesis_hash, e.tip_hash "
            "FROM equipment e JOIN categories c ON c.id=e.category_id "
            "WHERE e.holder_counter_id=? ORDER BY e.code", (counter["id"],))]
        vouchers = [dict(r) for r in self.conn.execute(
            "SELECT v.checkin_receipt_no, v.scene_code, s.category_id, "
            "c2.name AS category_name, v.state FROM vouchers v "
            "JOIN demo_scenes s ON s.code=v.scene_code "
            "JOIN categories c2 ON c2.id=s.category_id "
            "WHERE v.assigned_counter_id=? ORDER BY v.id", (counter["id"],))]
        scenes = [dict(r) for r in self.conn.execute(
            "SELECT s.code, s.name, c.name AS category FROM demo_scenes s "
            "JOIN categories c ON c.id=s.category_id ORDER BY s.id")]
        # 全量器材主数据：编号->类别/名称/创世哈希，登记后稳定；
        # 柜台据此在断网跨台受理时识别从未到过本台的器材（动态库存仍由柜台本地流转）
        catalog = [{"code": r["code"], "name": r["name"],
                    "category": r["category_name"],
                    "genesis_hash": r["genesis_hash"]}
                   for r in self.conn.execute(
                       "SELECT e.code, e.name, e.genesis_hash, c.name AS category_name "
                       "FROM equipment e JOIN categories c ON c.id=e.category_id "
                       "ORDER BY e.code")]
        peers = [{"code": r["code"], "name": r["name"], "hmac_secret": r["hmac_secret"]}
                 for r in self.conn.execute(
                     "SELECT * FROM counters ORDER BY id")]
        return {
            "counter": {"code": counter["code"], "name": counter["name"],
                        "hmac_secret": counter["hmac_secret"]},
            "equipment": equipment,
            "equipment_catalog": catalog,
            "vouchers": [{"checkin_receipt_no": v["checkin_receipt_no"],
                          "scene": v["scene_code"], "category": v["category_name"],
                          "state": v["state"]} for v in vouchers],
            "scenes": scenes,
            "counters": peers,
        }

    # ------------------------------------------------------- 回传与核对
    def _verify_record(self, rec, signature, signer_code):
        """中心侧验签 + 哈希自洽。返回 record_hash。"""
        counter = self.conn.execute("SELECT * FROM counters WHERE code=?",
                                    (signer_code,)).fetchone()
        if not counter:
            raise ApiError(400, "unknown_signer", f"未知柜台 {signer_code}")
        if not verify_sig(counter["hmac_secret"], rec, signature):
            raise ApiError(400, "bad_signature",
                           f"{signer_code} 回传记录签名核验失败（记录可能被改动）",
                           equipment=rec.get("equipment"))
        rh = record_hash(rec)
        if rec.get("hash") and rec["hash"] != rh:
            raise ApiError(400, "bad_record_hash", "记录内嵌哈希与内容不符")
        return rh

    def _try_verify_one(self, rec, signature, signer_code, batch_id):
        """尝试把一条记录接到器材链上。
        返回 ('verified', event_row) / ('pending', reason) / ('duplicate', row)
        / ('conflict', reason)。不抛业务异常（批次整体容错，逐条留痕）。"""
        code = rec.get("equipment")
        eq = self.conn.execute("SELECT * FROM equipment WHERE code=?", (code,)).fetchone()
        if not eq:
            return "pending", f"unknown_equipment:{code}"
        try:
            rh = self._verify_record(rec, signature, signer_code)
        except ApiError as e:
            return "conflict", e.code
        prev = rec.get("prev_hash", "")
        kind = rec.get("kind")

        # 1) 已核对过同哈希：旧批次重送，不回退状态
        ev = self.conn.execute(
            "SELECT * FROM equipment_events WHERE record_hash=?", (rh,)).fetchone()
        if ev:
            stored = json.loads(ev["payload_json"])
            if canonical(stored) != canonical(rec) or ev["signature"] != signature \
                    or ev["signer_counter_code"] != signer_code:
                self._log_conflict(batch_id, code, rh, "verified_record_content_conflict",
                                   {"incoming": rec, "stored": stored})
                return "conflict", "verified_record_content_conflict"
            return "duplicate", ev

        # 2) 在待补区：内容冲突留痕；若前置仍缺则按重复处理（不重复挂），
        #    若前置此刻已补齐则继续向下走成链流程（成链后删除待补行）。
        pr = self.conn.execute("SELECT * FROM pending_records WHERE record_hash=?",
                               (rh,)).fetchone()
        if pr:
            stored = json.loads(pr["payload_json"])
            if canonical(stored) != canonical(rec) or pr["signature"] != signature:
                self._log_conflict(batch_id, code, rh, "pending_record_content_conflict",
                                   {"incoming": rec, "stored": stored})
                return "conflict", "pending_record_content_conflict"
            if prev != self.conn.execute(
                    "SELECT tip_hash FROM equipment WHERE code=?", (code,)).fetchone()["tip_hash"]:
                return "duplicate", pr

        # 3) 业务规则校验（在能成链的前提下）
        if prev != eq["tip_hash"]:
            return "pending", f"missing_predecessor:need={eq['tip_hash']}:got={prev}"
        ok, why = self._business_check(eq, rec, kind, signer_code)
        if not ok:
            self._log_conflict(batch_id, code, rh, why, {"record": rec})
            return "conflict", why

        # 4) 成链
        seq = eq["tip_seq"] + 1
        now = self._now()
        self.conn.execute(
            "INSERT INTO equipment_events(equipment_code,seq,kind,record_hash,prev_hash,"
            "payload_json,signature,signer_counter_code,received_batch_id,verified_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (code, seq, kind, rh, prev, canonical(rec), signature, signer_code,
             batch_id, now))
        self._apply_event_state(eq, rec, kind, rh, seq, now)
        new_ev = self.conn.execute(
            "SELECT * FROM equipment_events WHERE record_hash=?", (rh,)).fetchone()
        return "verified", new_ev

    def _business_check(self, eq, rec, kind, signer_code):
        """成链时的业务一致性检查。"""
        if kind == "lend":
            # 借出柜台必须是当前持有柜台；上一事件若为借出则器材在外，不能再借
            if rec.get("counter") is None:
                return False, "lend_missing_counter"
            holder = self.conn.execute(
                "SELECT c.code FROM equipment e JOIN counters c ON c.id=e.holder_counter_id "
                "WHERE e.code=?", (eq["code"],)).fetchone()
            if not holder or holder["code"] != rec["counter"]:
                return False, "lend_by_non_holder"
            if eq["status"] == "lent":
                return False, "already_lent"
            if not rec.get("checkin_receipt_no") or not rec.get("return_counter"):
                return False, "lend_missing_fields"
        elif kind == "return":
            if eq["status"] != "lent":
                return False, "return_without_lend"
            if rec.get("counter") is None:
                return False, "return_missing_counter"
            if rec.get("condition") not in ("ok", "damaged"):
                return False, "bad_condition"
            # 归还只能由借出回执上指定的归还柜台办理；链尖即这笔借出
            tip = self.conn.execute(
                "SELECT * FROM equipment_events WHERE equipment_code=? "
                "AND record_hash=?", (eq["code"], eq["tip_hash"])).fetchone()
            if tip:
                lend_rec = json.loads(tip["payload_json"])
                if tip["kind"] == "lend" \
                        and lend_rec.get("return_counter") != rec["counter"]:
                    return False, "wrong_return_counter"
                if rec.get("lend_hash") and rec["lend_hash"] != tip["record_hash"]:
                    return False, "return_lend_hash_mismatch"
        else:
            return False, f"unsupported_kind:{kind}"
        return True, ""

    def _apply_event_state(self, eq, rec, kind, rh, seq, now):
        if kind == "lend":
            target = self.conn.execute("SELECT id FROM counters WHERE code=?",
                                       (rec["return_counter"],)).fetchone()
            self.conn.execute(
                "UPDATE equipment SET status='lent', holder_counter_id=?, tip_hash=?, "
                "tip_seq=?, updated_ms=? WHERE id=?",
                (target["id"] if target else eq["holder_counter_id"], rh, seq, now,
                 eq["id"]))
            # 领用凭据在中心侧也标记 consumed（柜台侧先标记，回传后中心对齐）
            self.conn.execute(
                "UPDATE vouchers SET state='consumed', updated_ms=? "
                "WHERE checkin_receipt_no=?", (now, rec["checkin_receipt_no"]))
        elif kind == "return":
            target = self.conn.execute("SELECT id FROM counters WHERE code=?",
                                       (rec["counter"],)).fetchone()
            new_status = "quarantined" if rec["condition"] == "damaged" else "counter"
            self.conn.execute(
                "UPDATE equipment SET status=?, holder_counter_id=?, tip_hash=?, "
                "tip_seq=?, updated_ms=? WHERE id=?",
                (new_status, target["id"] if target else eq["holder_counter_id"],
                 rh, seq, now, eq["id"]))

    def _log_conflict(self, batch_id, code, rh, reason, detail):
        self.conn.execute(
            "INSERT INTO conflicts(batch_no,equipment_code,record_hash,reason,detail_json,"
            "received_ms) VALUES(?,?,?,?,?,?)",
            (str(batch_id), code, rh, reason, canonical(detail), self._now()))

    def _put_pending(self, rec, signature, signer_code, batch_id, reason):
        self.conn.execute(
            "INSERT INTO pending_records(equipment_code,kind,record_hash,prev_hash,"
            "payload_json,signature,signer_counter_code,batch_id,reason,received_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (rec["equipment"], rec["kind"], record_hash(rec), rec.get("prev_hash", ""),
             canonical(rec), signature, signer_code, batch_id, reason, self._now()))

    def _drain_pending(self):
        """资料补齐后反复消化待补记录，直到一轮没有新增成链为止。"""
        progressed = True
        while progressed:
            progressed = False
            rows = self.conn.execute(
                "SELECT * FROM pending_records ORDER BY id").fetchall()
            for pr in rows:
                rec = json.loads(pr["payload_json"])
                state, info = self._try_verify_one(
                    rec, pr["signature"], pr["signer_counter_code"], pr["batch_id"])
                if state == "verified":
                    self.conn.execute("DELETE FROM pending_records WHERE id=?",
                                      (pr["id"],))
                    progressed = True
                elif state == "conflict":
                    # 前置补齐后判定为业务冲突：移出待补区，冲突表已留痕，不再悬挂
                    self.conn.execute("DELETE FROM pending_records WHERE id=?",
                                      (pr["id"],))
                # duplicate / 仍缺前置：保留原样
        self.conn.commit()

    def ingest_batch(self, body):
        batch_no = str(body.get("batch_no") or "").strip()
        counter_code = str(body.get("counter") or "").strip()
        records = body.get("records")
        if not batch_no or not counter_code or not isinstance(records, list):
            raise ApiError(400, "bad_request",
                           "需要 batch_no、counter 与 records 列表")
        self._counter(counter_code)
        fp = fingerprint(body)
        old = self.conn.execute("SELECT * FROM sync_batches WHERE batch_no=?",
                                (batch_no,)).fetchone()
        if old:
            if old["body_fingerprint"] != fp:
                raise ApiError(409, "batch_no_reused",
                               "同一批次编号更换内容应被拒绝", batch_no=batch_no)
            return json.loads(old["result_json"])  # 旧批次重送：取回原结果，不回退状态

        cur = self.conn.execute(
            "INSERT INTO sync_batches(batch_no,counter_code,body_fingerprint,"
            "result_json,received_ms) VALUES(?,?,?,'{}',?)",
            (batch_no, counter_code, fp, self._now()))
        batch_id = cur.lastrowid
        detail = []
        n_ver = n_dup = n_pend = n_conf = 0
        for item in records:
            rec = item.get("record")
            sig = item.get("signature")
            signer = item.get("signer", counter_code)
            if not isinstance(rec, dict) or not sig:
                n_conf += 1
                detail.append({"status": "conflict", "reason": "malformed_item"})
                continue
            state, info = self._try_verify_one(rec, sig, signer, batch_id)
            if state == "verified":
                n_ver += 1
                self.conn.execute(
                    "DELETE FROM pending_records WHERE record_hash=?",
                    (info["record_hash"],))
                self.conn.commit()
                detail.append({"status": "verified", "equipment": rec.get("equipment"),
                               "kind": rec.get("kind"), "seq": info["seq"],
                               "record_hash": info["record_hash"]})
            elif state == "duplicate":
                n_dup += 1
                detail.append({"status": "duplicate", "equipment": rec.get("equipment"),
                               "kind": rec.get("kind")})
            elif state == "conflict":
                n_conf += 1
                self.conn.commit()
                detail.append({"status": "conflict", "equipment": rec.get("equipment"),
                               "reason": info})
            else:
                n_pend += 1
                self._put_pending(rec, sig, signer, batch_id, info)
                self.conn.commit()
                detail.append({"status": "pending", "equipment": rec.get("equipment"),
                               "kind": rec.get("kind"), "reason": info})
        # 新成链可能补齐了某些待补记录的前置：再消化一轮
        self._drain_pending()
        still_pending = self.conn.execute(
            "SELECT COUNT(*) c FROM pending_records WHERE batch_id=?",
            (batch_id,)).fetchone()["c"]
        result = {"batch_no": batch_no, "counter": counter_code,
                  "verified": n_ver, "duplicate": n_dup,
                  "pending": n_pend, "conflict": n_conf,
                  "pending_remaining": still_pending, "items": detail,
                  "retried": False}
        self.conn.execute("UPDATE sync_batches SET result_json=? WHERE id=?",
                          (canonical(result), batch_id))
        self.conn.commit()
        return result

    # ------------------------------------------------------------ 查询
    def equipment_chain(self, code):
        """按器材编号：已核对经手顺序、当前状态、已收到但尚缺前置的交接。"""
        eq = self._equipment(code)
        events = [dict(r) for r in self.conn.execute(
            "SELECT * FROM equipment_events WHERE equipment_code=? ORDER BY seq",
            (code,))]
        for ev in events:
            ev["payload"] = json.loads(ev.pop("payload_json"))
        pending = [dict(r) for r in self.conn.execute(
            "SELECT * FROM pending_records WHERE equipment_code=? ORDER BY id",
            (code,))]
        for pr in pending:
            pr["payload"] = json.loads(pr.pop("payload_json"))
        holder = None
        if eq["holder_counter_id"]:
            holder = self.conn.execute("SELECT code,name FROM counters WHERE id=?",
                                       (eq["holder_counter_id"],)).fetchone()
            holder = dict(holder) if holder else None
        return {
            "equipment": code,
            "status": eq["status"],
            "holder_counter": holder,
            "tip_seq": eq["tip_seq"],
            "tip_hash": eq["tip_hash"],
            "genesis_hash": eq["genesis_hash"],
            "verified_chain": events,
            "pending_records": pending,
        }

    def list_pending(self):
        rows = self.conn.execute(
            "SELECT p.*, e.tip_hash AS current_tip FROM pending_records p "
            "LEFT JOIN equipment e ON e.code=p.equipment_code ORDER BY p.id").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["payload"] = json.loads(d.pop("payload_json"))
            out.append(d)
        return {"pending": out}

    def list_conflicts(self):
        rows = self.conn.execute("SELECT * FROM conflicts ORDER BY id").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["detail"] = json.loads(d.pop("detail_json"))
            out.append(d)
        return {"conflicts": out}

    def status(self):
        def n(sql):
            return self.conn.execute(sql).fetchone()[0]
        return {
            "boot_count": int(self._meta("boot_count")),
            "equipment_total": n("SELECT COUNT(*) FROM equipment"),
            "equipment_central": n("SELECT COUNT(*) FROM equipment WHERE status='central'"),
            "equipment_on_counter": n("SELECT COUNT(*) FROM equipment WHERE status='counter'"),
            "equipment_lent": n("SELECT COUNT(*) FROM equipment WHERE status='lent'"),
            "equipment_quarantined": n(
                "SELECT COUNT(*) FROM equipment WHERE status='quarantined'"),
            "events_verified": n("SELECT COUNT(*) FROM equipment_events "
                                 "WHERE kind!='allocation'"),
            "pending_records": n("SELECT COUNT(*) FROM pending_records"),
            "conflicts": n("SELECT COUNT(*) FROM conflicts"),
            "counters": n("SELECT COUNT(*) FROM counters"),
            "vouchers": n("SELECT COUNT(*) FROM vouchers"),
        }


# ---------------------------------------------------------------- HTTP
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
            return [s for s in p[0].split("/") if s], p[1] if len(p) == 2 else ""

        def _route(self, method):
            seg, _ = self._parts()
            body = self._body() if method == "POST" else {}
            with app.lock:
                try:
                    if method == "POST" and seg == ["reset"]:
                        app.conn.executescript(
                            "DELETE FROM conflicts; DELETE FROM pending_records; "
                            "DELETE FROM equipment_events; DELETE FROM sync_batches; "
                            "DELETE FROM vouchers; DELETE FROM equipment; "
                            "DELETE FROM demo_scenes; DELETE FROM counters; "
                            "DELETE FROM categories; DELETE FROM meta;")
                        app.conn.commit()
                        app._set_meta("boot_count", 1)
                        app.conn.commit()
                        return {"reset": True}
                    if method == "POST" and seg == ["categories"]:
                        return app.create_category(body)
                    if method == "GET" and seg == ["categories"]:
                        return app.list_categories()
                    if method == "POST" and seg == ["equipment"]:
                        return app.register_equipment(body)
                    if method == "GET" and seg == ["equipment"]:
                        return app.list_equipment()
                    if method == "POST" and seg == ["scenes"]:
                        return app.create_scene(body)
                    if method == "GET" and seg == ["scenes"]:
                        return app.list_scenes()
                    if method == "POST" and seg == ["counters"]:
                        return app.register_counter(body)
                    if method == "GET" and seg == ["counters"]:
                        return app.list_counters()
                    if method == "POST" and seg == ["vouchers"]:
                        return app.register_voucher(body)
                    if method == "GET" and seg == ["vouchers"]:
                        return app.list_vouchers()
                    if method == "POST" and seg == ["vouchers", "assign"]:
                        return app.assign_voucher(body)
                    if method == "POST" and seg == ["equipment", "allocate"]:
                        return app.allocate_equipment(body)
                    if method == "GET" and len(seg) == 3 and seg[0] == "counters" \
                            and seg[2] == "provisioning":
                        return app.provisioning_bundle(seg[1])
                    if method == "POST" and seg == ["sync", "batch"]:
                        return app.ingest_batch(body)
                    if method == "GET" and seg == ["pending"]:
                        return app.list_pending()
                    if method == "GET" and seg == ["conflicts"]:
                        return app.list_conflicts()
                    if method == "GET" and seg == ["status"]:
                        return app.status()
                    if method == "GET" and len(seg) == 3 and seg[0] == "equipment" \
                            and seg[2] == "chain":
                        return app.equipment_chain(seg[1])
                    raise ApiError(404, "not_found",
                                   f"未知路由 {method} /{'/'.join(seg)}")
                except ApiError:
                    app.conn.rollback()
                    raise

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


def create_server(port, db_path):
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(CenterApp(db_path)))
    srv.daemon_threads = True
    return srv


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="研学器材借还中心服务")
    ap.add_argument("--port", type=int, default=8100)
    ap.add_argument("--db", default="center.db")
    args = ap.parse_args()
    srv = create_server(args.port, args.db)
    print(f"center listening on http://127.0.0.1:{args.port}  db={args.db}")
    srv.serve_forever()
