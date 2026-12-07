#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
研学器材借还 —— 模拟柜台服务（Python + SQLite + 纯标准库 HTTP）。

每个柜台是一个可独立运行的进程，拥有独立 SQLite 数据库：
  - 联网时从中心预置资料（本台库存、领用凭据、场景类别、全量柜台 HMAC 目录），
    资料落盘后即可完全断网工作；
  - 断网时从本台可借库存按编号借出，记录签到回执、器材与老师指定的归还柜台，
    开出带 HMAC 签名的借出回执（可指定借出柜台本身）；
  - 归还只能由回执上指定的柜台办理；归还台在联系不上中心和借出台时，仅凭本地
    预置的柜台密钥目录即可验签、识别被改动过的回执，并保证同一笔借出只记一次
    归还；
  - 验收完好：器材立即进入归还台可借库存，断网中即可再次借出；验收损坏：隔离，
    不能再借；
  - 所有操作先持久化（同一事务写业务数据+幂等账）才交付成功回执；重启后同一
    请求编号重送取回原结果，不重复领用/归还/恢复已用掉的权利；同一请求编号
    更换内容一律拒绝；
  - 恢复联网后分批回传借出与验收记录。
"""
import argparse
import json
import os
import sys
import threading
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lending_common import (ApiError, canonical, connect, fingerprint, http_call,
                            now_ms, record_hash, sign, verify_sig)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- 预置资料（柜台目录与密钥、库存、凭据、场景）
CREATE TABLE IF NOT EXISTS peers (           -- 全量柜台 HMAC 目录（断网验签用）
  counter_code TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  hmac_secret TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS local_equipment ( -- 本台见过的器材库存
  code TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  category TEXT NOT NULL,
  state TEXT NOT NULL,                       -- available/lent/quarantined
  genesis_hash TEXT NOT NULL,
  tip_hash TEXT NOT NULL,                    -- 本台记录的链尖
  at_counter TEXT NOT NULL,                  -- 当前所在柜台编号
  updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS local_vouchers (  -- 分配给本台的签到领用凭据
  checkin_receipt_no TEXT PRIMARY KEY,
  scene TEXT NOT NULL,
  category TEXT NOT NULL,
  state TEXT NOT NULL,                       -- assigned/consumed
  lend_record_hash TEXT,
  updated_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS scenes (
  code TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  category TEXT NOT NULL
);
-- 全量器材主数据（编号->类别/名称/创世哈希）：断网跨台受理时识别新器材
CREATE TABLE IF NOT EXISTS equipment_catalog (
  code TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  category TEXT NOT NULL,
  genesis_hash TEXT NOT NULL
);
-- 本台开出/受理的交接记录（哈希链按器材编号延续）
CREATE TABLE IF NOT EXISTS records (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  record_hash TEXT NOT NULL UNIQUE,
  equipment TEXT NOT NULL,
  kind TEXT NOT NULL,                        -- lend/return
  seq INTEGER NOT NULL,                      -- 该器材全局链序号（接续中心/前柜台）
  prev_hash TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  signature TEXT NOT NULL,
  signer_counter TEXT NOT NULL,
  synced INTEGER NOT NULL DEFAULT 0,
  sync_batch_no TEXT,
  created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_records_equipment ON records(equipment, seq);
-- 借出回执台账（含归还状态；同一笔借出只能归还一次）
CREATE TABLE IF NOT EXISTS lends (
  record_hash TEXT PRIMARY KEY,
  equipment TEXT NOT NULL,
  checkin_receipt_no TEXT NOT NULL,
  lend_counter TEXT NOT NULL,
  return_counter TEXT NOT NULL,
  return_record_hash TEXT,                   -- 已归还时回填
  condition TEXT,                            -- ok/damaged
  created_ms INTEGER NOT NULL
);
-- 请求级幂等账：同请求编号重送取回原结果；换内容拒绝
CREATE TABLE IF NOT EXISTS idempotency (
  request_id TEXT PRIMARY KEY,
  endpoint TEXT NOT NULL,
  body_fingerprint TEXT NOT NULL,
  response_json TEXT NOT NULL,
  created_ms INTEGER NOT NULL
);
"""


class CounterApp:
    def __init__(self, db_path, counter_code, center_url=None):
        self.db_path = db_path
        self.counter_code = counter_code
        self.center_url = center_url
        self.conn = connect(db_path)
        self.conn.executescript(SCHEMA)
        self.lock = threading.RLock()
        if self._meta("counter_code") is None:
            self._set_meta("counter_code", counter_code)
        elif self._meta("counter_code") != counter_code:
            raise RuntimeError(
                f"数据库 {db_path} 属于柜台 {self._meta('counter_code')}，"
                f"不能以 {counter_code} 身份启动")
        if self._meta("mode") is None:
            self._set_meta("mode", "online")

    # ------------------------------------------------------------ 基础
    def _meta(self, key):
        r = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return r["value"] if r else None

    def _set_meta(self, key, value):
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))
        self.conn.commit()

    @property
    def mode(self):
        return self._meta("mode")

    def set_mode(self, body):
        mode = str(body.get("mode") or "").strip()
        if mode not in ("online", "offline"):
            raise ApiError(400, "bad_request", "mode 只能是 online 或 offline")
        self._set_meta("mode", mode)
        return {"counter": self.counter_code, "mode": mode}

    def _idempotent(self, endpoint, body, fn, key_field="request_id"):
        """请求级幂等：持久化后才返回；重试取回原结果；换内容 409。
        同步批次以 batch_no 为幂等键，其余业务以 request_id 为键。"""
        req_id = str(body.get(key_field) or "").strip()
        if not req_id:
            raise ApiError(400, "bad_request",
                           f"需要 {key_field}（请求编号，用于重试取原结果）")
        fp = fingerprint(body)
        old = self.conn.execute("SELECT * FROM idempotency WHERE request_id=?",
                                (req_id,)).fetchone()
        if old:
            if old["body_fingerprint"] != fp or old["endpoint"] != endpoint:
                raise ApiError(409, "request_id_reused",
                               "同一请求编号更换内容应被拒绝",
                               request_id=req_id, original_endpoint=old["endpoint"])
            resp = json.loads(old["response_json"])
            resp["idempotent_replay"] = True
            return resp
        result = fn()
        self.conn.execute(
            "INSERT INTO idempotency(request_id,endpoint,body_fingerprint,response_json,"
            "created_ms) VALUES(?,?,?,?,?)",
            (req_id, endpoint, fp, canonical(result), now_ms()))
        self.conn.commit()
        result["idempotent_replay"] = False
        return result

    def _secret_of(self, counter_code):
        r = self.conn.execute("SELECT hmac_secret FROM peers WHERE counter_code=?",
                              (counter_code,)).fetchone()
        if not r:
            raise ApiError(409, "unknown_counter",
                           f"本地柜台目录没有柜台 {counter_code} 的验签密钥，"
                           "需先联网预置资料", counter=counter_code)
        return r["hmac_secret"]

    def _own_secret(self):
        return self._secret_of(self.counter_code)

    # ------------------------------------------------------------ 预置
    def provision(self, body=None):
        """联网从中心拉取预置资料并落盘；落盘后即可断网。"""
        if self.mode != "online":
            raise ApiError(409, "counter_offline", "本台处于断网模式，不能预置/同步")
        if not self.center_url:
            raise ApiError(400, "no_center_url", "启动时未配置 --center")
        try:
            st, data = http_call(self.center_url, "GET",
                                 f"/counters/{self.counter_code}/provisioning")
        except urllib.error.URLError as e:
            raise ApiError(503, "center_unreachable", f"联系不上中心：{e}")
        if st != 200:
            raise ApiError(st, data.get("error", "provisioning_failed"),
                           data.get("message", ""))
        # 柜台目录与 HMAC 密钥（断网验签的根本）
        for p in data["counters"]:
            self.conn.execute(
                "INSERT INTO peers(counter_code,name,hmac_secret) VALUES(?,?,?) "
                "ON CONFLICT(counter_code) DO UPDATE SET name=excluded.name,"
                "hmac_secret=excluded.hmac_secret",
                (p["code"], p["name"], p["hmac_secret"]))
        # 场景类别
        for s in data["scenes"]:
            self.conn.execute(
                "INSERT INTO scenes(code,name,category) VALUES(?,?,?) "
                "ON CONFLICT(code) DO UPDATE SET name=excluded.name,category=excluded.category",
                (s["code"], s["name"], s["category"]))
        # 全量器材主数据（断网跨台识别用；登记后稳定， upsert 不影响本地流转状态）
        for e in data.get("equipment_catalog", []):
            self.conn.execute(
                "INSERT INTO equipment_catalog(code,name,category,genesis_hash) "
                "VALUES(?,?,?,?) ON CONFLICT(code) DO UPDATE SET name=excluded.name,"
                "category=excluded.category,genesis_hash=excluded.genesis_hash",
                (e["code"], e["name"], e["category"], e["genesis_hash"]))
        # 本台库存（已在本台流转的器材保留本地状态，只补齐新到器材与基线哈希）
        for e in data["equipment"]:
            old = self.conn.execute("SELECT * FROM local_equipment WHERE code=?",
                                    (e["code"],)).fetchone()
            if old:
                # 中心视角的链尖只作基线参考；本地已发生的流转不被覆盖
                continue
            self.conn.execute(
                "INSERT INTO local_equipment(code,name,category,state,genesis_hash,"
                "tip_hash,at_counter,updated_ms) VALUES(?,?,?, 'available', ?,?, ?,?)",
                (e["code"], e["name"], e["category"], e["genesis_hash"],
                 e["tip_hash"] or e["genesis_hash"], self.counter_code, now_ms()))
        # 领用凭据（已 consumed 的不回退为 assigned）
        for v in data["vouchers"]:
            old = self.conn.execute("SELECT * FROM local_vouchers WHERE checkin_receipt_no=?",
                                    (v["checkin_receipt_no"],)).fetchone()
            if old:
                continue
            self.conn.execute(
                "INSERT INTO local_vouchers(checkin_receipt_no,scene,category,state,"
                "updated_ms) VALUES(?,?,?, 'assigned', ?)",
                (v["checkin_receipt_no"], v["scene"], v["category"], now_ms()))
        self.conn.commit()
        return {"counter": self.counter_code, "provisioned": True,
                "peers": len(data["counters"]),
                "equipment": len(data["equipment"]),
                "equipment_catalog": len(data.get("equipment_catalog", [])),
                "vouchers": len(data["vouchers"]),
                "scenes": len(data["scenes"]),
                "mode": self.mode}

    # ------------------------------------------------------------ 借出
    def lend(self, body):
        return self._idempotent("lend", body, lambda: self._lend(body))

    def _lend(self, body):
        code = str(body.get("equipment") or "").strip()
        rcpt = str(body.get("checkin_receipt_no") or "").strip()
        return_counter = str(body.get("return_counter") or "").strip()
        if not code or not rcpt or not return_counter:
            raise ApiError(400, "bad_request",
                           "借出需要 equipment、checkin_receipt_no、return_counter")
        # 归还柜台必须是本地目录中已知柜台（可以是本台自己）
        self._secret_of(return_counter)
        eq = self.conn.execute("SELECT * FROM local_equipment WHERE code=?",
                               (code,)).fetchone()
        if not eq:
            raise ApiError(404, "no_such_equipment", f"本台没有器材 {code} 的库存资料")
        if eq["at_counter"] != self.counter_code:
            raise ApiError(409, "equipment_not_at_counter",
                           "器材不在本台，不能从本台借出", at_counter=eq["at_counter"])
        if eq["state"] == "lent":
            raise ApiError(409, "already_lent", "器材已借出，未归还前不能再借")
        if eq["state"] == "quarantined":
            raise ApiError(409, "equipment_quarantined", "器材已隔离（验收损坏），不能再借")
        v = self.conn.execute("SELECT * FROM local_vouchers WHERE checkin_receipt_no=?",
                              (rcpt,)).fetchone()
        if not v:
            raise ApiError(404, "no_such_voucher",
                           "本台没有该签到回执的领用凭据（需先由中心分配并预置）")
        if v["state"] == "consumed":
            raise ApiError(409, "voucher_consumed",
                           "每个签到回执只能领用一次，归还后也不能再领")
        # 场景配套类别必须与器材类别一致
        if v["category"] != eq["category"]:
            raise ApiError(409, "category_mismatch",
                           "器材类别与该签到回执对应场景的配套类别不一致",
                           equipment_category=eq["category"],
                           voucher_category=v["category"])
        seq = self._next_seq(code)
        ts = now_ms()
        rec = {
            "kind": "lend",
            "equipment": code,
            "seq": seq,
            "counter": self.counter_code,
            "checkin_receipt_no": rcpt,
            "return_counter": return_counter,
            "prev_hash": eq["tip_hash"],
            "at_ms": ts,
        }
        rh = record_hash(rec)
        rec["hash"] = rh
        signature = sign(self._own_secret(), rec)

        # 同一事务：记录 + 台账 + 库存翻转 + 凭据核销
        self.conn.execute(
            "INSERT INTO records(record_hash,equipment,kind,seq,prev_hash,payload_json,"
            "signature,signer_counter,created_ms) "
            "VALUES(?,?,'lend',?,?,?,?,?,?)",
            (rh, code, seq, eq["tip_hash"], canonical(rec), signature,
             self.counter_code, ts))
        self.conn.execute(
            "INSERT INTO lends(record_hash,equipment,checkin_receipt_no,lend_counter,"
            "return_counter,created_ms) VALUES(?,?,?,?,?,?)",
            (rh, code, rcpt, self.counter_code, return_counter, ts))
        self.conn.execute(
            "UPDATE local_equipment SET state='lent', tip_hash=?, updated_ms=? WHERE code=?",
            (rh, ts, code))
        self.conn.execute(
            "UPDATE local_vouchers SET state='consumed', lend_record_hash=?, updated_ms=? "
            "WHERE checkin_receipt_no=?", (rh, ts, rcpt))
        return {
            "lend_receipt": {
                "record": rec,
                "signature": signature,
                "signer_counter": self.counter_code,
            },
            "record_hash": rh,
            "equipment": code,
            "checkin_receipt_no": rcpt,
            "lend_counter": self.counter_code,
            "return_counter": return_counter,
            "at_ms": ts,
        }

    def _next_seq(self, code):
        # 哈希链的权威链接是 prev_hash；断网跨台时各台独立编号，seq 只作提示。
        r = self.conn.execute("SELECT COALESCE(MAX(seq),0) m FROM records WHERE equipment=?",
                              (code,)).fetchone()
        if r["m"]:
            return r["m"] + 1
        return 1

    # ------------------------------------------------------------ 归还
    def receive_return(self, body):
        return self._idempotent("return", body, lambda: self._receive_return(body))

    def _receive_return(self, body):
        receipt = body.get("lend_receipt")
        condition = str(body.get("condition") or "").strip()
        if not isinstance(receipt, dict) or condition not in ("ok", "damaged"):
            raise ApiError(400, "bad_request",
                           "归还需要 lend_receipt（借出回执原件）与 condition=ok|damaged")
        rec = receipt.get("record")
        signature = receipt.get("signature")
        signer = receipt.get("signer_counter")
        if not isinstance(rec, dict) or not signature or not signer:
            raise ApiError(409, "receipt_malformed", "借出回执结构不完整")
        # 1) 归还只能由回执指定的柜台办理
        if rec.get("return_counter") != self.counter_code:
            raise ApiError(409, "wrong_return_counter",
                           "归还只能由借出回执上指定的柜台办理",
                           designated_counter=rec.get("return_counter"),
                           this_counter=self.counter_code)
        # 2) 断网验签：本地预置的柜台密钥目录，无需联系中心或借出台
        secret = self._secret_of(signer)
        if not verify_sig(secret, rec, signature):
            raise ApiError(409, "receipt_tampered",
                           "借出回执签名核验失败：回执被改动过或签名伪造")
        # 3) 哈希自洽与链上字段
        embed_hash = rec.get("hash")
        actual_hash = record_hash(rec)
        if embed_hash != actual_hash:
            raise ApiError(409, "receipt_tampered", "借出回执内嵌哈希与内容不符")
        code = rec.get("equipment")
        lend_hash = embed_hash
        lend_row = self.conn.execute("SELECT * FROM lends WHERE record_hash=?",
                                     (lend_hash,)).fetchone()
        # 4) 同一笔借出只能记一次归还（幂等由请求账 + 台账双重保证）
        if lend_row and lend_row["return_record_hash"]:
            raise ApiError(409, "already_returned",
                           "该笔借出已办理归还，不能重复归还",
                           return_record_hash=lend_row["return_record_hash"],
                           condition=lend_row["condition"])
        # 5) 本地库存资料：若器材首次随归还进入本台，按回执建档
        eq = self.conn.execute("SELECT * FROM local_equipment WHERE code=?",
                               (code,)).fetchone()
        if eq is None:
            # 跨台归还：本台第一次见到这件器材，按预置主数据建档
            master = self._equipment_master(code)
            cat = self._infer_category(rec)
            name = master["name"] if master else code
            genesis = master["genesis_hash"] if master else rec.get("prev_hash", "")
            self.conn.execute(
                "INSERT INTO local_equipment(code,name,category,state,genesis_hash,"
                "tip_hash,at_counter,updated_ms) VALUES(?,?,?, 'lent', ?, ?, ?,?)",
                (code, name, cat, genesis,
                 lend_hash, self.counter_code, now_ms()))
            eq = self.conn.execute("SELECT * FROM local_equipment WHERE code=?",
                                   (code,)).fetchone()
        else:
            if eq["tip_hash"] != lend_hash and eq["state"] != "lent":
                # 本台已有该器材且链尖不是这笔借出：可能是重复/串台回执
                raise ApiError(409, "chain_mismatch",
                               "回执借出记录与本台器材链尖不一致，拒绝办理",
                               local_tip=eq["tip_hash"], receipt_lend=lend_hash)
        seq = self._next_seq(code)
        ts = now_ms()
        ret_rec = {
            "kind": "return",
            "equipment": code,
            "seq": seq,
            "counter": self.counter_code,
            "lend_hash": lend_hash,
            "condition": condition,
            "prev_hash": lend_hash,
            "at_ms": ts,
        }
        rh = record_hash(ret_rec)
        ret_rec["hash"] = rh
        ret_sig = sign(self._own_secret(), ret_rec)

        self.conn.execute(
            "INSERT INTO records(record_hash,equipment,kind,seq,prev_hash,payload_json,"
            "signature,signer_counter,created_ms) "
            "VALUES(?,?,'return',?,?,?,?,?,?)",
            (rh, code, seq, lend_hash, canonical(ret_rec), ret_sig,
             self.counter_code, ts))
        if lend_row is None:
            # 跨台借出、本台首次受理：登记借出台账快照（借出记录本身在借出台，中心核对时归位）
            self.conn.execute(
                "INSERT INTO lends(record_hash,equipment,checkin_receipt_no,lend_counter,"
                "return_counter,return_record_hash,condition,created_ms) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (lend_hash, code, rec.get("checkin_receipt_no", ""),
                 signer, self.counter_code, rh, condition, ts))
        else:
            self.conn.execute(
                "UPDATE lends SET return_record_hash=?, condition=? WHERE record_hash=?",
                (rh, condition, lend_hash))
        new_state = "quarantined" if condition == "damaged" else "available"
        self.conn.execute(
            "UPDATE local_equipment SET state=?, tip_hash=?, at_counter=?, updated_ms=? "
            "WHERE code=?", (new_state, rh, self.counter_code, ts, code))
        return {
            "return_record": {
                "record": ret_rec,
                "signature": ret_sig,
                "signer_counter": self.counter_code,
            },
            "record_hash": rh,
            "equipment": code,
            "condition": condition,
            "state": new_state,
            "lend_hash": lend_hash,
            "at_counter": self.counter_code,
            "at_ms": ts,
        }

    def _infer_category(self, lend_rec):
        # 1) 全量器材主数据（预置时下发，断网可用）
        code = lend_rec.get("equipment")
        m = self.conn.execute("SELECT category,name,genesis_hash FROM equipment_catalog "
                              "WHERE code=?", (code,)).fetchone()
        if m:
            return m["category"]
        # 2) 本台凭据目录
        rcpt = lend_rec.get("checkin_receipt_no")
        if rcpt:
            v = self.conn.execute("SELECT category FROM local_vouchers WHERE checkin_receipt_no=?",
                                  (rcpt,)).fetchone()
            if v:
                return v["category"]
        # 本台目录确实没有时给出显式错误，而不是猜测
        raise ApiError(409, "unknown_equipment_category",
                       "本台首次受理该器材且本地无其类别资料，需先联网预置",
                       equipment=code)

    def _equipment_master(self, code):
        return self.conn.execute("SELECT * FROM equipment_catalog WHERE code=?",
                                 (code,)).fetchone()

    # ------------------------------------------------------------ 验签查询
    def verify_receipt(self, body):
        """只核验借出回执真伪与要素，不改变任何状态（断网可用）。"""
        receipt = body.get("lend_receipt")
        if not isinstance(receipt, dict):
            raise ApiError(400, "bad_request", "需要 lend_receipt")
        rec, signature, signer = receipt.get("record"), receipt.get("signature"), \
            receipt.get("signer_counter")
        if not isinstance(rec, dict) or not signature or not signer:
            raise ApiError(409, "receipt_malformed", "借出回执结构不完整")
        try:
            secret = self._secret_of(signer)
        except ApiError:
            return {"valid": False, "reason": "unknown_signer",
                    "signer_counter": signer}
        valid_sig = verify_sig(secret, rec, signature)
        valid_hash = rec.get("hash") == record_hash(rec)
        already = self.conn.execute(
            "SELECT return_record_hash, condition FROM lends WHERE record_hash=?",
            (rec.get("hash"),)).fetchone()
        return {
            "valid": bool(valid_sig and valid_hash),
            "signature_ok": valid_sig,
            "hash_ok": valid_hash,
            "signer_counter": signer,
            "equipment": rec.get("equipment"),
            "designated_return_counter": rec.get("return_counter"),
            "this_counter": self.counter_code,
            "returnable_here": rec.get("return_counter") == self.counter_code,
            "already_returned": dict(already) if already and already["return_record_hash"]
            else None,
        }

    # ------------------------------------------------------------ 查询
    def inventory(self):
        rows = self.conn.execute(
            "SELECT * FROM local_equipment ORDER BY code").fetchall()
        return {"counter": self.counter_code, "mode": self.mode,
                "inventory": [dict(r) for r in rows]}

    def vouchers(self):
        rows = self.conn.execute("SELECT * FROM local_vouchers ORDER BY rowid").fetchall()
        return {"counter": self.counter_code,
                "vouchers": [dict(r) for r in rows]}

    def list_records(self, synced=None):
        sql = "SELECT * FROM records WHERE 1=1"
        args = []
        if synced is not None:
            sql += " AND synced=?"
            args.append(1 if synced else 0)
        sql += " ORDER BY equipment, seq"
        out = []
        for r in self.conn.execute(sql, args).fetchall():
            d = dict(r)
            d["payload"] = json.loads(d.pop("payload_json"))
            out.append(d)
        return {"counter": self.counter_code, "records": out}

    def list_lends(self):
        return {"counter": self.counter_code,
                "lends": [dict(r) for r in
                          self.conn.execute("SELECT * FROM lends ORDER BY created_ms")]}

    def catalog(self):
        return {"counter": self.counter_code,
                "equipment_catalog": [dict(r) for r in
                                      self.conn.execute(
                                          "SELECT * FROM equipment_catalog ORDER BY code")]}

    # ------------------------------------------------------------ 回传同步
    def sync_batch(self, body):
        return self._idempotent("sync", body, lambda: self._sync_batch(body),
                                key_field="batch_no")

    def _sync_batch(self, body):
        if self.mode != "online":
            raise ApiError(409, "counter_offline", "断网模式不能回传；恢复联网后再同步")
        if not self.center_url:
            raise ApiError(400, "no_center_url", "启动时未配置 --center")
        batch_no = str(body.get("batch_no") or "").strip()
        if not batch_no:
            raise ApiError(400, "bad_request", "需要 batch_no")
        rows = self.conn.execute(
            "SELECT * FROM records WHERE synced=0 ORDER BY equipment, seq").fetchall()
        if not rows:
            return {"batch_no": batch_no, "sent": 0, "center_result": None,
                    "note": "没有待回传记录"}
        items = [{"record": json.loads(r["payload_json"]),
                  "signature": r["signature"],
                  "signer": r["signer_counter"]} for r in rows]
        try:
            st, data = http_call(
                self.center_url, "POST", "/sync/batch",
                {"batch_no": batch_no, "counter": self.counter_code, "records": items})
        except urllib.error.URLError as e:
            raise ApiError(503, "center_unreachable", f"联系不上中心：{e}")
        if st != 200:
            raise ApiError(st, data.get("error", "sync_failed"),
                           data.get("message", ""), center_response=data)
        # 中心收到即记账（含 pending/duplicate/conflict 结果）；标记本台已回传。
        # 旧批次重送由中心幂等取回原结果，不会回退中心状态。
        for r in rows:
            self.conn.execute(
                "UPDATE records SET synced=1, sync_batch_no=? WHERE id=?",
                (batch_no, r["id"]))
        self.conn.commit()
        return {"batch_no": batch_no, "sent": len(rows),
                "record_hashes": [r["record_hash"] for r in rows],
                "center_result": data}

    def status(self):
        def n(sql, args=()):
            return self.conn.execute(sql, args).fetchone()[0]
        return {
            "counter": self.counter_code,
            "mode": self.mode,
            "center": self.center_url,
            "available": n("SELECT COUNT(*) FROM local_equipment WHERE state='available'"),
            "lent": n("SELECT COUNT(*) FROM local_equipment WHERE state='lent'"),
            "quarantined": n("SELECT COUNT(*) FROM local_equipment WHERE state='quarantined'"),
            "vouchers_assigned": n(
                "SELECT COUNT(*) FROM local_vouchers WHERE state='assigned'"),
            "vouchers_consumed": n(
                "SELECT COUNT(*) FROM local_vouchers WHERE state='consumed'"),
            "records_total": n("SELECT COUNT(*) FROM records"),
            "records_unsynced": n("SELECT COUNT(*) FROM records WHERE synced=0"),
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
                try:
                    if method == "POST" and seg == ["mode"]:
                        return app.set_mode(body)
                    if method == "POST" and seg == ["provision"]:
                        return app.provision(body)
                    if method == "POST" and seg == ["lend"]:
                        return app.lend(body)
                    if method == "POST" and seg == ["return"]:
                        return app.receive_return(body)
                    if method == "POST" and seg == ["receipts", "verify"]:
                        return app.verify_receipt(body)
                    if method == "POST" and seg == ["sync"]:
                        return app.sync_batch(body)
                    if method == "GET" and seg == ["status"]:
                        return app.status()
                    if method == "GET" and seg == ["inventory"]:
                        return app.inventory()
                    if method == "GET" and seg == ["vouchers"]:
                        return app.vouchers()
                    if method == "GET" and seg == ["records"]:
                        return app.list_records(
                            synced=int(query["synced"]) if "synced" in query else None)
                    if method == "GET" and seg == ["lends"]:
                        return app.list_lends()
                    if method == "GET" and seg == ["catalog"]:
                        return app.catalog()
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


def create_server(port, db_path, counter_code, center_url):
    app = CounterApp(db_path, counter_code, center_url)
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(app))
    srv.daemon_threads = True
    return srv


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="研学器材借还模拟柜台")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    ap.add_argument("--counter", required=True, help="本台柜台编号")
    ap.add_argument("--center", default=None, help="中心地址，如 http://127.0.0.1:8100")
    args = ap.parse_args()
    srv = create_server(args.port, args.db, args.counter, args.center)
    print(f"counter {args.counter} listening on http://127.0.0.1:{args.port} "
          f"db={args.db} center={args.center}")
    srv.serve_forever()
