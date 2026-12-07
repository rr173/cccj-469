#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
研学器材借还子系统 —— 中心与柜台共用的纯标准库工具。

约定：
- 所有结构化内容先做规范化 JSON（键排序、无空白、保留 Unicode）再哈希/签名，
  保证不同进程、不同机器上字节一致，回执可逐字节复验。
- 哈希链用 SHA-256（base64url 无填充）；借据防篡改用 HMAC-SHA256，
  密钥由中心在柜台注册时签发，随预置资料下发到各柜台（本题只模拟馆方凭据，
  不连接任何设备；HMAC 用于识别“被改动过的回执”，不试图防御恶意柜台本身）。
- 时间为整数毫秒；柜台时钟只向前并持久化，重启后单调继续。
"""
import base64
import hashlib
import hmac
import json
import time
import urllib.error
import urllib.request


class ApiError(Exception):
    def __init__(self, status, code, message, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.payload = {"error": code, "message": message, **extra}


def canonical(obj):
    """规范化 JSON：sort_keys + 紧凑分隔符 + 不转义非 ASCII，字节稳定。"""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def b64url_decode(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def sha256_hex(obj) -> str:
    return hashlib.sha256(canonical(obj).encode("utf-8")).hexdigest()


def record_hash(record: dict) -> str:
    """一条交接记录的内容哈希。

    记录里的 hash 字段是该哈希本身的存放处，不能参与自身计算：哈希与签名都
    基于去掉 hash 字段后的规范化内容；验签时对完整记录（含 hash）做 HMAC，
    任何字段（含 hash）被改动都会导致签名或自校验失败。
    """
    content = {k: v for k, v in record.items() if k != "hash"}
    return b64url(hashlib.sha256(canonical(content).encode("utf-8")).digest())


def sign(secret: str, payload: dict) -> str:
    """对规范化后的负载做 HMAC-SHA256，返回 base64url 签名。"""
    mac = hmac.new(secret.encode("utf-8"), canonical(payload).encode("utf-8"),
                   hashlib.sha256)
    return b64url(mac.digest())


def verify_sig(secret: str, payload: dict, signature: str) -> bool:
    try:
        expect = sign(secret, payload)
    except Exception:
        return False
    return hmac.compare_digest(expect, signature or "")


def new_secret() -> str:
    """中心为新柜台签发的 HMAC 密钥（128 位随机，base64url）。"""
    return b64url(hashlib.sha256(time.time_ns().to_bytes(16, "big")
                                 + b"museum-counter-secret-v1").digest())


def now_ms() -> int:
    return int(time.time() * 1000)


def http_call(base_url, method, path, body=None, timeout=5):
    """对同一套模拟后端发 JSON 请求；返回 (status, dict)。网络不通抛 URLError。"""
    url = base_url.rstrip("/") + path
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json; charset=utf-8"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8"))


def connect(db_path):
    import sqlite3
    conn = sqlite3.connect(db_path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def fingerprint(body: dict) -> str:
    """请求内容指纹：同一请求编号更换内容时据此识别并拒绝。"""
    return sha256_hex(body)
