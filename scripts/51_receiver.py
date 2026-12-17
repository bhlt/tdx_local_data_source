# -*- coding: utf-8 -*-
"""
Linux 侧接收站（零第三方依赖）

接收 Windows 推送的行情数据，幂等落 SQLite，并对外提供查询接口。
可在 SC_Linux 上直接运行；也可先在 Windows 本机试跑（端口不同即可）。

启动：
    export RELAY_TOKEN=your-secret
    python 51_receiver.py --host 0.0.0.0 --port 18081

接口（均需 X-Auth-Token）：
    POST /ingest          接收批次（支持 gzip）
    GET  /health          健康检查
    GET  /stats           入库统计、最后批次
    GET  /latest?codes=a,b   查询最新报价
    GET  /bars?code=...&period=1d&count=100
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import sqlite3
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

DB_LOCK = threading.Lock()
DB_PATH = os.path.join("data", "relay", "relay.db")
TOKEN = os.environ.get("RELAY_TOKEN", "change-me")


def init_db(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with sqlite3.connect(path) as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS quotes (
            code TEXT NOT NULL, ts TEXT NOT NULL,
            last_close REAL, now REAL, zaf REAL, volume REAL,
            PRIMARY KEY (code, ts)
        );
        CREATE TABLE IF NOT EXISTS bars (
            code TEXT NOT NULL, period TEXT NOT NULL, time TEXT NOT NULL,
            open REAL, high REAL, low REAL, close REAL, volume REAL, amount REAL,
            PRIMARY KEY (code, period, time)
        );
        CREATE TABLE IF NOT EXISTS batches (
            batch_id TEXT PRIMARY KEY, kind TEXT, rows INTEGER, received_at TEXT
        );
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
        """)


def handle_quotes(conn, rows: list[dict]) -> int:
    data = [(r["code"], r["ts"], r.get("last_close"), r.get("now"),
             r.get("zaf"), r.get("volume")) for r in rows]
    cur = conn.executemany(
        "INSERT OR IGNORE INTO quotes(code,ts,last_close,now,zaf,volume) VALUES (?,?,?,?,?,?)", data)
    return cur.rowcount


def handle_bars(conn, rows: list[dict]) -> int:
    data = [(r["code"], r.get("period", "1d"), r["time"], r.get("open"), r.get("high"),
             r.get("low"), r.get("close"), r.get("volume"), r.get("amount")) for r in rows]
    cur = conn.executemany(
        "INSERT OR IGNORE INTO bars(code,period,time,open,high,low,close,volume,amount) "
        "VALUES (?,?,?,?,?,?,?,?,?)", data)
    return cur.rowcount


class Handler(BaseHTTPRequestHandler):
    server_version = "TQ-Relay/0.1"

    def _auth(self, qs) -> bool:
        return (self.headers.get("X-Auth-Token") or qs.get("token", [""])[0]) == TOKEN

    def _send(self, obj, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):  # noqa: N802
        u = urlparse(self.path)
        qs = parse_qs(u.query)
        if not self._auth(qs):
            return self._send({"ok": False, "error": "unauthorized"}, 401)
        with DB_LOCK, sqlite3.connect(DB_PATH) as conn:
            if u.path == "/health":
                return self._send({"ok": True, "service": "tq-relay-receiver", "db": DB_PATH})
            if u.path == "/stats":
                q = conn.execute("SELECT COUNT(*), MAX(ts) FROM quotes").fetchone()
                b = conn.execute("SELECT COUNT(*), MAX(time) FROM bars").fetchone()
                n = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
                return self._send({"ok": True, "quotes": q[0], "last_quote_ts": q[1],
                                   "bars": b[0], "last_bar_time": b[1], "batches": n})
            if u.path == "/latest":
                codes = [c for c in qs.get("codes", [""])[0].split(",") if c]
                out = {}
                for c in codes:
                    row = conn.execute(
                        "SELECT ts,last_close,now,zaf,volume FROM quotes WHERE code=? ORDER BY ts DESC LIMIT 1",
                        (c,)).fetchone()
                    if row:
                        out[c] = {"ts": row[0], "last_close": row[1], "now": row[2],
                                  "zaf": row[3], "volume": row[4]}
                return self._send({"ok": True, "data": out})
            if u.path == "/bars":
                code = qs.get("code", [""])[0]
                period = qs.get("period", ["1d"])[0]
                n = int(qs.get("count", ["100"])[0])
                rows = conn.execute(
                    "SELECT time,open,high,low,close,volume,amount FROM bars "
                    "WHERE code=? AND period=? ORDER BY time DESC LIMIT ?",
                    (code, period, n)).fetchall()
                rows = [{"time": r[0], "open": r[1], "high": r[2], "low": r[3],
                         "close": r[4], "volume": r[5], "amount": r[6]} for r in reversed(rows)]
                return self._send({"ok": True, "code": code, "period": period, "rows": rows})
        return self._send({"ok": False, "error": "not found"}, 404)

    def do_POST(self):  # noqa: N802
        u = urlparse(self.path)
        qs = parse_qs(u.query)
        if not self._auth(qs):
            return self._send({"ok": False, "error": "unauthorized"}, 401)
        if u.path != "/ingest":
            return self._send({"ok": False, "error": "not found"}, 404)

        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        if self.headers.get("Content-Encoding", "").lower() == "gzip":
            raw = gzip.decompress(raw)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            return self._send({"ok": False, "error": f"bad json: {exc}"}, 400)

        batch_id = payload.get("batch_id", "")
        kind = payload.get("kind", "")
        rows = payload.get("rows", [])
        if not batch_id or not kind:
            return self._send({"ok": False, "error": "batch_id/kind required"}, 400)

        t0 = time.perf_counter()
        with DB_LOCK, sqlite3.connect(DB_PATH) as conn:
            dup = conn.execute("SELECT 1 FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
            if dup:
                return self._send({"ok": True, "duplicate": True, "accepted": 0,
                                   "batch_id": batch_id})
            accepted = handle_quotes(conn, rows) if kind == "quotes" else handle_bars(conn, rows)
            conn.execute("INSERT INTO batches(batch_id,kind,rows,received_at) VALUES (?,?,?,?)",
                         (batch_id, kind, len(rows), datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
            conn.commit()
        return self._send({"ok": True, "batch_id": batch_id, "kind": kind,
                           "received": len(rows), "accepted": accepted,
                           "duplicates": len(rows) - accepted,
                           "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1)})


def main() -> int:
    global DB_PATH, TOKEN
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=18081)
    ap.add_argument("--db", default=DB_PATH)
    ap.add_argument("--token", default=TOKEN)
    args = ap.parse_args()

    DB_PATH, TOKEN = args.db, args.token
    if TOKEN == "change-me":
        print("WARN: using default token, set RELAY_TOKEN")
    init_db(DB_PATH)
    print(f"receiver listening on http://{args.host}:{args.port}  db={DB_PATH}")
    httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
