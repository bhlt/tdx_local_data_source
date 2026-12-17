# -*- coding: utf-8 -*-
"""
TQ 数据桥接服务（Windows 侧，零第三方依赖）

把通达信客户端 tqcenter 的能力封装成 HTTP / SSE，供 Linux 上的 tick-stock-panel 拉取。

启动：
    set TDX_PYPLUGINS=d:\\program\\new_tdx64\\PYPlugins\\user
    set BRIDGE_TOKEN=your-secret
    python scripts\\40_bridge_server.py

默认监听 127.0.0.1:18080（安全）。跨机访问请用 SSH 隧道，不要直接暴露公网：
    # 在 Linux 上执行
    ssh -N -L 18080:127.0.0.1:18080 user@windows-host

接口：
    GET /health                                   服务与客户端状态
    GET /universe?market=24                       股票池（24=中证500，5=全部A股）
    GET /bars?code=600519.SH&period=1d&count=100   K 线（默认后复权）
    GET /snapshot?code=600519.SH                  单只快照
    GET /snapshots?codes=a,b,c                    批量快照
    GET /pricevol?market=24                       全池报价（现价/涨幅/总量，500 只约 50ms）
    GET /stream?codes=a,b,c&interval=1&limit=60   SSE 实时推送（间隔秒）
    GET /trading_dates?market=5&start=20260101&end=20260131

所有接口都要求 token：
    Header: X-Auth-Token: <token>
    或参数: ?token=<token>
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

TDX_USER = os.environ.get("TDX_PYPLUGINS", r"d:\program\new_tdx64\PYPlugins\user")
sys.path.insert(0, TDX_USER)

import pandas as pd  # noqa: E402
from tqcenter import tq  # noqa: E402

HOST = os.environ.get("BRIDGE_HOST", "127.0.0.1")
PORT = int(os.environ.get("BRIDGE_PORT", "18080"))
TOKEN = os.environ.get("BRIDGE_TOKEN", "change-me")
MAX_CODES = 500

TQ_LOCK = threading.Lock()     # tqcenter 非线程安全，统一串行化
STARTED_AT = datetime.now()


def norm(df):
    """统一成 index=日期、columns=证券"""
    if df is None or getattr(df, "empty", True):
        return df
    if not isinstance(df.index, pd.DatetimeIndex):
        df = df.T
    df.index = pd.to_datetime(df.index)
    return df.sort_index()


def to_records(bars: dict, code: str) -> list[dict]:
    """把 get_market_data 的 dict 转成行记录"""
    close = norm(bars.get("Close"))
    if close is None or close.empty or code not in close.columns:
        return []
    out = []
    cols = {k: norm(bars.get(k)) for k in ("Open", "High", "Low", "Close", "Volume", "Amount")}
    for ts in close.index:
        row = {"time": ts.strftime("%Y-%m-%d %H:%M:%S") if ts.hour or ts.minute else ts.strftime("%Y-%m-%d")}
        for k, v in cols.items():
            if v is not None and code in v.columns:
                val = v.at[ts, code]
                row[k.lower()] = None if pd.isna(val) else float(val)
        out.append(row)
    return out


class Handler(BaseHTTPRequestHandler):
    server_version = "TQ-Bridge/0.1"

    # ---------- 工具 ----------
    def _authorized(self, qs: dict) -> bool:
        supplied = self.headers.get("X-Auth-Token") or (qs.get("token", [""])[0])
        return supplied == TOKEN

    def _send(self, obj, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _err(self, msg: str, status: int = 400) -> None:
        self._send({"ok": False, "error": msg}, status)

    def log_message(self, fmt, *args):  # 静音默认日志
        pass

    # ---------- 路由 ----------
    def do_GET(self):  # noqa: N802
        u = urlparse(self.path)
        qs = parse_qs(u.query)
        if not self._authorized(qs):
            return self._err("unauthorized", 401)

        try:
            if u.path == "/health":
                return self._send({
                    "ok": True,
                    "service": "tq-bridge",
                    "started_at": STARTED_AT.strftime("%Y-%m-%d %H:%M:%S"),
                    "uptime_sec": round((datetime.now() - STARTED_AT).total_seconds()),
                    "tdx_user": TDX_USER,
                })
            if u.path == "/universe":
                market = qs.get("market", ["24"])[0]
                with TQ_LOCK:
                    codes = tq.get_stock_list(market) or []
                return self._send({"ok": True, "market": market, "count": len(codes), "codes": codes})
            if u.path == "/bars":
                code = qs.get("code", [""])[0]
                if not code:
                    return self._err("code required")
                period = qs.get("period", ["1d"])[0]
                count = int(qs.get("count", ["200"])[0])
                adjust = qs.get("adjust", ["back"])[0]
                with TQ_LOCK:
                    data = tq.get_market_data(
                        field_list=["Open", "High", "Low", "Close", "Volume", "Amount"],
                        stock_list=[code], start_time="", end_time="",
                        count=count, dividend_type=adjust, period=period, fill_data=True,
                    )
                rows = to_records(data, code)
                return self._send({"ok": True, "code": code, "period": period,
                                   "adjust": adjust, "count": len(rows), "rows": rows})
            if u.path == "/pricevol":
                market = qs.get("market", [""])[0]
                raw = qs.get("codes", [""])[0]
                with TQ_LOCK:
                    codes = (tq.get_stock_list(market) or []) if market else [c for c in raw.split(",") if c]
                    codes = codes[:MAX_CODES]
                    if not codes:
                        return self._err("market 或 codes 至少提供一个")
                    t0 = time.perf_counter()
                    data = tq.get_pricevol(stock_list=codes) or {}
                return self._send({"ok": True, "count": len(data),
                                   "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                                   "data": data})
            if u.path in ("/snapshot", "/snapshots"):
                codes = [qs.get("code", [""])[0]] if u.path == "/snapshot" \
                    else qs.get("codes", [""])[0].split(",")
                codes = [c for c in codes if c][:MAX_CODES]
                if not codes:
                    return self._err("code(s) required")
                fields = qs.get("fields", ["Now,LastClose,Open,Max,Min,Volume,Amount"])[0].split(",")
                out = []
                t0 = time.perf_counter()
                with TQ_LOCK:
                    for c in codes:
                        try:
                            snap = tq.get_market_snapshot(stock_code=c, field_list=fields) or {}
                        except Exception as exc:  # noqa: BLE001
                            snap = {"error": str(exc)}
                        snap["code"] = c
                        out.append(snap)
                return self._send({"ok": True, "count": len(out),
                                   "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
                                   "data": out})
            if u.path == "/stream":
                return self._stream(qs)
            if u.path == "/trading_dates":
                market = qs.get("market", ["5"])[0]
                start = qs.get("start", [""])[0]
                end = qs.get("end", [""])[0]
                with TQ_LOCK:
                    dates = tq.get_trading_dates(market, start, end) or []
                return self._send({"ok": True, "market": market, "count": len(dates), "dates": dates})
            return self._err(f"unknown path: {u.path}", 404)
        except Exception as exc:  # noqa: BLE001
            return self._err(f"{type(exc).__name__}: {exc}", 500)

    def _stream(self, qs: dict) -> None:
        codes = [c for c in qs.get("codes", [""])[0].split(",") if c][:50]
        if not codes:
            return self._err("codes required")
        interval = max(0.2, float(qs.get("interval", ["1"])[0]))
        limit = int(qs.get("limit", ["0"])[0])          # 0 = 不限制
        fields = ["Now", "LastClose", "Volume", "Amount"]

        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()

        n = 0
        try:
            while limit <= 0 or n < limit:
                for c in codes:
                    with TQ_LOCK:
                        snap = tq.get_market_snapshot(stock_code=c, field_list=fields) or {}
                    snap["code"] = c
                    snap["ts"] = datetime.now().strftime("%H:%M:%S")
                    payload = json.dumps(snap, ensure_ascii=False, default=str)
                    self.wfile.write(f"data: {payload}\n\n".encode("utf-8"))
                self.wfile.flush()
                n += 1
                time.sleep(interval)
        except (BrokenPipeError, ConnectionResetError):
            pass


def main() -> int:
    if TOKEN == "change-me":
        print("WARN: 正在使用默认 token，请设置环境变量 BRIDGE_TOKEN")
    print(f"初始化 tqcenter（{TDX_USER}）...")
    tq.initialize(__file__)
    print(f"TQ 数据桥接服务已启动：http://{HOST}:{PORT}")
    print("健康检查：curl -H \"X-Auth-Token: <token>\" http://127.0.0.1:18080/health")
    httpd = ThreadingHTTPServer((HOST, PORT), Handler)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n正在关闭...")
    finally:
        httpd.server_close()
        try:
            tq.close()
        except Exception:  # noqa: BLE001
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
