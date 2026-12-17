# -*- coding: utf-8 -*-
"""
Linux 侧桥接客户端（零依赖，仅标准库）

用法：
    export BRIDGE_URL=http://127.0.0.1:18080
    export BRIDGE_TOKEN=your-secret
    python 41_bridge_client.py            # 自检：health / universe / bars / snapshots
    python 41_bridge_client.py --stream    # 实时推送（Ctrl+C 退出）

前提：Windows 侧已启动 40_bridge_server.py，并已建立 SSH 隧道：
    ssh -N -L 18080:127.0.0.1:18080 user@windows-host
"""
from __future__ import annotations

import json
import os
import sys
import urllib.parse
import urllib.request

BASE = os.environ.get("BRIDGE_URL", "http://127.0.0.1:18080").rstrip("/")
TOKEN = os.environ.get("BRIDGE_TOKEN", "change-me")


def get(path: str, **params):
    qs = urllib.parse.urlencode(params) if params else ""
    url = f"{BASE}{path}" + (f"?{qs}" if qs else "")
    req = urllib.request.Request(url, headers={"X-Auth-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode("utf-8"))


def stream(codes: str, interval: float = 1.0):
    url = f"{BASE}/stream?" + urllib.parse.urlencode({"codes": codes, "interval": interval})
    req = urllib.request.Request(url, headers={"X-Auth-Token": TOKEN})
    with urllib.request.urlopen(req, timeout=60) as r:
        for raw in r:
            line = raw.decode("utf-8").strip()
            if line.startswith("data: "):
                d = json.loads(line[6:])
                print(f"{d.get('ts')} {d.get('code')} now={d.get('Now')} "
                      f"vol={d.get('Volume')} amt={d.get('Amount')}")


def main() -> int:
    if "--stream" in sys.argv:
        print(f"订阅实时行情：{BASE}")
        stream("600519.SH,000001.SZ", interval=1.0)
        return 0

    print(f"BRIDGE_URL = {BASE}")
    h = get("/health")
    print(f"[health] ok={h.get('ok')} uptime={h.get('uptime_sec')}s tdx={h.get('tdx_user')}")

    u = get("/universe", market="24")
    print(f"[universe] 中证500 = {u.get('count')} 只，前 3：{u.get('codes', [])[:3]}")

    b = get("/bars", code="600519.SH", period="1d", count=5, adjust="back")
    print(f"[bars] {b.get('code')} {b.get('count')} 根，最后一条：{b.get('rows', [{}])[-1]}")

    s = get("/snapshots", codes="600519.SH,000001.SZ")
    print(f"[snapshots] {s.get('count')} 只，耗时 {s.get('elapsed_ms')}ms")
    for row in s.get("data", []):
        print(f"    {row.get('code')} now={row.get('Now')} last={row.get('LastClose')}")

    pv = get("/pricevol", market="24")
    sample = list(pv.get("data", {}).items())[:2]
    print(f"[pricevol] {pv.get('count')} 只，耗时 {pv.get('elapsed_ms')}ms，样例 {sample}")

    print("\n自检通过。Linux 侧可直接按此协议对接 tick-stock-panel。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
