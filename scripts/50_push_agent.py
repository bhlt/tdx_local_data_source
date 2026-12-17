# -*- coding: utf-8 -*-
"""
Windows 侧推送代理（零第三方依赖）

从通达信客户端取数，主动 push 到 Linux 接收站；网络中断时落本地 spool，恢复后补发。
Linux 侧无需连接通达信、无需积分、无需 tdxaidata。

用法：
    set TDX_PYPLUGINS=d:\\program\\new_tdx64\\PYPlugins\\user
    set RELAY_TOKEN=your-secret

    # 单次推送（适合用计划任务调度）
    python scripts\\50_push_agent.py --receiver http://linux-ip:18081 --once --limit 50 --with-bars --bars-limit 5

    # 常驻：每 3 秒推一次全市场报价
    python scripts\\50_push_agent.py --receiver http://linux-ip:18081 --market 24 --interval 3

设计要点：
    - 报价只推「变化」的行，未变化不占用带宽
    - 每个批次带唯一 batch_id，接收端幂等去重
    - 发送失败写入 spool 目录，下次循环优先补发（at-least-once）
    - gzip 压缩，500 只报价约 4KB/批
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime

TDX_USER = os.environ.get("TDX_PYPLUGINS", r"d:\program\new_tdx64\PYPlugins\user")
sys.path.insert(0, TDX_USER)

import pandas as pd  # noqa: E402
from tqcenter import tq  # noqa: E402


def post(receiver: str, token: str, payload: dict, timeout: float = 10.0) -> dict:
    body = gzip.compress(json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"))
    req = urllib.request.Request(
        receiver.rstrip("/") + "/ingest", data=body, method="POST",
        headers={"Content-Type": "application/json", "Content-Encoding": "gzip",
                 "X-Auth-Token": token},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def norm(df):
    if df is None or getattr(df, "empty", True):
        return df
    if not isinstance(df.index, pd.DatetimeIndex):
        df = df.T
    df.index = pd.to_datetime(df.index)
    return df.sort_index()


class Spool:
    """失败批次落盘，恢复后按时间顺序补发"""

    def __init__(self, path: str):
        self.path = path
        os.makedirs(path, exist_ok=True)

    def put(self, batch_id: str, payload: dict) -> None:
        tmp = os.path.join(self.path, batch_id + ".tmp")
        final = os.path.join(self.path, batch_id + ".json")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, default=str)
        os.replace(tmp, final)

    def files(self) -> list[str]:
        return sorted(os.path.join(self.path, f) for f in os.listdir(self.path) if f.endswith(".json"))

    def flush(self, receiver: str, token: str) -> tuple[int, int]:
        sent = failed = 0
        for fp in self.files():
            with open(fp, encoding="utf-8") as f:
                payload = json.load(f)
            try:
                post(receiver, token, payload)
                os.remove(fp)
                sent += 1
            except Exception:  # noqa: BLE001
                failed += 1
                break
        return sent, failed


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--receiver", required=True, help="例：http://192.168.1.20:18081")
    ap.add_argument("--token", default=os.environ.get("RELAY_TOKEN", "change-me"))
    ap.add_argument("--market", default="24")
    ap.add_argument("--limit", type=int, default=0, help="只推前 N 只（0=全部）")
    ap.add_argument("--interval", type=float, default=3.0)
    ap.add_argument("--cycles", type=int, default=0, help="0=常驻")
    ap.add_argument("--once", action="store_true", help="推送一轮后退出")
    ap.add_argument("--with-bars", action="store_true")
    ap.add_argument("--period", default="1d", help="K 线周期：1d / 5m / 15m / 30m / 1h")
    ap.add_argument("--bars-limit", type=int, default=5)
    ap.add_argument("--bars-count", type=int, default=250)
    ap.add_argument("--spool", default=os.path.join("data", "relay", "spool"))
    args = ap.parse_args()

    spool = Spool(args.spool)
    tq.initialize(__file__)

    codes = tq.get_stock_list(args.market) or []
    if args.limit:
        codes = codes[: args.limit]
    print(f"universe={len(codes)} receiver={args.receiver}")

    seq = int(time.time())
    last = {}
    sent_total = 0

    # 1) 历史 K 线（每次启动推一次，接收端按主键去重）
    if args.with_bars and codes:
        for c in codes[: args.bars_limit]:
            try:
                d = tq.get_market_data(
                    field_list=["Open", "High", "Low", "Close", "Volume", "Amount"],
                    stock_list=[c], start_time="", end_time="",
                    count=args.bars_count, dividend_type="back", period=args.period, fill_data=True)
                close = norm(d.get("Close"))
                if close is None or close.empty or c not in close.columns:
                    continue
                cols = {k: norm(d.get(k)) for k in ("Open", "High", "Low", "Close", "Volume", "Amount")}
                rows = []
                for ts in close.index:
                    stamp = f"{ts:%Y-%m-%d %H:%M:%S}" if args.period != "1d" else f"{ts:%Y-%m-%d}"
                    row = {"code": c, "period": args.period, "time": stamp}
                    for k, v in cols.items():
                        if v is not None and c in v.columns:
                            val = v.at[ts, c]
                            row[k.lower()] = None if pd.isna(val) else float(val)
                    rows.append(row)
                payload = {"batch_id": f"bars-{seq}-{uuid.uuid4().hex[:8]}", "kind": "bars",
                           "sent_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "rows": rows}
                try:
                    r = post(args.receiver, args.token, payload)
                    print(f"bars {c}: {r.get('accepted')} rows")
                except Exception as exc:  # noqa: BLE001
                    spool.put(payload["batch_id"], payload)
                    print(f"bars {c}: spooled ({exc})")
                seq += 1
            except Exception as exc:  # noqa: BLE001
                print(f"bars {c}: skip ({exc})")

    # 2) 报价循环
    cycle = 0
    try:
        while True:
            cycle += 1
            t0 = time.perf_counter()
            pv = tq.get_pricevol(stock_list=codes) or {}
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            rows = []
            for code, v in pv.items():
                key = (v.get("Now"), v.get("Volume"))
                if last.get(code) == key:
                    continue
                last[code] = key
                rows.append({
                    "code": code, "ts": ts,
                    "last_close": float(v["LastClose"]) if v.get("LastClose") else None,
                    "now": float(v["Now"]) if v.get("Now") else None,
                    "zaf": float(v["Zaf"]) if v.get("Zaf") else None,
                    "volume": float(v["Volume"]) if v.get("Volume") else None,
                })

            if rows:
                payload = {"batch_id": f"quotes-{seq}-{uuid.uuid4().hex[:8]}", "kind": "quotes",
                           "sent_at": ts, "rows": rows}
                try:
                    spool_sent, _ = spool.flush(args.receiver, args.token)
                    if spool_sent:
                        print(f"spool flushed: {spool_sent}")
                    r = post(args.receiver, args.token, payload)
                    sent_total += 1
                    print(f"[{ts}] quotes pushed rows={r.get('accepted')} "
                          f"dup={r.get('duplicates')} ms={r.get('elapsed_ms')}")
                except urllib.error.URLError as exc:
                    spool.put(payload["batch_id"], payload)
                    print(f"[{ts}] receiver unreachable, spooled ({exc.reason})")
                except Exception as exc:  # noqa: BLE001
                    spool.put(payload["batch_id"], payload)
                    print(f"[{ts}] push failed, spooled ({exc})")
            else:
                print(f"[{ts}] no change")

            if args.once or (args.cycles and cycle >= args.cycles):
                break
            time.sleep(max(0.2, args.interval - (time.perf_counter() - t0)))
    except KeyboardInterrupt:
        pass
    finally:
        tq.close()

    print(f"done: batches={sent_total} spool_pending={len(spool.files())}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
