# -*- coding: utf-8 -*-
"""
拉取中证500的 5 分钟线并落盘（只读，不下单）

前置：客户端已完成「盘后数据下载 → 5 分钟线」
输出（data/cache/）：
    ohlcv_zz500_5m.pkl   dict[str, DataFrame]，index=时间，columns=代码（后复权）
    meta_5m.json         区间、根数、覆盖率、耗时
"""
from __future__ import annotations

import json
import os
import pickle
import sys
import time
from datetime import datetime

import pandas as pd

TDX_USER = os.environ.get("TDX_PYPLUGINS", r"d:\program\new_tdx64\PYPlugins\user")
sys.path.insert(0, TDX_USER)
from tqcenter import tq  # noqa: E402

CACHE_DIR = os.path.join("data", "cache")
FIELDS = ["Open", "High", "Low", "Close", "Volume", "Amount"]
CHUNK = 100


def norm(df):
    if df is None or getattr(df, "empty", True):
        return df
    if not isinstance(df.index, pd.DatetimeIndex):
        df = df.T
    df.index = pd.to_datetime(df.index)
    return df.sort_index()


def main() -> int:
    os.makedirs(CACHE_DIR, exist_ok=True)
    tq.initialize(__file__)

    codes = tq.get_stock_list("24") or []
    print(f"中证500：{len(codes)} 只")

    frames: dict[str, pd.DataFrame] = {}
    t_all = time.perf_counter()
    for i in range(0, len(codes), CHUNK):
        sub = codes[i:i + CHUNK]
        t0 = time.perf_counter()
        raw = tq.get_market_data(
            field_list=FIELDS, stock_list=sub, start_time="", end_time="",
            count=-1, dividend_type="back", period="5m", fill_data=True,
        )
        for k in FIELDS:
            v = norm(raw.get(k))
            if v is None or v.empty:
                continue
            if k in frames:
                frames[k] = pd.concat([frames[k], v], axis=1).sort_index()
            else:
                frames[k] = v
        print(f"  {i + len(sub):3d}/{len(codes)}  本批 {(time.perf_counter() - t0):.1f}s")

    close = frames["Close"]
    idx = close.index
    cov = close.notna().sum(axis=1)
    meta = {
        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "period": "5m",
        "dividend_type": "back",
        "stock_count": int(close.shape[1]),
        "bars": int(close.shape[0]),
        "start": f"{idx[0]:%Y-%m-%d %H:%M}",
        "end": f"{idx[-1]:%Y-%m-%d %H:%M}",
        "trading_days": int(len(pd.unique(idx.normalize()))),
        "coverage_mean": round(float(cov.mean()), 1),
        "coverage_min": int(cov.min()),
        "nan_ratio": round(float(close.isna().mean().mean()), 4),
        "elapsed_seconds": round(time.perf_counter() - t_all, 1),
    }

    with open(os.path.join(CACHE_DIR, "ohlcv_zz500_5m.pkl"), "wb") as f:
        pickle.dump(frames, f)
    with open(os.path.join(CACHE_DIR, "meta_5m.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    print("\n" + json.dumps(meta, ensure_ascii=False, indent=2))
    tq.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
