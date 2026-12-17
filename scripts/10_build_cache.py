# -*- coding: utf-8 -*-
"""
拉取中证500历史数据并落盘缓存（只读，不下单）

输出（data/cache/）：
    ohlcv_zz500.pkl   dict[str, DataFrame]  Open/High/Low/Close/Volume/Amount（后复权，index=日期, columns=代码）
    info_zz500.pkl    DataFrame  个股属性（Name/IsSTGP/J_start/HSStockKind/Unit/ActiveCapital）
    benchmark.pkl     DataFrame  000905.SH 与 000300.SH 收盘（不复权）
    meta.json         拉取参数、区间、耗时、NaN 比例
"""
from __future__ import annotations

import json
import os
import pickle
import sys
import time
from datetime import datetime

TDX_USER = os.environ.get("TDX_PYPLUGINS", r"d:\program\new_tdx64\PYPlugins\user")
sys.path.insert(0, TDX_USER)

import pandas as pd  # noqa: E402
from tqcenter import tq  # noqa: E402

CACHE_DIR = os.path.join("data", "cache")
FIELDS = ["Open", "High", "Low", "Close", "Volume", "Amount"]
BENCHMARKS = ["000905.SH", "000300.SH"]


def main() -> int:
    os.makedirs(CACHE_DIR, exist_ok=True)
    tq.initialize(__file__)

    t_start = time.perf_counter()
    codes = tq.get_stock_list("24") or []
    print(f"中证500 成分股：{len(codes)} 只")

    print("拉取行情（后复权，全量）...")
    t0 = time.perf_counter()
    raw = tq.get_market_data(
        field_list=FIELDS,
        stock_list=codes,
        start_time="",
        end_time="",
        count=-1,
        dividend_type="back",
        period="1d",
        fill_data=True,
    )
    fetch_sec = time.perf_counter() - t0

    if not raw or raw.get("Close") is None or raw["Close"].empty:
        print("ERROR: 行情为空")
        return 1

    frames = {k: raw[k] for k in FIELDS if k in raw}
    close = frames["Close"]
    print(f"行情形状：{close.shape}（行=日期，列=股票）")
    print(f"区间：{close.index[0]:%Y-%m-%d} ~ {close.index[-1]:%Y-%m-%d}，耗时 {fetch_sec:.1f}s")

    print("拉取指数基准...")
    bench = {}
    for b in BENCHMARKS:
        d = tq.get_market_data(
            field_list=["Close"], stock_list=[b], start_time="", end_time="",
            count=-1, dividend_type="none", period="1d", fill_data=True,
        )
        bench[b] = d["Close"][b] if d.get("Close") is not None else pd.Series(dtype=float)
        print(f"  {b}: {len(bench[b])} 根")
    bench_df = pd.DataFrame(bench)

    print("拉取个股属性...")
    t0 = time.perf_counter()
    rows = []
    for c in codes:
        try:
            info = tq.get_stock_info(stock_code=c, field_list=[]) or {}
        except Exception:  # noqa: BLE001
            info = {}
        rows.append({
            "code": c,
            "name": info.get("Name", ""),
            "is_st": str(info.get("IsSTGP", "0")) == "1",
            "is_quit": str(info.get("IsQuitGP", "0")) == "1",
            "list_date": info.get("J_start", ""),
            "kind": info.get("HSStockKind", ""),
            "unit": int(info.get("Unit", "100") or 100),
            "float_shares_wan": float(info.get("ActiveCapital", "0") or 0),
        })
    info_df = pd.DataFrame(rows).set_index("code")
    info_sec = time.perf_counter() - t0
    print(f"属性：{info_df.shape}，ST={int(info_df['is_st'].sum())}，耗时 {info_sec:.1f}s")

    meta = {
        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "universe": "中证500 (get_stock_list('24'))",
        "stock_count": len(codes),
        "fields": FIELDS,
        "dividend_type": "back",
        "bars": int(close.shape[0]),
        "start": f"{close.index[0]:%Y-%m-%d}",
        "end": f"{close.index[-1]:%Y-%m-%d}",
        "nan_ratio": round(float(close.isna().mean().mean()), 4),
        "fetch_seconds": round(fetch_sec, 1),
        "info_seconds": round(info_sec, 1),
        "total_seconds": round(time.perf_counter() - t_start, 1),
        "st_count": int(info_df["is_st"].sum()),
    }

    with open(os.path.join(CACHE_DIR, "ohlcv_zz500.pkl"), "wb") as f:
        pickle.dump(frames, f)
    with open(os.path.join(CACHE_DIR, "info_zz500.pkl"), "wb") as f:
        pickle.dump(info_df, f)
    with open(os.path.join(CACHE_DIR, "benchmark.pkl"), "wb") as f:
        pickle.dump(bench_df, f)
    with open(os.path.join(CACHE_DIR, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

    print("\n缓存完成：")
    print(json.dumps(meta, ensure_ascii=False, indent=2))
    tq.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
