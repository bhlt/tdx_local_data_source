# -*- coding: utf-8 -*-
"""
5 分钟线执行研究：盘中止损 vs 收盘止损

方法（避免复权基准问题）：
    1. 取买入日第一根 5m K 线的开盘价作为「盘中基准 ref」
    2. ratio = 日线成交价 / ref，把 5m 价格换算到与成交价同一标尺
    3. 阈值 = 成交价 × 0.92，任一根 5m 收盘跌破即在下一根开盘卖出（含滑点）
    4. T+1：只统计买入日之后的 5m K 线
    5. 与日线口径（收盘价触发、次日开盘卖）比较实现亏损

输入：
    reports/trades_demo.csv
    data/cache/ohlcv_zz500_5m.pkl
输出：
    reports/intraday_stop_study.csv
    reports/intraday_stop_stats.json
"""
from __future__ import annotations

import json
import os
import pickle
import sys

import pandas as pd

SLIP = 0.001
STOP = -0.08
WINDOW_START = pd.Timestamp("2026-08-11")
WINDOW_END = pd.Timestamp("2026-11-19")


def main() -> int:
    with open(os.path.join("data", "cache", "ohlcv_zz500_5m.pkl"), "rb") as f:
        fr = pickle.load(f)
    close5, open5 = fr["Close"], fr["Open"]

    tr = pd.read_csv(os.path.join("reports", "trades_demo.csv"), parse_dates=["date"]).sort_values("date")

    pairs = []
    entry: dict[str, dict] = {}
    for _, t in tr.iterrows():
        code, d = t["code"], t["date"]
        if t["side"] == "BUY":
            entry[code] = {"date": d, "px": float(t["price"])}
        elif code in entry:
            e = entry.pop(code)
            pairs.append({
                "code": code, "entry_date": e["date"], "entry_px": e["px"],
                "exit_date": d, "exit_px": float(t["price"]),
                "daily_pct": float(t["pct"]), "reason": t["reason"],
            })

    pairs = [p for p in pairs
             if p["entry_date"] >= WINDOW_START and p["exit_date"] <= WINDOW_END
             and p["code"] in close5.columns]
    print(f"重叠窗口内配对交易：{len(pairs)} 笔")

    rows, skipped = [], 0
    for p in pairs:
        code = p["code"]
        d0 = p["entry_date"].normalize()
        c, o = close5[code], open5[code]

        day_bars = (c.index.normalize() == d0)
        if not day_bars.any():
            skipped += 1
            continue
        ref = float(o[day_bars].iloc[0])
        if not ref or pd.isna(ref):
            skipped += 1
            continue
        ratio = p["entry_px"] / ref
        if not (0.05 < ratio < 20):
            print(f"WARN {code} 比例异常 ratio={ratio:.3f}，跳过")
            skipped += 1
            continue

        # T+1：买入日之后的 K 线
        mask = (c.index.normalize() > d0) & (c.index.normalize() <= p["exit_date"].normalize())
        cw, ow = c[mask], o[mask]
        threshold = p["entry_px"] * (1 + STOP)

        m5_px, hit_time = None, None
        if len(cw):
            scaled_close = cw * ratio
            hit = scaled_close[scaled_close <= threshold]
            if len(hit):
                t_hit = hit.index[0]
                pos = cw.index.get_loc(t_hit)
                if pos + 1 < len(cw):
                    m5_px = float(ow.iloc[pos + 1]) * ratio * (1 - SLIP)
                    hit_time = cw.index[pos + 1]
                else:
                    m5_px = float(cw.iloc[pos]) * ratio * (1 - SLIP)
                    hit_time = t_hit

        if m5_px is None:
            m5_px, m5_pct, hit_time = p["exit_px"], p["daily_pct"], p["exit_date"]
        else:
            m5_pct = m5_px / p["entry_px"] - 1

        rows.append({
            **p,
            "ratio": round(ratio, 4),
            "m5_exit_time": hit_time,
            "m5_exit_px": round(m5_px, 4),
            "m5_pct": round(m5_pct, 4),
            "delta_pct": round(m5_pct - p["daily_pct"], 4),
            "earlier": bool(pd.Timestamp(hit_time) < p["exit_date"]),
        })

    df = pd.DataFrame(rows)
    df.to_csv(os.path.join("reports", "intraday_stop_study.csv"), index=False, encoding="utf-8-sig")

    stopped = df[df["reason"] == "stop_loss"] if len(df) else df
    stats = {
        "pairs": int(len(df)),
        "skipped": skipped,
        "stop_loss_pairs": int(len(stopped)),
        "intraday_triggered_earlier": int(df["earlier"].sum()) if len(df) else 0,
        "improved": int((df["delta_pct"] > 0.0001).sum()) if len(df) else 0,
        "worsened": int((df["delta_pct"] < -0.0001).sum()) if len(df) else 0,
        "unchanged": int((df["delta_pct"].abs() <= 0.0001).sum()) if len(df) else 0,
        "avg_daily_pct": round(float(df["daily_pct"].mean()), 4) if len(df) else None,
        "avg_m5_pct": round(float(df["m5_pct"].mean()), 4) if len(df) else None,
        "avg_delta_pct": round(float(df["delta_pct"].mean()), 4) if len(df) else None,
        "worst_daily_pct": round(float(df["daily_pct"].min()), 4) if len(df) else None,
        "worst_m5_pct": round(float(df["m5_pct"].min()), 4) if len(df) else None,
        "stop_only_avg_daily": round(float(stopped["daily_pct"].mean()), 4) if len(stopped) else None,
        "stop_only_avg_m5": round(float(stopped["m5_pct"].mean()), 4) if len(stopped) else None,
        "stop_only_avg_delta": round(float(stopped["delta_pct"].mean()), 4) if len(stopped) else None,
        "ratio_min": round(float(df["ratio"].min()), 3) if len(df) else None,
        "ratio_max": round(float(df["ratio"].max()), 3) if len(df) else None,
    }
    with open(os.path.join("reports", "intraday_stop_stats.json"), "w", encoding="utf-8") as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)

    print(json.dumps(stats, ensure_ascii=False, indent=2))
    if len(df):
        print("\n差异最大的 8 笔：")
        show = df.reindex(df["delta_pct"].abs().sort_values(ascending=False).index).head(8)
        print(show[["code", "entry_date", "exit_date", "daily_pct", "m5_pct",
                    "delta_pct", "reason", "m5_exit_time"]].to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
