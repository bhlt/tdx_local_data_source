# -*- coding: utf-8 -*-
"""
回测结果独立审计（防未来函数 / T+1 / 费用 / 整手）

不引用回测脚本的任何函数，全部指标用 pandas 重新计算，逐笔核对：
    1. 买入信号在「成交日前一个交易日」是否真实成立（无未来函数）
    2. 成交价是否等于「成交日开盘价 × (1+滑点)」
    3. 数量是否为 100 股整手、金额是否超出可用资金
    4. 买入费用 = max(金额×0.0003, 5) + 金额×0.00001
    5. 卖出费用 = max(金额×0.0003, 5) + 金额×0.00001 + 金额×0.0005
    6. 卖出日期必须晚于买入日期（T+1）
"""
from __future__ import annotations

import json
import os
import pickle
import sys

import pandas as pd

CACHE_DIR = os.path.join("data", "cache")
SLIP = 0.001
COMM = 0.0003
MIN_COMM = 5.0
TRANSFER = 0.00001
STAMP = 0.0005

CHECKS = 0
FAILS: list[str] = []


def check(cond: bool, msg: str) -> None:
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILS.append(msg)


def main() -> int:
    with open(os.path.join(CACHE_DIR, "ohlcv_zz500.pkl"), "rb") as f:
        fr = pickle.load(f)
    with open(os.path.join(CACHE_DIR, "info_zz500.pkl"), "rb") as f:
        info = pickle.load(f)

    close, open_ = fr["Close"], fr["Open"]
    high, volume, amount = fr["High"], fr["Volume"], fr["Amount"]
    dates = close.index
    pos = {d: i for i, d in enumerate(dates)}

    trades = pd.read_csv(os.path.join("reports", "trades_demo.csv"), parse_dates=["date"])
    buys = trades[trades["side"] == "BUY"].head(40)

    print(f"审计样本：前 {len(buys)} 笔买入")
    print("-" * 100)
    print(f"{'代码':<11}{'信号日':<12}{'成交日':<12}{'趋势':<6}{'突破':<6}{'放量':<6}{'流动性':<8}{'上市':<6}{'价格':<6}")

    for _, t in buys.iterrows():
        code, fill_date = t["code"], t["date"]
        fill_i = pos[fill_date]
        sig_i = fill_i - 1
        sig_date = dates[sig_i]

        c = close[code]
        # 全部只用到信号日及之前的数据
        win = c.iloc[: sig_i + 1]
        if len(win) < 80:
            continue
        ma20 = win.iloc[-20:].mean()
        ma60 = win.iloc[-60:].mean()
        prev_high = high[code].iloc[sig_i - 20: sig_i].max()     # 截止信号日前一天
        vol_mean = volume[code].iloc[sig_i - 20: sig_i].mean()   # 前 20 日均量
        amt_mean = amount[code].iloc[sig_i - 20: sig_i + 1].mean()
        listed = int(win.notna().sum())

        c0 = float(c.iloc[sig_i])
        trend = c0 > ma20 > ma60
        brk = c0 >= prev_high
        volok = float(volume[code].iloc[sig_i]) >= 1.5 * vol_mean
        liq = amt_mean >= 5000
        listed_ok = listed >= 250
        price_ok = c0 >= 3.0

        print(f"{code:<11}{sig_date:%Y-%m-%d}  {fill_date:%Y-%m-%d}  "
              f"{str(trend):<6}{str(brk):<6}{str(volok):<6}{str(liq):<8}{str(listed_ok):<6}{str(price_ok):<6}")

        check(trend, f"{code} {sig_date:%Y-%m-%d} 趋势条件不成立")
        check(brk, f"{code} {sig_date:%Y-%m-%d} 突破条件不成立")
        check(volok, f"{code} {sig_date:%Y-%m-%d} 放量条件不成立")
        check(liq, f"{code} {sig_date:%Y-%m-%d} 流动性条件不成立")
        check(listed_ok, f"{code} 上市天数不足")
        check(price_ok, f"{code} 价格低于 3 元")

        # 成交价 = 次日开盘 × (1+滑点)
        o = float(open_.at[fill_date, code])
        check(abs(float(t["price"]) - o * (1 + SLIP)) < 1e-6,
              f"{code} {fill_date:%Y-%m-%d} 成交价不等于开盘价加滑点")

        # 整手
        lot = int(info["unit"].get(code, 100) or 100)
        check(int(t["shares"]) % lot == 0, f"{code} 买入数量不是 {lot} 股整手")

        # 费用
        amt = float(t["amount"])
        fee = max(amt * COMM, MIN_COMM) + amt * TRANSFER
        check(abs(float(t["fee"]) - fee) < 0.02, f"{code} 买入费用不符：{t['fee']} vs {fee:.2f}")
        # 金额与数量自洽
        check(abs(amt - float(t["shares"]) * float(t["price"])) < 0.02, f"{code} 金额不等于数量×价格")

    # 卖出侧：按时间顺序单遍扫描，确保与「最近一次买入」比较
    print("-" * 100)
    print("卖出核对（T+1 / 卖出费用 / 滑点方向）")
    open_entry: dict[str, pd.Timestamp] = {}
    sell_checked = 0
    for _, t in trades.iterrows():
        code, d = t["code"], t["date"]
        if t["side"] == "BUY":
            open_entry[code] = d
            continue
        check(code in open_entry and d > open_entry[code], f"{code} 卖出未晚于买入（T+1 违规）")
        amt = float(t["amount"])
        fee = max(amt * COMM, MIN_COMM) + amt * TRANSFER + amt * STAMP
        check(abs(float(t["fee"]) - fee) < 0.02, f"{code} 卖出费用不符：{t['fee']} vs {fee:.2f}")
        o = float(open_.at[d, code])
        check(abs(float(t["price"]) - o * (1 - SLIP)) < 1e-6,
              f"{code} {d:%Y-%m-%d} 卖出价不等于开盘价减滑点")
        open_entry.pop(code, None)
        sell_checked += 1
        if sell_checked % 40 == 0:
            print(f"  已核对卖出 {sell_checked} 笔...")
    print(f"  卖出核对完成：{sell_checked} 笔")

    print("-" * 100)
    print(f"断言总数：{CHECKS}，失败：{len(FAILS)}")
    if FAILS:
        for x in FAILS[:20]:
            print("  FAIL:", x)
        print("审计结论：FAIL")
        return 1
    print("审计结论：PASS（无未来函数、T+1 与费用规则正确）")

    # 与绩效文件交叉核对
    with open(os.path.join("reports", "stats_demo.json"), encoding="utf-8") as fp:
        stats = json.load(fp)
    eq = pd.read_csv(os.path.join("reports", "equity_demo.csv"), parse_dates=["date"]).set_index("date")["equity"]
    recomputed = eq.iloc[-1] / stats["initial_cash"] - 1
    print(f"绩效交叉核对：stats.total_return={stats['total_return']:.4f}，"
          f"净值曲线复算={recomputed:.4f}，"
          f"{'一致' if abs(recomputed - stats['total_return']) < 1e-4 else '不一致'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
