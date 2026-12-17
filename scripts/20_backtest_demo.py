# -*- coding: utf-8 -*-
"""
端到端回测原型（验证可行性用，非最终策略）

策略骨架：中证500 / 最多 5 只 / 单票 8% 止损
    选股：20 日新高 + 均线多头 + 放量 + 流动性达标，按 20 日动量排序取前 N
    买点：T 日收盘出信号，T+1 开盘买入（含滑点）
    卖点：跌破 MA20 / 触发 -8% 止损 / 持有满 20 个交易日

真实约束：
    T+1（当日买入次日才可卖）、100 股整手、涨跌停不可成交、停牌（成交量=0）不可成交、
    佣金万 3（最低 5 元）、卖出印花税 0.05%、过户费万 0.1（双边）、单边滑点 0.1%

用法：
    python scripts/20_backtest_demo.py
输出：
    reports/equity_demo.csv   每日净值
    reports/trades_demo.csv   成交明细
    reports/stats_demo.json   绩效指标
"""
from __future__ import annotations

import json
import math
import os
import pickle
import sys

import numpy as np
import pandas as pd

CACHE_DIR = os.path.join("data", "cache")
REPORT_DIR = "reports"

# ==================== 策略 / 账户参数 ====================
START_DATE = "2022-01-01"      # 预留 2021-08 起的 5 个月做指标预热
END_DATE = ""                  # 空 = 数据最后一天
MAX_POS = 5
STOP_LOSS = -0.08
MAX_HOLD_DAYS = 20
BREAKOUT_N = 20
VOL_MULT = 1.5
MIN_AMOUNT_WAN = 5000.0        # 20 日均成交额下限（万元）
MIN_PRICE = 3.0
MIN_LISTED_DAYS = 250
INIT_CASH = 1_000_000.0

COMMISSION = 0.0003
MIN_COMMISSION = 5.0
STAMP_TAX = 0.0005             # 仅卖出
TRANSFER_FEE = 0.00001         # 双边
SLIPPAGE = 0.001

LIMIT_RATE = {"2": 0.30, "3": 0.20, "4": 0.20}   # 北证 / 创业板 / 科创板
# =========================================================


def load_cache():
    with open(os.path.join(CACHE_DIR, "ohlcv_zz500.pkl"), "rb") as f:
        frames = pickle.load(f)
    with open(os.path.join(CACHE_DIR, "info_zz500.pkl"), "rb") as f:
        info = pickle.load(f)
    with open(os.path.join(CACHE_DIR, "benchmark.pkl"), "rb") as f:
        bench = pickle.load(f)
    with open(os.path.join(CACHE_DIR, "meta.json"), "r", encoding="utf-8") as f:
        meta = json.load(f)
    return frames, info, bench, meta


def build_features(frames, info):
    close = frames["Close"].astype(float)
    open_ = frames["Open"].astype(float)
    high = frames["High"].astype(float)
    low = frames["Low"].astype(float)
    volume = frames["Volume"].astype(float)
    amount = frames["Amount"].astype(float)

    ma20 = close.rolling(20).mean()
    ma60 = close.rolling(60).mean()
    prev_high20 = high.rolling(BREAKOUT_N).max().shift(1)
    vol_ma20 = volume.rolling(20).mean().shift(1)
    amt_ma20 = amount.rolling(20).mean()
    mom20 = close / close.shift(20) - 1.0
    listed_days = close.notna().cumsum()

    return {
        "close": close, "open": open_, "high": high, "low": low,
        "volume": volume, "amount": amount,
        "ma20": ma20, "ma60": ma60, "prev_high20": prev_high20,
        "vol_ma20": vol_ma20, "amt_ma20": amt_ma20, "mom20": mom20,
        "listed_days": listed_days,
    }


def calc_fees(amount_value: float, side: str) -> float:
    fee = max(amount_value * COMMISSION, MIN_COMMISSION)
    fee += amount_value * TRANSFER_FEE
    if side == "SELL":
        fee += amount_value * STAMP_TAX
    return fee


def main() -> int:
    os.makedirs(REPORT_DIR, exist_ok=True)
    frames, info, bench, meta = load_cache()
    f = build_features(frames, info)

    close, open_, high, low = f["close"], f["open"], f["high"], f["low"]
    volume, amount = f["volume"], f["amount"]
    ma20, ma60 = f["ma20"], f["ma60"]
    prev_high20, vol_ma20 = f["prev_high20"], f["vol_ma20"]
    amt_ma20, mom20, listed_days = f["amt_ma20"], f["mom20"], f["listed_days"]

    dates = close.index
    start_i = int(dates.searchsorted(pd.Timestamp(START_DATE)))
    end_i = len(dates) - 1 if not END_DATE else int(dates.searchsorted(pd.Timestamp(END_DATE), side="right")) - 1

    st_set = set(info.index[info["is_st"]])
    kind = info["kind"].to_dict()

    cash = INIT_CASH
    positions: dict[str, dict] = {}      # code -> {shares, entry_px, entry_i, entry_fill}
    pending: dict[str, dict] = {}        # code -> {side, reason}
    equity_rows, trade_rows = [], []
    blocked = {"buy_limit": 0, "sell_limit": 0, "no_volume": 0, "no_cash": 0, "no_lot": 0, "full": 0}

    for i in range(start_i, end_i + 1):
        d = dates[i]
        pre_close = close.iloc[i - 1] if i > 0 else close.iloc[i]

        # ---------- 1. 开盘执行昨日挂单 ----------
        for code, order in list(pending.items()):
            px_open = open_.at[d, code]
            if pd.isna(px_open) or px_open <= 0:
                blocked["no_volume"] += 1
                continue
            if volume.at[d, code] <= 0:
                blocked["no_volume"] += 1
                continue

            rate = LIMIT_RATE.get(str(kind.get(code, "")), 0.10)
            lim_up = pre_close.get(code) * (1 + rate) * 0.999
            lim_dn = pre_close.get(code) * (1 - rate) * 1.001

            if order["side"] == "BUY":
                if len(positions) >= MAX_POS:      # 卖单被拦截时可能已满仓
                    blocked["full"] += 1
                    continue
                if px_open >= lim_up:
                    blocked["buy_limit"] += 1
                    continue
                fill = px_open * (1 + SLIPPAGE)
                budget = min(cash, (cash + sum(p["shares"] * close.at[d, c] for c, p in positions.items())) / MAX_POS)
                lot = int(info["unit"].get(code, 100) or 100)
                shares = int(budget / (fill * lot)) * lot
                if shares <= 0:
                    blocked["no_lot"] += 1
                    continue
                gross = shares * fill
                fee = calc_fees(gross, "BUY")
                if gross + fee > cash:
                    shares = int((cash - fee) / (fill * lot)) * lot
                    gross = shares * fill
                    fee = calc_fees(gross, "BUY") if shares > 0 else 0
                if shares <= 0 or gross + fee > cash:
                    blocked["no_cash"] += 1
                    continue
                cash -= gross + fee
                positions[code] = {"shares": shares, "entry_px": fill, "entry_i": i, "entry_side": "BUY"}
                trade_rows.append({"code": code, "side": "BUY", "date": d, "price": round(fill, 6),
                                   "shares": shares, "amount": round(gross, 2), "fee": round(fee, 2),
                                   "reason": order["reason"]})
            else:
                if code not in positions:
                    continue
                pos = positions[code]
                if i == pos["entry_i"]:      # T+1
                    continue
                if px_open <= lim_dn:
                    blocked["sell_limit"] += 1
                    continue
                fill = px_open * (1 - SLIPPAGE)
                shares = pos["shares"]
                gross = shares * fill
                fee = calc_fees(gross, "SELL")
                cash += gross - fee
                pnl = gross - fee - pos["shares"] * pos["entry_px"]
                trade_rows.append({"code": code, "side": "SELL", "date": d, "price": round(fill, 6),
                                   "shares": shares, "amount": round(gross, 2), "fee": round(fee, 2),
                                   "pnl": round(pnl, 2),
                                   "pct": round(fill / pos["entry_px"] - 1, 4),
                                   "days": i - pos["entry_i"],
                                   "reason": order["reason"]})
                del positions[code]
        pending = {}

        # ---------- 2. 收盘估值 ----------
        mv = sum(p["shares"] * close.at[d, c] for c, p in positions.items() if not pd.isna(close.at[d, c]))
        equity = cash + mv
        equity_rows.append({"date": d, "equity": equity, "cash": cash, "positions": len(positions)})

        if i >= end_i:
            continue

        # ---------- 3. 收盘生成 T+1 挂单 ----------
        # 3.1 卖出信号
        for code, pos in positions.items():
            c = close.at[d, code]
            if pd.isna(c):
                continue
            if c <= pos["entry_px"] * (1 + STOP_LOSS):
                pending[code] = {"side": "SELL", "reason": "stop_loss"}
            elif not pd.isna(ma20.at[d, code]) and c < ma20.at[d, code]:
                pending[code] = {"side": "SELL", "reason": "below_ma20"}
            elif i - pos["entry_i"] >= MAX_HOLD_DAYS:
                pending[code] = {"side": "SELL", "reason": "max_hold"}

        # 3.2 买入信号
        slots = MAX_POS - (len(positions) - sum(1 for o in pending.values() if o["side"] == "SELL"))
        if slots > 0:
            cand = (close.loc[d] > ma20.loc[d]) & (ma20.loc[d] > ma60.loc[d]) \
                   & (close.loc[d] >= prev_high20.loc[d]) \
                   & (volume.loc[d] >= VOL_MULT * vol_ma20.loc[d]) \
                   & (amt_ma20.loc[d] >= MIN_AMOUNT_WAN) \
                   & (close.loc[d] >= MIN_PRICE) \
                   & (listed_days.loc[d] >= MIN_LISTED_DAYS) \
                   & (volume.loc[d] > 0)
            cand = cand.fillna(False)
            if st_set:
                cand = cand.loc[~cand.index.isin(st_set)]
            if positions:
                cand = cand.loc[~cand.index.isin(positions)]
            picked = (mom20.loc[d].reindex(cand[cand].index)
                      .dropna().sort_values(ascending=False).head(slots))
            for code in picked.index:
                pending[code] = {"side": "BUY", "reason": "breakout_momentum"}

    # ---------- 绩效统计 ----------
    eq = pd.DataFrame(equity_rows).set_index("date")["equity"]
    rets = eq.pct_change().dropna()
    n = len(eq)
    total = eq.iloc[-1] / INIT_CASH - 1
    annual = (1 + total) ** (252 / max(n, 1)) - 1
    vol = rets.std() * math.sqrt(252)
    sharpe = (rets.mean() * 252 - 0.02) / vol if vol > 0 else 0.0
    dd = eq / eq.cummax() - 1
    max_dd = dd.min()
    calmar = annual / abs(max_dd) if max_dd < 0 else 0.0

    tr = pd.DataFrame(trade_rows)
    sells = tr[tr["side"] == "SELL"] if not tr.empty else pd.DataFrame()
    wins = sells[sells["pnl"] > 0] if not sells.empty else pd.DataFrame()
    losses = sells[sells["pnl"] <= 0] if not sells.empty else pd.DataFrame()
    win_rate = len(wins) / len(sells) if len(sells) else 0.0
    profit_factor = wins["pnl"].sum() / abs(losses["pnl"].sum()) if len(losses) and losses["pnl"].sum() != 0 else float("inf")
    avg_days = sells["days"].mean() if len(sells) else 0.0

    b = bench["000905.SH"].reindex(eq.index).ffill()
    bench_total = b.iloc[-1] / b.iloc[0] - 1 if len(b.dropna()) > 1 else float("nan")
    bench_annual = (1 + bench_total) ** (252 / max(len(b.dropna()), 1)) - 1 if bench_total == bench_total else float("nan")

    yearly = eq.resample("YE").last().pct_change()
    yearly.iloc[0] = eq.resample("YE").last().iloc[0] / INIT_CASH - 1

    stats = {
        "period": f"{eq.index[0]:%Y-%m-%d} ~ {eq.index[-1]:%Y-%m-%d}",
        "trading_days": n,
        "initial_cash": INIT_CASH,
        "final_equity": round(float(eq.iloc[-1]), 2),
        "total_return": round(float(total), 4),
        "annual_return": round(float(annual), 4),
        "volatility": round(float(vol), 4),
        "sharpe": round(float(sharpe), 3),
        "max_drawdown": round(float(max_dd), 4),
        "calmar": round(float(calmar), 3),
        "trades": int(len(tr)),
        "closed_trades": int(len(sells)),
        "win_rate": round(float(win_rate), 4),
        "profit_factor": round(float(profit_factor), 3) if profit_factor != float("inf") else None,
        "avg_hold_days": round(float(avg_days), 1),
        "benchmark_000905_return": round(float(bench_total), 4),
        "benchmark_000905_annual": round(float(bench_annual), 4),
        "excess_annual": round(float(annual - bench_annual), 4),
        "blocked": blocked,
    }

    eq.to_csv(os.path.join(REPORT_DIR, "equity_demo.csv"), encoding="utf-8-sig")
    tr.to_csv(os.path.join(REPORT_DIR, "trades_demo.csv"), index=False, encoding="utf-8-sig")
    with open(os.path.join(REPORT_DIR, "stats_demo.json"), "w", encoding="utf-8") as fp:
        json.dump(stats, fp, ensure_ascii=False, indent=2)

    print("=" * 60)
    print("数据区间（缓存）:", meta["start"], "~", meta["end"], f"| {meta['stock_count']} 只")
    print("回测区间        :", stats["period"], f"| {n} 个交易日")
    print("=" * 60)
    for k, v in stats.items():
        if k in ("period", "trading_days"):
            continue
        print(f"{k:28s}: {v}")
    print("-" * 60)
    print("年度收益：")
    for idx, val in yearly.items():
        print(f"  {idx.year}: {val:+.2%}")
    print("-" * 60)
    if not tr.empty:
        print("前 3 笔成交（验证 T+1：信号日 < 成交日）：")
        print(tr.head(6).to_string(index=False))
    print("\n已保存：reports/equity_demo.csv, reports/trades_demo.csv, reports/stats_demo.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())


