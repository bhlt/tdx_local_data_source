# -*- coding: utf-8 -*-
"""
TdxQuant 环境检测脚本（只读，不下单、不改客户端数据）

用途
----
在装有通达信金融终端的机器上运行，确认后续策略与回测所需的 7 个前提：
  1. tqcenter 可导入、initialize 成功、客户端版本
  2. 中证500 / 全A 股票池可用
  3. 日线历史范围与字段结构（决定能回测多久）
  4. 5 分钟线是否可获取（本地模式需要 Level2 行情 + 盘后数据下载）
  5. 单次批量取数的速度（估算全池取数耗时）
  6. 个股属性字段（ST / 上市日期 / 板块类型）
  7. 涨跌停数据权限（get_zdt_data，需短线宝权限）

运行
----
    python 00_env_check.py
如果脚本不在 <通达信安装目录>/PYPlugins/user 下，请先设置环境变量：
    set TDX_PYPLUGINS=D:\\new_tdx64\\PYPlugins\\user

输出
----
控制台摘要 + reports/env_check_<时间戳>.txt 完整报告
"""

from __future__ import annotations

import os
import sys
import time
import glob
import traceback
from datetime import datetime

import pandas as pd

# ============================ 可调参数 ============================
# 5 分钟线是否取全量（True 会较慢，首次建议 False，先看 100 天左右是否可用）
FIVE_MIN_FULL = False
FIVE_MIN_COUNT = 4800          # FIVE_MIN_FULL=False 时取多少根 5m K 线（约 100 个交易日）
DAILY_COUNT = -1               # 日线取全量
BENCH_BATCH = 50               # 性能测试：取多少只股票的 1 年日线
# =================================================================

TQ_PYPLUGINS_CANDIDATES = [
    r"C:\new_tdx64\PYPlugins\user",
    r"C:\new_tdx\PYPlugins\user",
    r"C:\zd_zsone\PYPlugins\user",
    r"D:\new_tdx64\PYPlugins\user",
    r"D:\new_tdx\PYPlugins\user",
    r"D:\tdx\new_tdx64\PYPlugins\user",
    r"D:\stock\new_tdx64\PYPlugins\user",
]

_report_lines: list[str] = []


def out(msg: str = "") -> None:
    print(msg)
    _report_lines.append(msg)


def section(title: str) -> None:
    out("")
    out("=" * 68)
    out(f"## {title}")
    out("=" * 68)


def ok(msg: str) -> None:
    out(f"[OK]   {msg}")


def warn(msg: str) -> None:
    out(f"[WARN] {msg}")


def fail(msg: str) -> None:
    out(f"[FAIL] {msg}")


def fmt_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


def normalize_frame(df):
    """统一成 index=日期、columns=证券（不同 tqcenter 版本返回方向不一致）"""
    if df is None or getattr(df, "empty", True):
        return df
    if not isinstance(df.index, pd.DatetimeIndex):
        try:
            df = df.T
        except Exception:  # noqa: BLE001
            return df
    df.index = pd.to_datetime(df.index)
    return df.sort_index()


def resolve_tqcenter() -> str | None:
    """返回可用的 PYPlugins/user 目录，找不到返回 None"""
    env_path = os.environ.get("TDX_PYPLUGINS")
    candidates = ([env_path] if env_path else []) + TQ_PYPLUGINS_CANDIDATES

    # 脚本本身可能就放在 PYPlugins/user 下
    here = os.path.dirname(os.path.abspath(__file__))
    if os.path.exists(os.path.join(here, "tqcenter.py")):
        return here

    for p in candidates:
        if p and os.path.exists(os.path.join(p, "tqcenter.py")):
            return p

    # 最后在常见盘符做一次浅层搜索（最多两层的 *_tdx* 目录）
    for drive in ["C:\\", "D:\\", "E:\\"]:
        if not os.path.exists(drive):
            continue
        pattern = os.path.join(drive, "*", "PYPlugins", "user", "tqcenter.py")
        hits = glob.glob(pattern)
        if hits:
            return os.path.dirname(hits[0])
    return None


def main() -> int:
    started = datetime.now()
    summary: list[tuple[str, str]] = []   # (检查项, PASS/WARN/FAIL)

    section("0. 运行环境")
    out(f"时间          : {started:%Y-%m-%d %H:%M:%S}")
    out(f"Python        : {sys.version.split()[0]}")
    out(f"解释器        : {sys.executable}")
    out(f"工作目录      : {os.getcwd()}")

    try:
        import pandas as pd
        import numpy as np
        out(f"pandas        : {pd.__version__}")
        out(f"numpy         : {np.__version__}")
    except Exception as exc:  # noqa: BLE001
        fail(f"pandas/numpy 导入失败：{exc}")
        return 1

    # ---------------- 1. tqcenter ----------------
    section("1. tqcenter 导入与初始化")
    pyplugins = resolve_tqcenter()
    if pyplugins is None:
        fail("未找到 tqcenter.py，请设置环境变量 TDX_PYPLUGINS 指向 <安装目录>/PYPlugins/user")
        summary.append(("tqcenter 定位", "FAIL"))
        return 1

    ok(f"PYPlugins/user = {pyplugins}")
    if pyplugins not in sys.path:
        sys.path.insert(0, pyplugins)

    try:
        from tqcenter import tq
    except Exception as exc:  # noqa: BLE001
        fail(f"导入 tqcenter 失败：{exc}")
        out(traceback.format_exc())
        summary.append(("tqcenter 导入", "FAIL"))
        return 1
    ok(f"tqcenter 导入成功：{getattr(tq, '__module__', 'tqcenter')}")
    summary.append(("tqcenter 导入", "PASS"))

    try:
        tq.initialize(__file__)
        ok("tq.initialize() 成功（客户端已连接）")
        summary.append(("initialize", "PASS"))
    except Exception as exc:  # noqa: BLE001
        fail(f"initialize 失败：{exc}")
        out("提示：请确认通达信金融终端已启动并登录，且版本支持 TQ 策略")
        summary.append(("initialize", "FAIL"))
        return 1

    try:
        ver = tq.get_version()
        out(f"客户端版本    : {ver}")
    except Exception as exc:  # noqa: BLE001
        warn(f"get_version 不可用：{exc}")

    # ---------------- 2. 股票池 ----------------
    section("2. 股票池")
    zz500, all_a = [], []
    try:
        zz500 = tq.get_stock_list("24") or []
        ok(f"中证500 成分股：{len(zz500)} 只，样例 {zz500[:5]}")
        summary.append(("中证500 股票池", "PASS" if len(zz500) > 400 else "WARN"))
    except Exception as exc:  # noqa: BLE001
        fail(f"get_stock_list('24') 失败：{exc}")
        summary.append(("中证500 股票池", "FAIL"))

    try:
        all_a = tq.get_stock_list("5") or []
        ok(f"全部 A 股     ：{len(all_a)} 只")
    except Exception as exc:  # noqa: BLE001
        warn(f"get_stock_list('5') 失败：{exc}")

    if not zz500:
        fail("股票池为空，后续检查跳过")
        return 1

    stock = zz500[0]
    out(f"测试标的      : {stock}")

    # ---------------- 3. 日线 ----------------
    section("3. 日线数据（get_market_data, period='1d'）")
    daily_bars = 0
    daily_start = daily_end = ""
    try:
        t0 = time.perf_counter()
        dd = tq.get_market_data(
            field_list=[],
            stock_list=[stock],
            start_time="",
            end_time="",
            count=DAILY_COUNT,
            dividend_type="back",   # 回测用后复权：不含未来信息
            period="1d",
            fill_data=True,
        )
        cost = time.perf_counter() - t0
        fields = list(dd.keys())
        close = normalize_frame(dd.get("Close"))
        if close is None or close.empty:
            fail("日线返回为空")
            summary.append(("日线数据", "FAIL"))
        else:
            daily_bars = len(close)
            daily_start = f"{close.index[0]:%Y-%m-%d}"
            daily_end = f"{close.index[-1]:%Y-%m-%d}"
            ok(f"字段          : {fields}")
            ok(f"K 线数量      : {daily_bars} 根（{daily_start} ~ {daily_end}）")
            ok(f"单只耗时      : {cost * 1000:.0f} ms")
            out(f"末行收盘价    : {close.iloc[-1].head(3).to_dict()}")
            summary.append(("日线数据", "PASS"))
    except Exception as exc:  # noqa: BLE001
        fail(f"日线取数失败：{exc}")
        out(traceback.format_exc())
        summary.append(("日线数据", "FAIL"))

    # ---------------- 4. 5 分钟线 ----------------
    section("4. 5 分钟线（本地模式需 Level2 + 盘后数据下载）")
    five_bars = 0
    five_start = five_end = ""
    try:
        t0 = time.perf_counter()
        dm = tq.get_market_data(
            field_list=[],
            stock_list=[stock],
            start_time="",
            end_time="",
            count=(-1 if FIVE_MIN_FULL else FIVE_MIN_COUNT),
            dividend_type="back",
            period="5m",
            fill_data=True,
        )
        cost = time.perf_counter() - t0
        close5 = normalize_frame(dm.get("Close")) if isinstance(dm, dict) else None
        if close5 is None or close5.empty:
            warn("5 分钟线返回为空 —— 本地未下载分钟数据，或缺少 Level2 权限")
            summary.append(("5分钟线", "WARN"))
        else:
            five_bars = len(close5)
            five_start = f"{close5.index[0]:%Y-%m-%d %H:%M}"
            five_end = f"{close5.index[-1]:%Y-%m-%d %H:%M}"
            ok(f"字段          : {list(dm.keys())}")
            ok(f"K 线数量      : {five_bars} 根（{five_start} ~ {five_end}）")
            ok(f"单只耗时      : {cost * 1000:.0f} ms")
            summary.append(("5分钟线", "PASS"))
    except Exception as exc:  # noqa: BLE001
        warn(f"5 分钟线取数失败：{exc}")
        out("提示：本地 tqcenter 模式获取分钟线需要 Level2 行情权限")
        summary.append(("5分钟线", "WARN"))

    # ---------------- 5. 批量性能 ----------------
    section("5. 批量取数性能（估算全池耗时）")
    if daily_bars > 0:
        batch = zz500[:BENCH_BATCH]
        try:
            t0 = time.perf_counter()
            db = tq.get_market_data(
                field_list=["Open", "High", "Low", "Close", "Volume", "Amount"],
                stock_list=batch,
                start_time="",
                end_time="",
                count=250,            # 约 1 年日线
                dividend_type="back",
                period="1d",
                fill_data=True,
            )
            cost = time.perf_counter() - t0
            cb = db["Close"]
            rows = cb.shape[0] * cb.shape[1]
            per_1000 = cost / max(len(batch), 1) * 1000
            ok(f"{len(batch)} 只 × 250 日 = {rows:,} 条，耗时 {cost:.2f}s")
            ok(f"折算每 1000 只股票/年：约 {per_1000:.1f}s")
            out(f"中证500 单年日线预计：约 {per_1000 * 0.5:.1f}s（不含客户端刷新开销）")
            summary.append(("批量取数性能", "PASS"))
        except Exception as exc:  # noqa: BLE001
            warn(f"批量取数失败：{exc}")
            summary.append(("批量取数性能", "WARN"))

        # 5 分钟线的数据量估算
        section("6. 5 分钟线数据量估算（用于决定回测区间）")
        days_per_year = 242
        bars_per_day = 48
        per_stock_year = days_per_year * bars_per_day
        total_500_1y = per_stock_year * 500
        out(f"每只股票每年 5m K 线 : {per_stock_year:,} 根")
        out(f"中证500 × 1 年      : {total_500_1y:,} 条 ≈ {total_500_1y / 240000:.0f} 批（每批上限 24 万条）")
        out(f"中证500 × 5 年      : {total_500_1y * 5:,} 条 ≈ {total_500_1y * 5 / 240000:.0f} 批")
        out(f"内存估算（float64） : 每年约 {fmt_bytes(total_500_1y * 6 * 8)}")
        out("建议：5m 回测先做 1~2 年，并落盘 parquet；全区间用日线做长周期验证")

    # ---------------- 7. 个股属性 ----------------
    section("7. 个股属性（ST / 上市日期 / 板块类型）")
    try:
        info = tq.get_stock_info(stock_code=stock, field_list=[])
        keys = ["Name", "IsSTGP", "IsQuitGP", "J_start", "HSStockKind",
                "Unit", "MinPrice", "ActiveCapital", "BelongHS300"]
        got = {k: info.get(k) for k in keys if k in info}
        ok(f"关键字段：{got}")
        summary.append(("个股属性", "PASS"))
    except Exception as exc:  # noqa: BLE001
        warn(f"get_stock_info 失败：{exc}")
        summary.append(("个股属性", "WARN"))

    # ---------------- 8. 涨跌停权限 ----------------
    section("8. 涨跌停数据权限（get_zdt_data，需短线宝）")
    try:
        zdt = tq.get_zdt_data(stock_list=[stock])
        if zdt:
            ok(f"返回样例：{list(zdt.items())[:1]}")
            summary.append(("涨跌停权限", "PASS"))
        else:
            warn("返回为空：首次调用需客户端缓存，或未开通短线宝权限")
            summary.append(("涨跌停权限", "WARN"))
    except Exception as exc:  # noqa: BLE001
        warn(f"get_zdt_data 不可用：{exc}")
        summary.append(("涨跌停权限", "WARN"))

    # ---------------- 汇总 ----------------
    section("9. 检查汇总")
    width = max(len(k) for k, _ in summary) + 2
    for name, status in summary:
        out(f"{name.ljust(width)} : {status}")

    out("")
    out(f"日线区间      : {daily_start} ~ {daily_end}（{daily_bars} 根）")
    out(f"5m   区间     : {five_start} ~ {five_end}（{five_bars} 根）")

    if five_bars == 0:
        out("")
        out("结论：5 分钟线不可用 → 回测改用日线（策略信号仍可用日线，执行按次日开盘）。")
    elif daily_start and daily_start > "20210101":
        out("")
        out(f"结论：日线最早只到 {daily_start}，回测区间需相应前移起点或先在客户端补充盘后数据。")
    else:
        out("")
        out("结论：数据前提满足，可以进入策略与回测实现。")

    # 落盘报告
    try:
        os.makedirs("reports", exist_ok=True)
        path = os.path.join("reports", f"env_check_{started:%Y%m%d_%H%M%S}.txt")
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(_report_lines) + "\n")
        out("")
        out(f"完整报告已保存：{path}")
    except Exception as exc:  # noqa: BLE001
        warn(f"报告落盘失败：{exc}")

    try:
        tq.close()
    except Exception:  # noqa: BLE001
        pass

    return 0


if __name__ == "__main__":
    sys.exit(main())
