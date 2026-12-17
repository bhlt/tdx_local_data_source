# TdxQuant 策略工作区

基于通达信金融终端（TQ / tqcenter）的选股、买卖点与回测工程。

## 目录

```
docs/
  可行性分析.md     平台能力、两条回测路线、6 类偏差
  可行性验证.md     实测报告（数据、性能、回测、审计结论）
  tick-stock-panel同步方案.md  数据接入方案与契约
  部署记录.md       本次部署的路径、配置、验证与运维
  architecture.png / .svg / .mmd  数据网关架构图
scripts/
  00_env_check.py     环境检测（9 项，只读）
  10_build_cache.py   拉取中证500日线并缓存（约 2 分钟）
  15_build_cache_5m.py 拉取 5 分钟线并缓存（约 1 分钟，67 天）
  20_backtest_demo.py 端到端回测原型
  25_intraday_stop_study.py 盘中止损 vs 收盘止损对比
  30_audit.py         独立审计（720 条断言）
  40_bridge_server.py Windows 侧 HTTP/SSE 数据桥接（供 Linux 拉取）
  41_bridge_client.py Linux 侧自检客户端
  50_push_agent.py    Windows 侧主动推送代理（断线 spool 补发）
  51_receiver.py      Linux 侧接收站（幂等落 SQLite）
  52_push_panel.py    向 tick-stock-panel 推送全市场快照/五档/1m
  53_panel_gateway.py tick-stock-panel 数据网关（契约输出）
  54_check_panel_contract.py 面板契约自检
  55_test_panel_gateway.py 网关口径回归测试（asset_type / 成交额 / 别名）
  64_archive_minute.py 全市场分钟线落本地分区（parquet）
  65_upload_minute.py 本地分钟分区补传网关（gzip / 幂等 / 断点续传）
deploy/tick-stock-panel/data_sources_tdx_local.yaml 面板数据源配置
data/cache/           行情缓存（后复权）
reports/              检测报告、净值、成交明细、绩效
tasks/todo.md         任务清单与进度
```

## 快速开始

```powershell
# 1. 指向客户端自带的 tqcenter
set TDX_PYPLUGINS=d:\program\new_tdx64\PYPlugins\user

# 2. 确认环境（客户端需启动并登录）
python scripts\00_env_check.py

# 3. 拉数据（首次约 2 分钟，之后读缓存）
python scripts\10_build_cache.py

# 4. 回测 + 审计
python scripts\20_backtest_demo.py
python scripts\30_audit.py

# 5. 5 分钟执行研究（需客户端已下载分钟线）
python scripts\15_build_cache_5m.py
python scripts\25_intraday_stop_study.py
```

## 已确认的环境事实

| 项目 | 值 |
|---|---|
| 客户端 | 通达信金融终端 `d:\program\new_tdx64` |
| tqcenter | 1.1.0（文档为 1.3.3，部分接口不存在） |
| 日线区间 | 2021-08-02 ~ 2026-11-19，1284 个交易日 |
| 中证500 / 全A | 500 / 5584 只 |
| 5 分钟线 | **可用**：3216 根，2026-08-11 ~ 11-19，**67 个交易日** |
| 涨跌停官方数据 | 无（`get_zdt_data` 返回全 0） |

## 注意

- **`back`（后复权）价格依赖查询窗口起点**：同一日期全量查是 472.13、从 2026 查是 121.51、从 8 月查是 86.52。单次全量拉取自洽，但**跨周期/增量更新必须归一化**（详见 `docs/可行性验证.md` §2.4）。
- 5 分钟线只有最近 67 个交易日，适合做执行层验证，不适合长周期选股回测。
- 中证500 为**当前成分**，含 61 只回测起点未上市的股票，存在生存者偏差，结论只作相对比较。
- 不使用 `tq.price_df`：其实现含 `bfill()`，会用未来值填充。

## 为 Linux 设备供数

Windows 侧起桥接服务，Linux 通过 SSH 隧道访问：

```powershell
set TDX_PYPLUGINS=d:\program\new_tdx64\PYPlugins\user
set BRIDGE_TOKEN=<密钥>
python scripts\40_bridge_server.py
```

```bash
ssh -N -L 18080:127.0.0.1:18080 user@windows-host
export BRIDGE_URL=http://127.0.0.1:18080 BRIDGE_TOKEN=<密钥>
python 41_bridge_client.py
```

- 全池报价 `/pricevol`：500 只 **58.8ms**
- 单只快照 `/snapshot`：**8.9ms**
- 实时推送 `/stream`（SSE）
- **逐笔 tick 本地不提供**，需改用 `tdxaidata`

详见 `docs/数据桥接方案.md`。

### 推送模式（不消耗 tdxaidata 积分）

Windows 主动 push，Linux 只负责接收：

```powershell
# Windows
set TDX_PYPLUGINS=d:\program\new_tdx64\PYPlugins\user
set RELAY_TOKEN=<密钥>
python scripts\50_push_agent.py --receiver http://<linux-ip>:18081 --market 24 --interval 3
```

```bash
# Linux
export RELAY_TOKEN=<密钥>
python 51_receiver.py --host 0.0.0.0 --port 18081
```

- 500 只报价 gzip 后 **1.5 KB/批**，3 秒一批约 **7 MB/天**（只推变化约 1.3 MB/天）
- 断线自动落 spool，恢复后补发；`batch_id` 幂等去重
- **逐笔 tick 本地仍不提供**，tick 维度仍需 tdxaidata 或 L2

## 为 tick-stock-panel 供数

Windows 采集 + Linux 网关 + 面板 YAML，**不改面板后端代码**：

```powershell
# Windows
set TDX_PYPLUGINS=d:\program\new_tdx64\PYPlugins\user
set PANEL_TOKEN=<密钥>
python scripts\52_push_panel.py --receiver http://<linux-ip>:18082 --market 5 --interval 6 --daily
```

```bash
# SC_Linux
export PANEL_TOKEN=<密钥>
python3 53_panel_gateway.py --host 0.0.0.0 --port 18082 --db /var/lib/tick-panel/panel.db

# 契约自检
python3 54_check_panel_contract.py --base http://127.0.0.1:18082 --token $PANEL_TOKEN
```

面板侧：把 `deploy/tick-stock-panel/data_sources_tdx_local.yaml` 放进 `data/data_sources/`，执行
`POST /api/settings/data-sources/reload`，再把 realtime/depth5/minute/daily 切到 `tdx_local`。

实测：realtime 300 行无缺失、depth 5 档、minute 240 行、daily 20 行，契约自检 **PASS**，
面板 loader 校验四类数据集全部 **PASS**。详见 `docs/tick-stock-panel同步方案.md`。

### 全市场分钟线（2026-11-23 起）

实时 1m 只推中证500 500 只（全市场查询约 17 秒，会拖累 6 秒循环）。全市场分钟线走
「本地落库 → 批量补传」：

```
64_archive_minute.py  →  data/minute/1m/date=YYYY-MM-DD/part.parquet   （5,580 只 × 240 根/天）
65_upload_minute.py   →  POST /ingest（gzip，2 万行/批，batch_id 内容哈希幂等）
```

- `52_push_panel.py --live-minute-all`：当日 1m 由 6 秒快照合成，覆盖**全部 7,490 只**
  （股票/指数/ETF），只保留 09:31~11:30、13:01~15:00 的有效分钟，午休/盘后/节假日不落 bar；
- **必须每轮 `tq.refresh_cache(market="AG", force=True)`**：`get_pricevol` 读的是客户端缓存，
  不主动刷新会每 ~10 分钟才批量更新一次（表现为每轮只有 8~12 只变化、分钟 bar 全是 0 量）；
- **行情源失联保护**：盘中若连续 2 分钟报价变化比例 < 1%（正常应远高于此），判定客户端行情断线，
  暂停合成分钟线与心跳，避免灌一整天横盘 0 量假 bar（日志打印 `WARN: 盘中报价变化仅 ...`）；
- **每日重新 seed**：`--seed-at 09:31` 重新推 `prev_close/open/high/low`，否则面板涨跌幅
  会一直停在启动那天（tick 只更新 last/volume）；
- 稍后由客户端下载的真实分钟以 `bars_final` 覆盖当日合成 bar（网关 `INSERT OR REPLACE`）；
- `52_push_panel.py --minute-upload` 会在落库子进程结束后自动补传，启动时补最近 3 天；
- 已传批次记在 `data/minute/.uploaded.json`，文件未变直接跳过（秒级）；
- 单位自动识别：手/元 与 股/万元 两种历史分区都能正确换算；
- 网关按代码建了 `idx_bars_code`，200 只 × 单日 1m 查询 2.0s → **0.18s**；
- 5m 也已归档并上传（`period='5m'`，11-17~23 共 1,338,192 行）；但网关 `/panel/minute`
  目前只查 1m，要用 5m 需要给端点加 `period` 参数。

```powershell
set PANEL_TOKEN=<密钥>
python scripts\65_upload_minute.py --gateway http://192.168.0.198:18082 --days 3
python scripts\65_upload_minute.py --all            # 历史全量回补
python scripts\65_upload_minute.py --date 2026-11-19 --dry-run
```

### 已部署环境（2026-11-20）

- SC_Linux：`~/tick-panel/bin/53_panel_gateway.py`，systemd user 服务 `tdx-panel-gateway`（linger 已开）
- 面板：`data/data_sources/tdx_local.yaml`，realtime/depth5/minute/daily = `tdx_local`，轮询 10s
- Windows：启动目录自启 `52_push_panel.cmd`，全市场 7483 只，6s 增量
- 详见 `docs/部署记录.md`

