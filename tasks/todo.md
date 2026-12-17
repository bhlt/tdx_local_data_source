# 任务：通达信量化策略（选股+买卖点+回测）

## 阶段 1：可行性分析 ✅

- [x] 通读官方文档（数据/板块/公式/交易/回测/Lambda/FAQ）
- [x] 核对选股、买点、卖点、回测、下单所需接口
- [x] 识别两条回测路线（Lambda 云回测 vs 本地自建）
- [x] 识别 6 类偏差/坑（生存者偏差、前复权未来函数等）
- [x] `docs/可行性分析.md`

## 阶段 2：实测验证 ✅（2026-11-19）

- [x] 客户端定位：`d:\program\new_tdx64`（TdxW），TQ 端口 17709
- [x] `tq.initialize()` 成功；实测 tqcenter 版本 **1.1.0**（文档 1.3.3）
- [x] 股票池：中证500 **500 只**，全A **5584 只**
- [x] 日线：**1284 根，2021-08-02 ~ 2026-11-19**
- [x] 全池取数：500 只 × 1284 日 = **642,000 条，125.2 秒**（未触发 24 万条截断）
- [x] 分钟线：5m/1m/15m **全部为空**；`vipdoc\fzline`、`minline` 0 文件
- [x] 涨跌停：`get_zdt_data` 返回全 0（无权限/无数据）
- [x] 复权：后复权首日比值 1.0000 → 不改写历史，可安全用于回测
- [x] 生存者偏差量化：**61/500** 只回测起点后上市
- [x] 端到端回测：885 笔成交，1181 个交易日跑通
- [x] 独立审计：**720 条断言，0 失败**（无未来函数、T+1、费用、整手）
- [x] 发现并修复缺陷：持仓数曾达 6 只 → 加满仓拦截后严格 5 只
- [x] `docs/可行性验证.md` + `README.md`

## 阶段 3：为 Linux 设备供数 ✅（2026-11-19）

- [x] 定位限制：客户端仅 Windows、17709 仅监听 127.0.0.1
- [x] 实测 17709 是 MCP 变体，标准握手与文档 JSON-RPC 均被拒（-32601）
- [x] 实测 `get_pricevol`：500 只报价 **58.8ms**
- [x] 实测 `get_market_snapshot`：**8.9ms/只**
- [x] 实测本地无逐笔：1.1.0 无 `get_tick_data`，`vipdoc` 下 0 个 `.tic`
- [x] 交付桥接服务 `40_bridge_server.py`（HTTP + SSE + token）
- [x] 交付 Linux 客户端 `41_bridge_client.py`，实机跑通（含 401 鉴权、流式推送）
- [x] 交付**推送式中转站**：`50_push_agent.py` + `51_receiver.py`
- [x] 实测断线 spool 补发（`spool_pending 1 → 0`）、批次幂等（`duplicate: true`）
- [x] 实测带宽：500 只报价 gzip **1.5 KB/批**，3s 间隔 **7.1 MB/天**
- [x] `docs/数据桥接方案.md`

## 阶段 4：分钟线验证 ✅（2026-11-20）

- [x] 客户端同步 5 分钟线完成：`fzline` 4850+4377+361 个文件（921MB）
- [x] 实测 5m：**3216 根，2026-08-11 ~ 2026-11-19（67 个交易日）**
- [x] 1m 16080 根 / 15m 1072 根（同区间）
- [x] 500 只 × 3216 根 = **160.8 万条，56.4 秒**，覆盖率 500/500，NaN 0%
- [x] 新增 `15_build_cache_5m.py` 落盘
- [x] **发现 `back` 复权随查询窗口漂移**（同日 472.13 / 121.51 / 86.52）
- [x] 新增 `25_intraday_stop_study.py`：盘中止损 vs 收盘止损
- [x] 结果：止损单平均亏损 **-10.71% → -8.61%**（+2.10pp），最差 -13.47% → -10.78%
- [x] 更新 `docs/可行性分析.md`、`docs/可行性验证.md`、`README.md`

## 阶段 6：接入 tick-stock-panel ✅（2026-11-20）

- [x] 通过 Herdr 读取 SC_Linux 上的 tick-stock-panel（`w3:pC`）并梳理数据契约
- [x] 确认 realtime 必须全市场（否则当日 live 分区被截断）
- [x] 实现 Windows 采集代理 `52_push_panel.py`（seed + 增量 + 五档 + 1m 合成 + 日线）
- [x] 实现 Linux 网关 `53_panel_gateway.py`（契约输出 + gzip + 幂等）
- [x] 契约自检 `54_check_panel_contract.py`：**PASS**
- [x] 实测：realtime 300 行无缺失 / depth 5 档 / minute 240 行 / daily 20 行
- [x] 面板 loader 校验 YAML 四类数据集全部 **PASS**
- [x] `deploy/tick-stock-panel/data_sources_tdx_local.yaml`
- [x] `docs/tick-stock-panel同步方案.md`

## 阶段 7：部署上线 ✅（2026-11-20）

- [x] SC_Linux 网关部署：`~/tick-panel/bin/`，systemd user 服务，`Linger=yes`
- [x] 面板 YAML 写入容器 `data/data_sources/tdx_local.yaml`，reload `errors: []`
- [x] 数据源切换 realtime/depth5/minute/daily = `tdx_local`
- [x] 日线自检/修补至 `status=clean`
- [x] 实时行情开启，轮询间隔调至 10s
- [x] Windows 采集代理：启动目录自启，6s 增量，7483 只（股票+指数+ETF）
- [x] 面板实测：5660 股票 + 92 指数 + 1731 ETF，quote_age ≈ 8s
- [x] `docs/部署记录.md`

## 阶段 8：策略实现（待定风格）

- [ ] 风格选型：趋势动量 / 多因子 / 超跌反弹
- [ ] 选股层：因子打分 + 过滤（ST/次新/低价/低流动性）
- [ ] 买点：T 日信号 → T+1 开盘
- [ ] 卖点：止损/止盈/趋势破位/时间止损
- [ ] 参数稳健性：分段样本、敏感性、消融
- [x] 5m 补充验证：已完成执行层对比（见阶段 4）
- [ ] 盘中止损接入正式策略（仅对 -8% 硬止损，趋势离场仍用收盘）

## 已知限制

- 5m 仅 67 个交易日（2026-08-11 ~ 11-19），只能做执行验证，不能做长周期回测
- `back` 复权以查询窗口首根为基准 → 增量更新必须整段重取，跨周期做比例归一
- 无历史成分股 / 历史 ST / 历史涨跌停 → 生存者偏差已量化，结论只作相对比较
- 云回测只有 `send_source`（推代码到客户端），结果需在客户端界面查看
- 原型策略亏损（-51%），仅用于验证链路，不是最终策略

## 记录

- 本机：Python 3.14.4 / pandas 3.0.5 / numpy 2.5.1
- `vectorbt` 不可用（numba 不支持 3.14）→ 自研撮合引擎
- `price_df` 含 `bfill()` 未来信息 → 不使用

## 阶段 9：全市场分钟线上传（2026-11-23）

- [x] 新增 `scripts/65_upload_minute.py`：读 `data/minute` 分区，gzip 分批 POST 网关 `/ingest`
- [x] 单位自动识别（手/元 vs 股/万元），避免历史分区混单位（11-17/18 归一化、11-19 原始）
- [x] 内容哈希 batch_id + 本地 state 文件，重复运行幂等、断点续传
- [x] 修复 `52_push_panel.py` 分钟落库槽位 bug（单变量无法记录 08:30/15:45 两个槽）
- [x] 修复 `64_archive_minute.py` 盘中抓当天导致半截分区（默认跳过当天）
- [x] 落库完成后自动触发上传；agent 启动时补传最近 3 天
- [x] 网关加 `idx_bars_code` 并强制走索引，200 只单日查询 2.0s → 0.18s
- [x] 实测：非中证500 个股分钟数据可在网关/面板查询（600519.SH 240 根）
- [x] 回补 11-17 ~ 11-19 全市场 1m（4,014,240 行，151 秒，0 失败）
- [x] 当日 1m 合成扩到全市场 7,490 只（`--live-minute-all`），只落 09:31~11:30 / 13:01~15:00
- [x] 网关新增 `bars_final`（真实分钟覆盖盘中合成 bar）
- [x] 清理 11-23 午休误落的 29,960 行假 bar
- [x] 修复分钟合成块误缩进在 beat 失败分支、几乎不执行的问题
- [x] 修复落库子进程与推送并发用 TQ 导致 ntdll 堆损坏崩溃（0xc0000374）：盘中不落库、落库时暂停 TQ、结束后重连、20 分钟超时 kill
- [x] 盘中行情失联保护：报价变化 < 1% 持续 2 分钟 → 暂停合成分钟线与心跳
- [x] 定位报价不刷新：`get_pricevol` 读客户端缓存 → 每轮先 `refresh_cache(force=True)`，变化标的 8 → 5,000+
- [x] 恢复启动 seed，并新增 `--seed-at 09:20` 每日刷新 `prev_close/open/high/low`
- [x] 修复后 14:33 起 1m bar 带真实成交量（600519 222 手/分钟）
- [ ] **主站不允许下载分时图**：11-20、11-23 上午的 1m 无法从 TDX 补，5m 归档实际已停
- [x] 客户端已下载 11-20 / 11-23 分钟：归档 2,676,720 行并 `bars_final` 上传（替换合成 bar）
- [x] 网关 11-20 / 11-23 现各有 5,572 / 5,581 只 × 240 根；面板 API 返回 240 根
- [x] 5m 已下载并补齐：11-20/11-23 各 267k 行；11-17~23 共 1,338,192 行已上传（`period='5m'`）
- [ ] 网关 `/panel/minute` 仍只服务 1m，5m 暂存库中（面板/回测用需要另开端点）
- [ ] 修正网关 11-20 日线（旧数据是半截，600519=1432.54 实际 1485.75）：已删行，等 15:10 自动重推
- [ ] ETF/指数历史分钟未归档（归档只跑 market 5，5m 仍只在本地）

> 回顾：网关 1m 现覆盖 5,573~5,580 只/日；DB 705MB → 878MB，约 +80MB/交易日。
> 11-20 分钟线客户端尚未下载，次日 08:30 落库后自动补传；5m 仍只在本地。

## 阶段 10：realtime 成交额口径修复（2026-11-25）

- [x] 定位 215.64 万亿来源：指数/板块被当股票累加 + `volume×100×close` 回填
- [x] 网关 `panel_state` 增加 `asset_type / trade_date / volume_unit`，旧库自动迁移
- [x] 资产分类：`stock / etf / index / board / bond / reit / other`
- [x] `/panel/realtime` 返回 `asset_type`，支持 `?asset_type=stock`
- [x] index/board 的 amount 改为按 `index_members` 成分股汇总，无映射返回 null
- [x] 禁止 index/board 用 volume×price 回填 amount
- [x] amount 同日以 seed 快照为准覆盖、跨交易日重置
- [x] 09:25 前 seed 将累计 volume/amount 归零，避免写入上一交易日累计值
- [x] 指数/板块 volume 由股折算为手，与 daily 对齐
- [x] `999999.SH` 归一为 `000001.SH`，旧库自动合并
- [x] 新增 `GET /panel/audit` 自检
- [x] 新增 `GET /panel/instruments?asset_type=stock,etf` 维表端点
- [x] 修复 realtime 忽略 `?symbols=`、SQLite 连接未关闭
- [x] 发现 `tq.get_market_snapshot` 并发串数据，采集端加 `TQ_LOCK` 串行化
- [x] 过滤 `get_stock_list_in_sector` 对标准指数返回的 6 只假成分，保留 880712/880823
- [x] 采集端按市场号打标 + 推送指数成分映射 + 丢弃别名
- [x] 新增 `scripts/55_test_panel_gateway.py`：11 项回归测试（全绿）
- [x] 更新 `docs/部署记录.md`、`docs/tick-stock-panel同步方案.md`
- [x] 部署：网关 `tdx-panel-gateway` 已重启，Windows 采集端已重启
- [x] 实测 `/panel/audit`：stock 5584 / index 96 / board 6 / etf 1808，`stock_amount_ratio` 0 异常
- [ ] 面板侧按 instruments / asset_type fail-closed 过滤（本仓库范围外，待面板项目处理）
- [ ] 面板 13:00 复盘轮询后确认主看板成交额恢复

### Review

- 网关侧修复完成后，`/panel/realtime` 中 `880xxx / 999999 / 899xxx` 不再标记为 stock；
  全量快照默认 `index/board amount=null`，实测股票 7688.7 亿 + ETF 3119.8 亿 =
  1.08 万亿，直接逐行求和也落在合理量级；显式 `?asset_type=index` 可拿到
  `000001.SH=3520 亿` 的成分股汇总值。
- 采集端 `TQ_LOCK` 修复了 `get_market_snapshot` 并发串数据；`stock_amount_ratio` 0 异常。
- 面板侧仍需按 instruments 维表 fail-closed（本仓库范围外），但即使不做额外过滤，
  默认全量成交额也已回到 1.08 万亿量级。
- 遗留：面板侧历史 79 个非股票标的与 11-20~11-25 落盘数据需按面板方案清理；
  面板 11:30 的缓存仍显示 36.89 万亿，13:00 复盘轮询后应恢复。

