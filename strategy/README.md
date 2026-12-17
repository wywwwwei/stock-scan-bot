# Strategy Architecture: Three-Tier Mutual-Exclusion Profiles

本目录存放 `stock-scan-bot` 的全部策略插件。系统采用 **「三层级市值分层（Three-Tier Profiles）+ 专属正交策略 + 大盘与事件硬门禁」** 架构，不同市值区间对应截然不同的资金结构、波动特征与胜率来源，因此**不追求覆盖全市场每一只股票**，而是主动划定合理区间并留出空白隔离带。

---

## 1. 三个 Profile 的划分与「留白隔离区」

所有候选标的在 **Stage 0（NASDAQ + NYSE Screener）** 与 **Stage A（共同数据质量校验）** 完成后，经 `ThreeTierUniverseClassifier` 严格互斥分流，**任一股票最多归属一个 Profile**，且三个区间之间不跨区共享策略或风控参数：

| Profile | ID | 市值区间 | 股价与流动性下限 | 交易所 | 核心定位与策略逻辑 | 大盘 Regime 门禁 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Profile 1** | `large-cap-value` | **≥ \$20B** | `Close ≥ $10`<br>`ADV20 ≥ $20M` | NASDAQ + NYSE | **大市值核心低价区**：寻找优质大盘白马在深度回调后的合理低价配置区，搏中长线价值修复 | **全周期开放**（回调/防守期尤为有效） |
| **Profile 2** | `midcap-growth` | **\$2B ~ \$15B** | `Close ≥ $5`<br>`ADV20 ≥ $10M` | NASDAQ + NYSE | **中市值超级成长主升期**：锁定盈利/业绩/预期改善的中盘成长股，在 Stage 2 上升期右侧跟进 | **全周期默认开放**（财报黑窗保护；回踩/弱势期宜轻仓精选） |
| **Profile 3** | `microcap-flag` | **\$50M ~ \$300M** | `Close $0.20 ~ $5.00`<br>`ADV20 ≥ $200K` | NASDAQ | **微盘强势旗形观察区**：严禁抄底弱势仙股，仅捕捉暴涨后缩量横盘的强势旗形二次启动（独立高危附录） | 独立微盘风控门禁（严禁混入大中盘主池） |

### 主动留白隔离区（Intentional Dead Zones）

系统在 Stage 0 预剪枝与分类器阶段**直接剔除**以下三类低性价比区间：

1. **< \$50M 超微盘壳股**：退市、停牌、频繁增发与极端流动性滑点风险极高，实测在微盘成本下整体深度负期望。
2. **\$300M ~ \$2B 小盘股真空带**（例如市值约 \$1B 的 `IRMD`）：既缺乏大市值白马的长期均值回归安全垫与机构托底，又缺乏中盘成长股的流动性与机构覆盖，且滑点与财报暴雷振幅显著高于中盘股。
3. **\$15B ~ \$20B 过渡带**：处于中盘成长向大盘蓝筹切换的过渡区，明确留白以保持 Profile 1 与 Profile 2 的风格纯净与边界清晰。

---

## 2. 专属策略目录与规则明细

```text
strategy/
├── base.py                         # StrategyPlugin 协议与 BaseStrategy 契约校验
├── large_cap/                      # Profile 1: 大市值核心低价区 (>= $20B)
│   ├── deep_value_zone.py          #   LargeCapDeepValueStrategy
│   └── macd_value_divergence.py    #   LargeCapMacdDivergenceStrategy
├── midcap/                         # Profile 2: 中市值超级成长主升期 ($2B ~ $15B)
│   ├── vcp_breakout.py             #   MidcapVcpBreakoutStrategy
│   └── rs_stage2_breakout.py       #   MidcapRsStage2BreakoutStrategy
├── microcap/                       # Profile 3: 微盘强势旗形观察区 ($50M ~ $300M)
│   ├── post_surge_flag.py          #   MicrocapPostSurgeFlagStrategy (默认启用)
│   └── penny_base_ignition.py      #   兼容保留的旧实验策略
└── standard/                       # 兼容保留的旧版 5 族标准股策略
```

### Profile 1：`large-cap-value`（大市值核心低价区）

#### 1.1 `large_cap_deep_value` — `LargeCapDeepValueStrategy`
- **适用池**：`large-cap-value`（`Market Cap ≥ $20B`，`Close ≥ $10`，`ADV20 ≥ $20M`）
- **技术面低价区条件**：
  - 距 52 周高点深度回调 **-15% ~ -35%**（回调不足无赔率，跌超 -35% 防范结构性基本面崩塌）；
  - 当日收盘位于 **MA200 × 1.02 下方**（真实跌至长期价值均线附近或下方）；
  - 近 10 个交易日内曾进入超卖区（`min(RSI14) ≤ 32`）；
  - 当日**收阳且重新站上 MA5**，确认短期跌势企稳。
- **基本面质量底线（防价值陷阱）**：
  - `FCF > 0`、`Operating Margin ≥ 10%`、`ROE ≥ 12%`、`Revenue Growth ≥ -5%`；
  - 严格区分字段缺失（`MISSING_FUNDAMENTAL_FIELD:*`）与已知不达标。
- **风控与持仓定位**：
  - 初始止损为 `max(Entry × 0.85, min(10d Low, Today Low) - 1.0 × ATR14)`，采用 **-15% 宽底线**与约 60 交易日中长线配置视角，避免大盘股正常底部震荡被紧密止损洗出。

#### 1.2 `large_cap_macd_div` — `LargeCapMacdDivergenceStrategy`
- **适用池**：`large-cap-value`（`Market Cap ≥ $20B`，`Close ≥ $10`，`ADV20 ≥ $20M`）
- **技术面条件**：
  - 在尚未深跌至 MA200 下方的大盘蓝筹中，捕捉水下（`DEA < 0`）**MACD 严格底背离**（二次探底 `L2 DIF > L1 DIF`，拒绝持平）；
  - 柱体收敛或金叉（`Hist[-2] < 0` 且 `Hist[-1] > Hist[-2]`），当日收阳或平盘企稳。
- **基本面质量底线**：`FCF > 0`、`Operating Margin ≥ 10%`、`ROE ≥ 10%`。
- **风控与持仓定位**：以二次探底 `L2` 低点减去 `0.75 × ATR14` 作为结构止损（最大距离 -12%）。

---

### Profile 2：`midcap-growth`（中市值超级成长主升期）

两个策略共用 `scanner/features/fundamental_rules.py` 中的**中市值业绩与预期改善门禁**：
- 市值严格位于 **[\$2B, \$15B)**；
- **营收增速 ≥ 15%**；
- 以下 **3 项盈利/预期改善支柱至少满足 2 项**：
  1. **盈利增速**：`eps_growth ≥ 15%` 或 `earnings_quarterly_growth ≥ 15%`；
  2. **盈利预期上修**：`forward_eps > trailing_eps`（市场一致预期盈利扩张）；
  3. **盈利质量**：`ROE ≥ 12%` 且 `FCF > 0` 且 `Operating Margin ≥ 5%`（若营收增速 ≥ 30% 可放宽营业利润率至 ≥ 0%）。

#### 2.1 `midcap_vcp_breakout` — `MidcapVcpBreakoutStrategy`
- **技术面条件**：
  - Stage 2 多头结构：`Close > MA50 > MA200`（次新股无 MA200 时需 `MA20 ≥ MA50`），距 52 周高点 **≤ 15%**；
  - 典型 **VCP 波动收缩**：近 10 日箱体振幅 `≤ 12%` 且低于近 30 日振幅的 **65%**；
  - 相对强度跑赢大盘：`RS60 ≥ +5%`；
  - 放量阳线突破近 20 日收盘平台（`VolRatio20 ≥ 1.30x`）。
- **风控与持仓定位**：突破枢轴低点 / `MA20 - 0.75 × ATR14`（硬底线 **-10%**），后续沿 **MA50 趋势跟踪**骑乘主升浪。

#### 2.2 `midcap_rs_stage2_breakout` — `MidcapRsStage2BreakoutStrategy`
- **技术面条件**：
  - Stage 2 多头结构且 **MA50 近 20 日明确上行**，距 52 周高点 **≤ 15%**；
  - 多周期强相对强度：`RS60 ≥ +5%` 且 `RS120 ≥ +10%`；
  - 放量阳线突破近 20 日收盘平台（`VolRatio20 ≥ 1.25x`）。
- **风控与持仓定位**：与 VCP 保持一致，硬底线 **-10%** + 沿 MA50 趋势持有。

---

### Profile 3：`microcap-flag`（微盘强势旗形观察区）

#### 3.1 `microcap_post_surge_flag` — `MicrocapPostSurgeFlagStrategy`
- **设计原则与明确禁忌**：
  - **严禁抄底逻辑**：实测微盘低价区抄底（跌深买反弹）在回测中为稳定负期望，微盘股无基本面托底，越跌越容易面临增发与退市；
  - **严禁首日追高**：首日暴涨次日直接追高容易成为主力一日游出货接盘侠；
  - **仅博弈主升二次启动**：先确认真实资金脉冲，再等待缩量强势整固过滤出货盘。
- **技术面条件**：
  - 价格 `$0.20 ~ $5.00`，20 日均成交额 `≥ $200K`，当日成交额 `≥ $150K`；
  - 近 4 ~ 8 个交易日内出现过单日 **≥ +25%** 的强势脉冲阳线，且起爆日成交量不低于当时均量的 1.5 倍；
  - 随后连续 3 日强势缩量旗形整理：3 日均量 **≤ 脉冲日成交量的 45%**，且 3 日最低收盘价**守住脉冲涨幅的 60% 以上**；
  - 当日温和收阳（`0% ~ +8%`）确认二次启动。
- **独立隔离与风控**：
  - 严格模式（`MICROCAP_ADVISORY_MODE=false`）执行 **Fail Closed**，缺盘口价差/流通股/增发/拆股/停牌任意核验字段一律拒绝；
  - 观察模式（`MICROCAP_ADVISORY_MODE=true`）仅输出在邮件底部独立高危附录，附醒目风险提示，**严禁进入 Profile 1/2 列表与 AI 主复盘排序**；
  - 止损设于旗形整理下沿减去 `0.5 × ATR14`（硬底线 **-12%**）。

---

## 3. 大盘 Regime 与财报事件门禁矩阵

由 `scanner/risk/risk_gate.py`（`StandardRiskGate`）统一强制执行，且在 `StagedProfilePipeline` 的 Stage B 完成后即按有效 Regime 裁剪被屏蔽策略，避免浪费长周期行情与基本面请求：

| 有效市场环境 (`regime_id`) | Profile 1 (`large_cap_value` / `large_cap_divergence`) | Profile 2 (`midcap_vcp` / `midcap_stage2_breakout`) | Profile 3 (`microcap_flag`) |
| :--- | :---: | :---: | :---: |
| `bull_attack`（多头进攻） | ✅ 开放 | ✅ 开放 | 独立门禁 |
| `overbought_caution`（偏热警戒） | ✅ 开放 | ✅ 开放 | 独立门禁 |
| `pullback_accumulation`（回踩洗盘） | ✅ 开放 | ✅ 开放（逆风宜轻仓） | 独立门禁 |
| `bear_defensive`（弱势防守） | ✅ 开放 | ✅ 开放（弱势严控仓位） | 独立门禁 |
| `unknown`（状态未知） | ✅ 开放 | ✅ 开放（核验大盘） | 独立门禁 |

- **财报事件黑窗（`EVENT_SENSITIVE_FAMILIES`）**：`midcap_vcp` 与 `midcap_stage2_breakout` 受独立 `EventCalendarProvider` 校验，距离下次财报 **≤ 2 个交易会话** 自动拦截（当日盘前已发布除外）；无法核验财报日期时明确标注 `待人工核验财报`。

---

## 4. 区间划定与策略淘汰的经验回测依据

区间边界与策略取舍并非拍脑袋设定，而是基于 **2024-12 ~ 2026-12 两年期日线样本（前 1 年 Train / 后 1 年 OOS 严格切分，次日开盘成交、5 并发槽位资金账本、含真实交易成本与滑点）** 标定得出：

| 策略原型与市值分层 | 样本区间 | 交易笔数 | 均值收益 | 盈亏比 (PF) | 组合末期净值 | 最大回撤 | 架构结论 |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **大市值深度低价区 (≥ \$20B, -15%止损/60d)** | Train / OOS | 222 / 217 | +3.42% / +2.78% | 1.79 / 1.52 | 1.151 / 1.147 | 10.9% / 16.0% | **保留为 Profile 1 主力** |
| **中市值 VCP 突破 (\$2B~\$10B, 仅多头/偏热)** | Train / OOS | 95 / 72 | +2.91% / +2.07% | 1.68 / 1.48 | 1.158 / 1.108 | 11.0% / 16.9% | **保留为 Profile 2 主力** |
| **中市值 VCP+RS 突破（若关闭大盘门禁）** | OOS | 321 | -1.49% | 0.81 | **0.719** | **36.2%** | **证明 Profile 2 必须绑死大盘门禁** |
| **微盘强势旗形 (\$50M~\$300M, 120bps RT)** | Train / OOS | 141 / 131 | +2.54% / -0.14% | 1.36 / 0.98 | 1.792 / 0.902 | 29.0% / 32.1% | **保留为 Profile 3 独立观察附录** |
| **微盘低价区抄底（反面验证）** | Train / OOS | 200+ | -2.85% / -2.62% | < 0.75 | < 0.70 | > 40% | **彻底淘汰（严禁微盘抄底）** |

> **方法论与局限声明**：上述回测采用当前市值分层截面（非历史 point-in-time 市值与财报快照），可能存在一定幸存者偏差与当期基本面映射误差，因此仅用于**区间结构对比与淘汰负期望原型**，不代表未来实盘收益承诺。

---

## 5. 策略开发与隔离契约

所有位于 `strategy/` 下的策略均受 `tests/test_strategy_isolation.py` 自动扫描约束：

1. **零 I/O 与网络隔离**：严禁在 `strategy/` 内导入 `requests`、`yfinance`、`os`、`pathlib`、`urllib` 等网络或文件操作模块；所有数据必须经 `DailyStrategyContext` / `ReadOnlyBarView` 只读注入。
2. **禁止策略间互导**：具体策略模块之间不得互相 `import`，共享规则必须沉淀至 `scanner/features/`（如 `scanner/features/fundamental_rules.py`）。
3. **强契约输出**：必须声明完整 `StrategyManifest`（含 `strategy_id`、`version`、`profile_id`、`family`、`required_features`、`required_datasets`），匹配结果必须提供结构化 `evidence` 与真实结构风控位（`initial_stop ≤ invalidation_level < entry_reference`）。
