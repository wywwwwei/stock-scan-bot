# Stock Scan Bot

一个基于 Python 的自动化美股（NASDAQ）分阶段量化扫描机器人。通过统一数据质量门禁、大盘 Regime 风控过滤、声明式策略插件、确定性候选排名以及可选的 AI（DeepSeek）辅助复盘，生成结构化 HTML 晨报并发送邮件。

## 功能特性

- **分阶段扫描流水线（Staged Pipeline）**：按 `Stage A (5d 预筛) → Stage B (65d 门禁与市场宽度) → Stage C (按需长周期补取) → Stage D (仅 Growth 终选者基本面)` 分级淘汰，大幅减少无效行情与基本面请求。
- **Profile 严格隔离**：正常股（`standard-equity`）与微盘仙股实验分支（`microcap-experimental`，默认关闭且 Fail-Closed）拥有独立的门槛、策略宿主、风控门禁与排序器，互不混排。
- **大盘 Regime 门禁**：综合 `QQQ` / `SPY` 趋势、RSI 与市场宽度评估大盘环境；处于 `bear_defensive` 等防守期时自动屏蔽突破/成长等进攻策略族，并跳过对应的无效长周期及基本面下载。
- **声明式策略插件**：内置 5 个正交正常股策略族，通过继承 `BaseStrategy` 并声明 `StrategyManifest` 即可扩展，策略层严禁网络与文件 I/O。
- **确定性排名 + AI 辅助复盘**：候选筛选、评分、排序与结构止损完全由代码确定性产出；AI 仅负责基于最终候选与跨资产快照撰写复盘解读。
- **自动化部署**：内置 GitHub Actions 工作流（运行前自动执行离线单元测试），支持手动触发或外部定时任务调用 API 精准触发。

**GitHub Actions 部署参考文章**：[Building an Automated NASDAQ Stock Scanner: From Setup to Deployment](https://wywwwwei.github.io/2026/01/11/stock-scanner/)

---

## 快速开始（本地运行与测试）

```bash
# 1. 安装依赖（建议使用 Python 3.11+）
pip install -r requirements.txt

# 2. 运行离线单元测试与契约验证（不依赖外网）
python -m unittest discover -s tests -p "test_*.py" -v

# 3. 本地执行一次完整扫描（按需先 export 邮件与 AI 环境变量）
python main.py
```

---

## 配置方法教程

### 1. 环境变量配置（邮件、AI 与实验分支）

所有敏感密钥与运行时开关均通过环境变量读取（本地可通过 `export` 设置，GitHub Actions 配置在对应 Environment 的 Secrets / Variables 中）。

| 环境变量 | 必填 | 默认值 | 说明 | 对应配置文件 |
| :--- | :---: | :--- | :--- | :--- |
| `EMAIL_NAME` | 邮件启用时必填 | — | 发件人邮箱（默认 SMTP 为 Gmail `smtp.gmail.com:587`） | `scanner/config/mail.py` |
| `EMAIL_PASSWORD` | 邮件启用时必填 | — | 发件人邮箱应用专用密码（App Password） | `scanner/config/mail.py` |
| `RECIPIENT_EMAIL` | 邮件启用时必填 | — | 收件人邮箱，支持多个收件人用英文逗号 `,` 分隔 | `scanner/config/mail.py` |
| `AI_ENABLED` | 否 | `True` | 是否启用 AI 复盘解读（设为 `False` 时不影响候选与排序） | `scanner/config/ai.py` |
| `DEEPSEEK_API_KEY` | AI 启用时必填 | — | DeepSeek API Key（兼容 OpenAI 协议） | `scanner/config/ai.py` |
| `DEEPSEEK_BASE_URL` | 否 | `https://api.deepseek.com` | AI 接口地址 | `scanner/config/ai.py` |
| `DEEPSEEK_MODEL` | 否 | `deepseek-flash` | 选用模型（如 `deepseek-flash` / `deepseek-v4-pro`） | `scanner/config/ai.py` |
| `AI_THINKING_ENABLED` | 否 | `False` | 是否开启深度思考模式（默认关闭，响应更快且省 Token） | `scanner/config/ai.py` |
| `AI_MAX_TOKENS` | 否 | `4096` | 单次 AI 回复最大 Token 数 | `scanner/config/ai.py` |
| `DEEPSEEK_TIMEOUT_SEC` | 否 | `30.0` | AI 请求超时时间（秒） | `scanner/config/ai.py` |
| `ENABLE_MICROCAP_EXPERIMENTAL` | 否 | `true` | 是否开启底部独立「仙股观察区」（默认开启，绝不混入正常股） | `scanner/config/scan.py` |
| `MICROCAP_ADVISORY_MODE` | 否 | `true` | 仙股观察模式（未接入专业价差/稀释数据时仅输出纯技术形态观察清单并附风控警示；设为 `false` 切换为严格 Fail-Closed） | `scanner/config/scan.py` |

> 本地仅调试扫描结果、不想发邮件时，可将 `scanner/config/mail.py` 中的 `EMAIL_ENABLED` 改为 `False`。

---

### 2. 配置扫描股票池与 Profile 门槛

#### 2.1 指定扫描标的或全量扫描

配置文件路径：`scanner/config/scan.py`

```python
# 留空([])则自动拉取并清洗全量 NASDAQ 普通正股（自动剔除权证/Unit/Right/Notes/测试代码）
TARGET_STOCKS: List[str] = []

# 如仅扫描关注列表，直接填入代码即可：
# TARGET_STOCKS = ["AAPL", "MSFT", "NVDA", "GOOGL"]

# 是否包含 ETF（默认 False，仅保留普通正股）
INCLUDE_ETFS: bool = False

# 全局统一复权口径（"auto_adjusted" | "raw"），批量与单股回退强制一致
ADJUSTMENT_MODE: AdjustmentMode = "auto_adjusted"
```

#### 2.2 调整 Profile 价格/流动性门槛与输出上限

配置文件路径：`scanner/config/universe_profiles.py`

```python
STANDARD_EQUITY_CONFIG = UniverseProfileConfig(
    profile_id=STANDARD_EQUITY_PROFILE,
    enabled=True,
    min_close_price=2.0,          # 最低收盘价（美元）
    max_close_price=None,         # 最高收盘价上限（None 表示不限）
    min_dollar_volume=2_000_000.0,# 最低日均成交额（美元）
    stage_b_history_days=65,      # Stage B 中短周期拉取天数
    stage_c_history_days=265,     # Stage C 长周期最大拉取天数
    max_per_family=5,             # 每个策略族最多输出标的数
    max_candidates_top_n=15,      # 最终确定性排名输出总上限
)
```

---

### 3. 启用/调整内置策略

配置文件路径：`scanner/config/scan.py`

系统默认在 `STANDARD_STRATEGIES` 中启用 5 个正交正常股策略族，可按需注释或调整顺序：

| 策略类 | `strategy_id` | 所属策略族 (`family`) | 核心逻辑 |
| :--- | :--- | :--- | :--- |
| `QualityGrowthTrendStrategy` | `quality_growth_trend` | `quality_growth` | 趋势结构 + 基本面成长质量复合筛选 |
| `MomentumBreakoutStrategy` | `momentum_breakout` | `momentum_breakout` | 主升趋势关键阻力/新高放量突破 |
| `TrendContinuationStrategy` | `trend_continuation` | `trend_continuation` | 上升趋势中的 MA20 缩量回踩与机构口袋支点 |
| `VolatilityExpansionStrategy` | `volatility_expansion` | `volatility_expansion` | TTM 波动率挤压后的正向动量释放 |
| `MeanReversionExhaustionStrategy` | `mean_reversion_exhaustion` | `mean_reversion` | 高流动性标的超跌 + RSI / 水下 MACD 双底背离 |

> 处于 `bear_defensive` 弱势防守环境时，`StandardRiskGate`（`scanner/risk/risk_gate.py`）会自动屏蔽前 4 个进攻/趋势策略族，仅运行 `mean_reversion`。

---

### 4. 新增自定义策略

新策略需遵循声明式插件规范：
1. 在 `strategy/standard/`（或 `strategy/microcap/`）下新建模块，继承 `BaseStrategy`（位于 `strategy/base.py`）。
2. 在 `__init__` 中定义 `self.manifest = StrategyManifest(...)`，声明 `profile_id`、`family`、`minimum_history_days`、`preferred_history_days` 与 `required_features`（`FieldKey` 枚举值）。
3. 实现 `evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision`，先调用 `self._check_contract(context)`，命中时必须提供真实的 `total_score`、`entry_reference`、`invalidation_level`、`initial_stop`、`risk_per_share`、`stop_basis` 与非空 `evidence`。
4. **隔离约束**：`strategy/` 包下禁止导入任何网络或文件 I/O 库（如 `requests`、`yfinance`、`os`、`open` 等），也禁止跨策略互相 import（单元测试会自动静态检查）。
5. 将策略实例加入 `scanner/config/scan.py` 中的 `STANDARD_STRATEGIES` 列表，并在 `scanner/risk/risk_gate.py` 的 `ALLOWED_FAMILIES_BY_REGIME` 中确认其 `family` 的放行规则。

**最小示例**：

```python
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext
from strategy.base import BaseStrategy


class MyTrendStrategy(BaseStrategy):
    def __init__(self, min_price: float = 5.0) -> None:
        self.min_price = min_price
        self.manifest = StrategyManifest(
            strategy_id="my_trend_strategy",
            version="1.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="trend_continuation",
            minimum_history_days=30,
            preferred_history_days=60,
            warmup_days=20,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.LOW.value,
                    FieldKey.MA10.value,
                    FieldKey.MA20.value,
                    FieldKey.ATR14.value,
                }
            ),
            required_datasets=frozenset({"ohlcv"}),
            display_name="自定义均线多头策略",
            description="收盘价站上 MA10 且 MA10 > MA20",
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        last = context.bars.last_row()
        close = float(last[FieldKey.CLOSE.value])
        ma10 = last.get(FieldKey.MA10.value)
        ma20 = last.get(FieldKey.MA20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (ma10, ma20, atr14)):
            return self._reject(context, ["NAN_FEATURES"])
        if close < self.min_price or not (close > float(ma10) > float(ma20)):
            return self._reject(context, ["TREND_CONDITION_NOT_MET"])

        invalidation = round(float(ma20), 2)
        initial_stop = round(invalidation - 0.5 * float(atr14), 2)
        risk_per_share = round(max(0.01, close - initial_stop), 2)

        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version=self.manifest.version,
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=True,
            total_score=70.0,
            entry_reference=round(close, 2),
            invalidation_level=invalidation,
            initial_stop=initial_stop,
            target_price=round(close + 2.0 * risk_per_share, 2),
            risk_per_share=risk_per_share,
            stop_basis=f"MA20 (${invalidation:.2f}) - 0.5*ATR14",
            evidence=(
                Evidence("close_vs_ma10", round(close / float(ma10) - 1, 4), f"Close=${close:.2f} > MA10=${float(ma10):.2f}"),
            ),
            display_fields={"Symbol": context.symbol, "Close": f"${close:.2f}"},
        )
```

---

### 5. 配置并发、限流与单次运行预算

配置文件路径：`scanner/config/scan.py`

```python
# 分批拉取参数
PREFILTER_BATCH_SIZE: int = 80    # Stage A 预筛每批标的数
HISTORY_BATCH_SIZE: int = 40      # Stage B/C 历史行情每批标的数
HISTORY_TIMEOUT_SEC: float = 30.0 # 单批行情下载超时（秒）

# 并发与限流
SCAN_MAX_WORKERS: int = 8         # 策略评估线程池并发数
YF_MAX_CALLS_PER_SEC: int = 4     # Yahoo Finance 速率限制
MAX_BATCH_CONCURRENCY: int = 2    # 批量行情最大并发批次数

# 单次 Run 硬请求预算（防止限流或超时导致无限重试风暴）
DEFAULT_REQUEST_BUDGET = RequestBudget(
    max_batch_requests=250,
    max_fallback_requests=40,
    max_fundamental_requests=40,
    max_microcap_enrichment_requests=30,
    max_stage_duration_seconds=300.0,
    max_total_duration_seconds=900.0,
)
```

---

### 6. GitHub Actions 部署与精准定时触发

工作流文件路径：`.github/workflows/stock_scan.yml`

1. **配置 GitHub Environment Secrets**：
   - 在仓库 `Settings → Environments` 中创建名为 `scan_env` 的环境。
   - 添加 Secrets：`EMAIL_NAME`、`EMAIL_PASSWORD`、`RECIPIENT_EMAIL`、`DEEPSEEK_API_KEY`。
2. **手动触发**：
   - 进入仓库 `Actions → Run Stock Scanner → Run workflow` 即可立即运行（会先自动执行全部单元测试，通过后再启动扫描）。
3. **精准定时触发（推荐通过外部服务器 Cron 调用 API）**：
   - GitHub Actions 内置 `schedule` 在美股盘后高峰期常出现数十分钟至数小时延迟，当前工作流采用 `workflow_dispatch`，可在外部 VPS / 定时任务中通过带 `workflow`（或 Fine-grained `Actions: Read and write`）权限的 PAT 精准触发：

```bash
curl -L -X POST \
  -H "Accept: application/vnd.github+json" \
  -H "Authorization: Bearer <YOUR_GITHUB_PAT>" \
  -H "X-GitHub-Api-Version: 2022-11-28" \
  https://api.github.com/repos/<OWNER>/<REPO>/actions/workflows/stock_scan.yml/dispatches \
  -d '{"ref":"main"}'
```

---

## 注意事项

- **市场与股票池范围**：当前默认拉取并清洗 NASDAQ 上市普通正股；如需扩展至 NYSE / AMEX，可修改 `scanner/stock_universe.py` 的标的来源。
- **交易日锚定**：系统按美东时间与 `XNAS` 交易日历自动确定最近一个**已完成交易日**（`as_of_session`），盘中或非交易日运行时会自动剔除未收盘 K 线，避免使用未成型数据。
- **基本面接口降级保护**：若云端 IP 遭遇 Yahoo Finance `ticker.info` 连续 `401` / 空响应，`FundamentalsProvider` 会自动触发熔断并标记扫描状态，避免伪造全 0 基本面数据或无限报错刷屏。
