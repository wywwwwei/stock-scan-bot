import os
from typing import Dict, List

from scanner.data_contract import AdjustmentMode
from scanner.models.run_manifest import RequestBudget
from strategy.large_cap.deep_value_zone import LargeCapDeepValueStrategy
from strategy.large_cap.macd_value_divergence import LargeCapMacdDivergenceStrategy
from strategy.midcap.rs_stage2_breakout import MidcapRsStage2BreakoutStrategy
from strategy.midcap.vcp_breakout import MidcapVcpBreakoutStrategy
from strategy.microcap.penny_base_ignition import PennyBaseIgnitionStrategy
from strategy.microcap.post_surge_flag import MicrocapPostSurgeFlagStrategy
from strategy.standard.growth_compounder import QualityGrowthTrendStrategy
from strategy.standard.mean_reversion_exhaustion import MeanReversionExhaustionStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from strategy.standard.trend_continuation import TrendContinuationStrategy
from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy

# ==============================================================================
# 业务扫描配置（三层级互斥 Profile + 专属策略架构）
# ==============================================================================

# 强制统一复权口径 ("auto_adjusted" | "raw")，批量/单股回退/预过滤全部共用
ADJUSTMENT_MODE: AdjustmentMode = "auto_adjusted"

# ===== 观察模式开关（微盘观察区在未接入盘口/增发数据源时允许输出纯技术警示清单）=====
ENABLE_MICROCAP_EXPERIMENTAL: bool = (
    os.getenv("ENABLE_MICROCAP_EXPERIMENTAL", "true").lower() == "true"
)
ENABLE_MICROCAP_FLAG: bool = (
    os.getenv(
        "ENABLE_MICROCAP_FLAG",
        os.getenv("ENABLE_MICROCAP_EXPERIMENTAL", "true"),
    ).lower()
    == "true"
)
MICROCAP_ADVISORY_MODE: bool = (
    os.getenv("MICROCAP_ADVISORY_MODE", "true").lower() == "true"
)

# ===== 三层级主扫描专属策略族（默认启用）=====
# Profile 1: 大市值核心低价区（>= $20B，全周期开放）
LARGE_CAP_STRATEGIES = [
    LargeCapDeepValueStrategy(),
    LargeCapMacdDivergenceStrategy(),
]

# Profile 2: 中市值超级成长主升期（$2B ~ $15B，仅多头/偏热趋势期开放）
MIDCAP_STRATEGIES = [
    MidcapVcpBreakoutStrategy(),
    MidcapRsStage2BreakoutStrategy(),
]

# Profile 3: 微盘强势旗形观察区（$50M ~ $300M，独立高危附录）
MICROCAP_FLAG_STRATEGIES = [
    MicrocapPostSurgeFlagStrategy(require_risk_snapshot=not MICROCAP_ADVISORY_MODE),
]

# ===== 向后兼容保留：旧版 5 族标准股与微盘实验策略 =====
STANDARD_STRATEGIES = [
    QualityGrowthTrendStrategy(),
    MomentumBreakoutStrategy(),
    TrendContinuationStrategy(),
    VolatilityExpansionStrategy(),
    MeanReversionExhaustionStrategy(),
]
EXECUTE_STRATEGIES = STANDARD_STRATEGIES
MICROCAP_EXPERIMENTAL_STRATEGIES = [
    PennyBaseIgnitionStrategy(require_risk_snapshot=not MICROCAP_ADVISORY_MODE),
]

# ===== 股票 → 策略 映射（保留结构以备定制）=====
STOCK_STRATEGY_MAP: Dict[str, List] = {}

# ===== 扫描股票池 =====
# 留空([])则扫描全量清洗后的 NASDAQ 普通股
TARGET_STOCKS: List[str] = []

# 是否在扫描股票池中包含 ETF（默认 False，仅保留普通正股）
INCLUDE_ETFS: bool = False

# ===== Common Stage A & 分阶段请求配置 =====
PREFILTER_BATCH_SIZE: int = 100
PREFILTER_SLEEP_SEC: float = 0.0

HISTORY_BATCH_SIZE: int = 40
HISTORY_BATCH_SLEEP_SEC: float = 0.0
HISTORY_TIMEOUT_SEC: float = 30.0

# ===== 并发与限流配置 =====
SCAN_MAX_WORKERS: int = 8
YF_MAX_CALLS_PER_SEC: int = 4
MAX_BATCH_CONCURRENCY: int = 2

# ===== 市场宽度代表性阈值（低于该阈值不用于降级全市场状态）=====
MIN_BREADTH_SAMPLE_SIZE: int = 50
MIN_BREADTH_COVERAGE_RATIO: float = 0.70

# ===== 单次 Run 硬请求预算 =====
DEFAULT_REQUEST_BUDGET = RequestBudget(
    max_batch_requests=250,
    max_fallback_requests=40,
    max_fundamental_requests=80,
    max_event_requests=40,
    max_microcap_enrichment_requests=30,
    max_stage_duration_seconds=600.0,
    max_total_duration_seconds=1000.0,
)
