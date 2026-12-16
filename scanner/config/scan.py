import os
from typing import Dict, List

from scanner.data_contract import AdjustmentMode
from scanner.models.run_manifest import RequestBudget
from strategy.microcap.penny_base_ignition import PennyBaseIgnitionStrategy
from strategy.standard.growth_compounder import QualityGrowthTrendStrategy
from strategy.standard.mean_reversion_exhaustion import MeanReversionExhaustionStrategy
from strategy.standard.new_high_breakout import MomentumBreakoutStrategy
from strategy.standard.trend_continuation import TrendContinuationStrategy
from strategy.standard.ttm_squeeze import VolatilityExpansionStrategy

# ==============================================================================
# 业务扫描配置（按 Profile 隔离：默认仅启用 5 个正交正常股策略族，仙股实验分支默认关闭）
# ==============================================================================

# 强制统一复权口径 ("auto_adjusted" | "raw")，批量/单股回退/预过滤全部共用
ADJUSTMENT_MODE: AdjustmentMode = "auto_adjusted"

# ===== 正常股默认策略族（5 个正交策略族）=====
STANDARD_STRATEGIES = [
    QualityGrowthTrendStrategy(),
    MomentumBreakoutStrategy(),
    TrendContinuationStrategy(),
    VolatilityExpansionStrategy(),
    MeanReversionExhaustionStrategy(),
]

# 向后兼容别名
EXECUTE_STRATEGIES = STANDARD_STRATEGIES

# ===== 仙股观察区（独立隔离附录，绝不混入正常股）=====
ENABLE_MICROCAP_EXPERIMENTAL: bool = (
    os.getenv("ENABLE_MICROCAP_EXPERIMENTAL", "true").lower() == "true"
)
# 观察模式：在未接入专业盘口价差/稀释增发数据源时，允许输出纯技术形态观察清单（邮件中附显眼风控警示，供人工二次核查）
MICROCAP_ADVISORY_MODE: bool = (
    os.getenv("MICROCAP_ADVISORY_MODE", "true").lower() == "true"
)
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
    max_fundamental_requests=40,
    max_event_requests=40,
    max_microcap_enrichment_requests=30,
    max_stage_duration_seconds=600.0,
    max_total_duration_seconds=1000.0,
)
