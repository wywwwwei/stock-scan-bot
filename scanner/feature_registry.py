from typing import Any, Dict, Iterable, Mapping, Optional, Set
import numpy as np
import pandas as pd

from scanner.data_contract import ReadOnlyBarView
from scanner.fields import FieldKey
from scanner.indicators import preprocess_data
from scanner.models.decision import StrategyManifest
from scanner.models.market_context import MarketContext
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)


# 明确禁止在 microcap-experimental Profile 中计算的标准股长期/成长特征
MICROCAP_DISALLOWED_FEATURES: frozenset[str] = frozenset(
    {
        FieldKey.MA200.value,
        FieldKey.RS_250D.value,
    }
)

# 字符串特征名到 FieldKey 的映射
_FIELD_BY_VALUE: Dict[str, FieldKey] = {fk.value: fk for fk in FieldKey}


from scanner.session_calendar import normalize_bar_date


def compute_relative_strength_features(
    df: pd.DataFrame,
    market_context: Optional[MarketContext],
) -> Dict[str, Any]:
    """
    计算 60/120/250 日相对基准（QQQ/SPY）超额收益与综合相对强度评分。
    严格区分“基准收益为 0.0”与“基准缺失/窗口不对齐（unavailable）”：缺基准时绝不退化为绝对动量。
    """
    result: Dict[str, Any] = {
        FieldKey.RS_60D.value: None,
        FieldKey.RS_120D.value: None,
        FieldKey.RS_250D.value: None,
        FieldKey.REL_STRENGTH_SCORE.value: None,
        "rs_status": "unavailable",
        "rs_benchmark_source": market_context.benchmark_source if market_context else "unavailable",
        "rs_windows_used": (),
    }
    if df is None or df.empty or FieldKey.CLOSE.value not in df.columns:
        return result
    if market_context is None or not market_context.benchmark_returns:
        return result

    closes = df[FieldKey.CLOSE.value].astype(float)
    n = len(closes)
    last_close = float(closes.iloc[-1])
    if np.isnan(last_close) or last_close <= 0:
        return result

    bench = market_context.benchmark_returns
    bench_dates = getattr(market_context, "benchmark_window_dates", {}) or {}
    bar_dates = [normalize_bar_date(idx) for idx in df.index] if bench_dates else []

    weighted_parts = []
    weights = []
    windows_used = []
    for window, key, w in (
        (60, FieldKey.RS_60D.value, 0.45),
        (120, FieldKey.RS_120D.value, 0.35),
        (250, FieldKey.RS_250D.value, 0.20),
    ):
        w_label = f"{window}d"
        if w_label not in bench or bench[w_label] is None:
            continue
        if n > window:
            # 若基准提供了起止交易日，核验个股窗口起止日完全对齐
            if w_label in bench_dates and bar_dates:
                b_start, b_end = bench_dates[w_label]
                if bar_dates[-window - 1] != b_start or bar_dates[-1] != b_end:
                    continue
            base = float(closes.iloc[-window - 1])
            if not np.isnan(base) and base > 0:
                stock_ret = (last_close - base) / base
                bench_ret = float(bench[w_label])
                excess = stock_ret - bench_ret
                result[key] = round(excess, 4)
                weighted_parts.append(excess * w)
                weights.append(w)
                windows_used.append(w_label)

    if weights:
        composite = sum(weighted_parts) / sum(weights)
        rs_score = max(0.0, min(100.0, 50.0 + composite * 100.0))
        result[FieldKey.REL_STRENGTH_SCORE.value] = round(rs_score, 2)
        result["rs_status"] = "available"
        result["rs_windows_used"] = tuple(windows_used)

    return result


class FeatureRegistry:
    """
    按 Profile 编译策略声明的 Feature Union，保证：
    1. 每个 Profile 内仅计算被活跃策略声明的特征；
    2. 同一窗口的指标只计算一次，不重复 rolling/concat；
    3. 禁止跨 Profile 复用不兼容特征（如 microcap 不计算 MA200 / 250d RS）。
    """

    def __init__(self, profile_id: ProfileId) -> None:
        self.profile_id = profile_id
        self.compute_count: int = 0

    def compile_required_features(
        self,
        manifests: Iterable[StrategyManifest],
    ) -> Set[str]:
        required: Set[str] = set()
        for m in manifests:
            if m.profile_id != self.profile_id:
                raise ValueError(
                    f"FeatureRegistry[{self.profile_id}] refused manifest "
                    f"{m.strategy_id} with profile_id={m.profile_id}"
                )
            for feat in m.required_features:
                if (
                    self.profile_id == MICROCAP_EXPERIMENTAL_PROFILE
                    and feat in MICROCAP_DISALLOWED_FEATURES
                ):
                    raise ValueError(
                        f"Feature '{feat}' is disallowed in profile '{self.profile_id}'"
                    )
                required.add(feat)
        return required

    def compute_for_symbol(
        self,
        bar_view: ReadOnlyBarView,
        required_features: Set[str],
        market_context: Optional[MarketContext] = None,
    ) -> tuple[ReadOnlyBarView, Dict[str, Any]]:
        """
        基于只读行情视图计算当前 Profile 所需的全部特征，返回新的 ReadOnlyBarView 与摘要特征字典。
        """
        df = bar_view.to_dataframe_copy()
        df[FieldKey.SYMBOL.value] = bar_view.symbol

        # 将声明的特征拆分为 DataFrame 指标列与截面标量特征（RS）
        indicator_fields = []
        wants_rs = False
        for feat in required_features:
            if feat in (
                FieldKey.RS_60D.value,
                FieldKey.RS_120D.value,
                FieldKey.RS_250D.value,
                FieldKey.REL_STRENGTH_SCORE.value,
            ):
                wants_rs = True
                continue
            fk = _FIELD_BY_VALUE.get(feat)
            if fk is not None:
                indicator_fields.append(fk)

        if indicator_fields:
            df = preprocess_data(df, indicator_fields)

        summary: Dict[str, Any] = {
            "profile_id": self.profile_id,
            "history_len": len(df),
            "computed_columns": tuple(df.columns),
        }

        if wants_rs and self.profile_id == STANDARD_EQUITY_PROFILE:
            rs_map = compute_relative_strength_features(df, market_context)
            summary.update(rs_map)

        self.compute_count += 1
        enriched_view = ReadOnlyBarView(
            df,
            symbol=bar_view.symbol,
            as_of_session=bar_view.as_of_session,
            adjustment_mode=bar_view.adjustment_mode,
            interval=bar_view.interval,
        )
        return enriched_view, summary
