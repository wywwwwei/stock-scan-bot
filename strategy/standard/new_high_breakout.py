import numpy as np
import pandas as pd

from scanner.features.volume_features import volume_expansion_score
from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class MomentumBreakoutStrategy(BaseStrategy):
    """
    Momentum Breakout（主升趋势新高突破策略）
    核心特性：
    - minimum_history_days=61 / preferred_history_days=251，60~250 日次新股可正常进入 ATH 分支；
    - 吸收量能扩张特征 (VOL_RATIO_50) 与相对强度 (REL_STRENGTH_SCORE) 评分；
    - 加入跳空过度追高过滤 (max_gap_pct)；
    - 返回真实平台颈线/突破低点 + ATR 缓冲止损。
    """

    def __init__(
        self,
        min_change_pct: float = 2.0,
        min_volume_ratio: float = 1.5,
        min_avg_dollar_vol: float = 10_000_000.0,
        max_lookback_days: int = 250,
        max_gap_pct: float = 10.0,
    ) -> None:
        self.min_change_pct = min_change_pct
        self.min_volume_ratio = min_volume_ratio
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.max_lookback_days = max_lookback_days
        self.max_gap_pct = max_gap_pct

        self.manifest = StrategyManifest(
            strategy_id="momentum_breakout",
            version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="momentum_breakout",
            minimum_history_days=61,
            preferred_history_days=251,
            warmup_days=50,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_50.value,
                    FieldKey.VOL_RATIO_50.value,
                    FieldKey.REL_STRENGTH_SCORE.value,
                }
            ),
            required_datasets=frozenset({"ohlcv"}),
            display_name="Momentum Breakout (52周/ATH 放量突破)",
            description="Momentum Breakout：52周或次新股 ATH 平台放量突破 + 相对强度确认",
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        bars = context.bars
        history_len = len(bars) - 1
        history_quality = (
            "full" if len(bars) >= self.manifest.preferred_history_days else "partial"
        )
        long_history_verified = context.features.get("long_history_verified", True)
        if len(bars) < self.manifest.preferred_history_days and long_history_verified is False:
            return self._reject(
                context,
                ["LONG_HISTORY_UNVERIFIED"],
                history_quality="partial",
            )

        last = bars.last_row()
        prev = bars.row(-2)

        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_high = float(last[FieldKey.HIGH.value])
        today_low = float(last[FieldKey.LOW.value])
        prev_close = float(prev[FieldKey.CLOSE.value])
        today_dv = float(last[FieldKey.DOLLAR_VOLUME.value])
        avg_dv_50 = last.get(FieldKey.AVG_DOLLAR_VOL_50.value)
        vol_ratio_50 = last.get(FieldKey.VOL_RATIO_50.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, prev_close, avg_dv_50, vol_ratio_50)) or prev_close <= 0:
            return self._reject(context, ["NAN_VALUES"], history_quality=history_quality)

        if float(avg_dv_50) < self.min_avg_dollar_vol:
            return self._reject(context, ["LOW_LIQUIDITY"], history_quality=history_quality)

        change_pct = (today_close - prev_close) / prev_close * 100.0
        gap_pct = (today_open - prev_close) / prev_close * 100.0
        if gap_pct > self.max_gap_pct:
            return self._reject(context, ["EXCESSIVE_GAP_RISK"], history_quality=history_quality)
        if change_pct < self.min_change_pct or today_close <= today_open:
            return self._reject(context, ["WEAK_CANDLE"], history_quality=history_quality)

        # 收盘落于日内振幅上 25%
        candle_range = today_high - today_low
        if candle_range > 0 and today_close < today_low + candle_range * 0.75:
            return self._reject(context, ["UPPER_WICK_REJECTION"], history_quality=history_quality)

        vol_ratio = float(vol_ratio_50)
        if vol_ratio < self.min_volume_ratio:
            return self._reject(context, ["INSUFFICIENT_VOLUME_EXPANSION"], history_quality=history_quality)

        lookback_high = min(self.max_lookback_days, history_len)
        closes_hist = bars.to_numpy(FieldKey.CLOSE.value)[:-1][-lookback_high:]
        highs_hist = bars.to_numpy(FieldKey.HIGH.value)[:-1][-lookback_high:]

        past_max_close = float(np.nanmax(closes_hist))
        past_max_high = float(np.nanmax(highs_hist))
        if np.isnan(past_max_close) or np.isnan(past_max_high):
            return self._reject(context, ["NAN_PRIOR_HIGH"], history_quality=history_quality)

        if not (today_close > past_max_close and today_high >= past_max_high):
            return self._reject(context, ["NOT_NEW_HIGH"], history_quality=history_quality)

        breakout_type = (
            "52-Week High" if lookback_high >= 240 else f"ATH ({lookback_high}d)"
        )
        setup_type = "52w_high_breakout" if lookback_high >= 240 else "ath_young_breakout"

        # 统一评分：涨幅动能 + 量能扩张特征 + 相对强度
        vol_score = volume_expansion_score(vol_ratio)
        rs_raw = context.features.get(FieldKey.REL_STRENGTH_SCORE.value)
        rs_status = str(
            context.features.get(
                "rs_status", "available" if rs_raw is not None else "unavailable"
            )
        )
        rs_score = float(rs_raw) * 0.35 if rs_raw is not None else 17.5
        mom_score = min(35.0, change_pct * 4.0)
        total_score = round(min(100.0, vol_score + rs_score + mom_score), 2)

        # 真实结构失效位：突破平台颈线 / 当日突破阳线低点 + 0.75*ATR14 缓冲（-12% 硬上限）
        atr_val = float(atr14) if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0) else today_close * 0.025
        invalidation = min(past_max_high, today_low)
        hard_floor = today_close * 0.88
        if invalidation < hard_floor:
            return self._reject(context, ["STOP_RISK_TOO_WIDE"], history_quality=history_quality)
        initial_stop = round(min(invalidation, max(hard_floor, invalidation - 0.75 * atr_val)), 2)
        risk_per_share = round(max(0.01, today_close - initial_stop), 2)
        target_price = round(today_close + 2.5 * risk_per_share, 2)
        stop_basis = f"Breakout pivot (${past_max_high:.2f}) / low - 0.75*ATR14"

        evidence = (
            Evidence("breakout_type", breakout_type, f"lookback={lookback_high}d"),
            Evidence("prior_high_pivot", round(past_max_high, 2), f"Close {today_close:.2f} > {past_max_close:.2f}"),
            Evidence("vol_ratio_50d", round(vol_ratio, 2), f"DollarVol=${today_dv:,.0f}"),
            Evidence("change_pct", round(change_pct, 2), f"+{change_pct:.2f}%"),
            Evidence(
                "rel_strength_status",
                rs_status,
                f"RS={round(float(rs_raw), 1)}" if rs_raw is not None else "benchmark unavailable",
            ),
            Evidence("atr14", round(atr_val, 3), stop_basis),
        )

        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version=self.manifest.version,
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=True,
            score_components={
                "momentum": round(mom_score, 2),
                "volume_expansion": round(vol_score, 2),
                "relative_strength": round(rs_score, 2),
            },
            total_score=total_score,
            entry_reference=round(today_close, 2),
            invalidation_level=round(invalidation, 2),
            initial_stop=initial_stop,
            target_price=target_price,
            risk_per_share=risk_per_share,
            stop_basis=stop_basis,
            history_quality=history_quality,
            setup_type=setup_type,
            evidence=evidence,
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${today_close:.2f}",
                "Change %": f"+{change_pct:.2f}%",
                "Vol Ratio (50d)": f"{vol_ratio:.2f}x",
                "Breakout Type": breakout_type,
                "History": history_quality,
                "Score": f"{total_score:.1f}",
            },
        )

    def _is_intraday_triggered(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> bool:
        snap = context.snapshot
        if snap is None:
            return False
        pivot = setup.entry_reference or 0.0
        rvol_ok = snap.rvol is not None and snap.rvol >= 1.3
        above_orh = snap.opening_range_high is None or snap.last_price >= snap.opening_range_high
        return snap.last_price >= pivot and above_orh and rvol_ok
