import numpy as np
import pandas as pd

from scanner.features.volume_features import volume_expansion_score
from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class VolatilityExpansionStrategy(BaseStrategy):
    """
    Volatility Expansion（TTM 波动率挤压动量释放策略）
    增强要点：
    - 除退出挤压外，明确校验 Squeeze_Momentum > 0 且 Squeeze_Momentum_Slope > 0（动量方向与加速度）；
    - 加入量能确认 (Vol_Ratio_20 >= 1.1) 与相对强度评分；
    - 返回布林带中轨 / 挤压低点 + ATR14 缓冲的真实结构止损。
    """

    def __init__(
        self,
        min_squeeze_days: int = 3,
        min_change_pct: float = 0.5,
        max_change_pct: float = 6.0,
        min_volume_ratio: float = 1.1,
        min_avg_dollar_vol: float = 10_000_000.0,
    ) -> None:
        self.min_squeeze_days = min_squeeze_days
        self.min_change_pct = min_change_pct
        self.max_change_pct = max_change_pct
        self.min_volume_ratio = min_volume_ratio
        self.min_avg_dollar_vol = min_avg_dollar_vol

        self.manifest = StrategyManifest(
            strategy_id="volatility_expansion",
            version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="volatility_expansion",
            minimum_history_days=45,
            preferred_history_days=60,
            warmup_days=20,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.BB_UPPER.value,
                    FieldKey.BB_LOWER.value,
                    FieldKey.KC_UPPER.value,
                    FieldKey.KC_LOWER.value,
                    FieldKey.SQUEEZE_ON.value,
                    FieldKey.SQUEEZE_MOMENTUM.value,
                    FieldKey.SQUEEZE_MOMENTUM_SLOPE.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                    FieldKey.VOL_RATIO_20.value,
                    FieldKey.REL_STRENGTH_SCORE.value,
                }
            ),
            required_datasets=frozenset({"ohlcv"}),
            display_name="Volatility Expansion (TTM 挤压动量释放)",
            description="Volatility Expansion：波动率收缩挤压释放 + 动量正向加速与量能确认",
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        bars = context.bars
        history_quality = (
            "full" if len(bars) >= self.manifest.preferred_history_days else "partial"
        )

        last = bars.last_row()
        prev = bars.row(-2)
        prev2 = bars.row(-3)

        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        vol_ratio_20 = last.get(FieldKey.VOL_RATIO_20.value)
        if pd.isna(avg_dv_20) or float(avg_dv_20) < self.min_avg_dollar_vol:
            return self._reject(context, ["LOW_LIQUIDITY"], history_quality=history_quality)

        sq_arr = bars.to_numpy(FieldKey.SQUEEZE_ON.value, dtype=bool)
        squeeze_count = int(np.sum(sq_arr[-11:-1]))
        if squeeze_count < self.min_squeeze_days:
            return self._reject(context, ["INSUFFICIENT_SQUEEZE_BUILDUP"], history_quality=history_quality)

        if not (bool(prev[FieldKey.SQUEEZE_ON.value]) or bool(prev2[FieldKey.SQUEEZE_ON.value])):
            return self._reject(context, ["NOT_RECENT_SQUEEZE"], history_quality=history_quality)

        today_sq = bool(last[FieldKey.SQUEEZE_ON.value])
        bb_up = float(last[FieldKey.BB_UPPER.value])
        bb_lo = float(last[FieldKey.BB_LOWER.value])
        kc_up = float(last[FieldKey.KC_UPPER.value])
        is_fired = (not today_sq) or (bb_up >= kc_up)
        if not is_fired:
            return self._reject(context, ["SQUEEZE_NOT_FIRED"], history_quality=history_quality)

        # 动量方向与加速度校验
        mom = last.get(FieldKey.SQUEEZE_MOMENTUM.value)
        slope = last.get(FieldKey.SQUEEZE_MOMENTUM_SLOPE.value)
        if pd.isna(mom) or pd.isna(slope) or float(mom) <= 0.0 or float(slope) <= 0.0:
            return self._reject(context, ["NEGATIVE_OR_DECELERATING_MOMENTUM"], history_quality=history_quality)

        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_low = float(last[FieldKey.LOW.value])
        prev_close = float(prev[FieldKey.CLOSE.value])
        bb_mid = (bb_up + bb_lo) / 2.0

        if today_close < bb_mid or prev_close <= 0:
            return self._reject(context, ["BELOW_BB_MIDLINE"], history_quality=history_quality)

        change_pct = (today_close - prev_close) / prev_close * 100.0
        if today_close <= today_open or change_pct < self.min_change_pct or change_pct > self.max_change_pct:
            return self._reject(context, ["INVALID_RELEASE_CANDLE"], history_quality=history_quality)

        vol_ratio = float(vol_ratio_20) if not pd.isna(vol_ratio_20) else 0.0
        if vol_ratio < self.min_volume_ratio:
            return self._reject(context, ["NO_VOLUME_CONFIRMATION"], history_quality=history_quality)

        atr14 = last.get(FieldKey.ATR14.value)
        atr_val = float(atr14) if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0) else today_close * 0.02

        vol_score = volume_expansion_score(vol_ratio)
        rs_raw = context.features.get(FieldKey.REL_STRENGTH_SCORE.value)
        rs_status = str(
            context.features.get(
                "rs_status", "available" if rs_raw is not None else "unavailable"
            )
        )
        rs_score = float(rs_raw) * 0.30 if rs_raw is not None else 15.0
        buildup_score = min(25.0, squeeze_count * 3.0)
        mom_score = min(20.0, change_pct * 3.0)
        total_score = round(min(100.0, vol_score + rs_score + buildup_score + mom_score), 2)

        invalidation = min(bb_mid, today_low)
        hard_floor = today_close * 0.90
        if invalidation < hard_floor:
            return self._reject(context, ["STOP_RISK_TOO_WIDE"], history_quality=history_quality)
        initial_stop = round(min(invalidation, max(hard_floor, invalidation - 0.75 * atr_val)), 2)
        risk_per_share = round(max(0.01, today_close - initial_stop), 2)
        target_price = round(today_close + 2.5 * risk_per_share, 2)
        stop_basis = f"BB Midline (${bb_mid:.2f}) / fire low - 0.75*ATR14"

        evidence = (
            Evidence("squeeze_days_10d", squeeze_count, f"{squeeze_count}/10 days squeezed"),
            Evidence("squeeze_momentum", round(float(mom), 4), f"slope={float(slope):+.4f}"),
            Evidence("vol_ratio_20", round(vol_ratio, 2), f"Change +{change_pct:.2f}%"),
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
                "buildup": round(buildup_score, 2),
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
            setup_type="squeeze_fired_accel",
            evidence=evidence,
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${today_close:.2f}",
                "Change %": f"+{change_pct:.2f}%",
                "Squeeze (10d)": f"{squeeze_count}d",
                "Vol Ratio": f"{vol_ratio:.2f}x",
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
        entry = setup.entry_reference or 0.0
        rvol_ok = snap.rvol is not None and snap.rvol >= 1.3
        return snap.last_price >= entry and rvol_ok
