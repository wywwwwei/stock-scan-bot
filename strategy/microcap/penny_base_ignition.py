import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import MICROCAP_EXPERIMENTAL_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class PennyBaseIgnitionStrategy(BaseStrategy):
    """
    微盘仙股实验策略（默认关闭，仅归属 microcap-experimental Profile）：
    - 强制校验 context.profile_id == 'microcap-experimental'；
    - 强制要求 MicrocapRiskSnapshot 完整且通过风险审查，缺失任意字段直接 Fail Closed；
    - 仅使用 30/70 日短周期特征，绝不请求 MA200 或 Growth 基本面；
    - 返回起爆阳线实体中轴 / 开盘价结构止损。
    """

    def __init__(
        self,
        min_price: float = 0.20,
        max_price: float = 5.00,
        max_base_amplitude: float = 0.28,
        max_ma_spread: float = 0.05,
        min_volume_ratio: float = 3.5,
        min_change_pct: float = 0.05,
        min_close_to_high_ratio: float = 0.65,
        min_dollar_volume: float = 200_000.0,
        max_spread_pct: float = 3.0,
        require_risk_snapshot: bool = True,
    ) -> None:
        self.min_price = min_price
        self.max_price = max_price
        self.max_base_amplitude = max_base_amplitude
        self.max_ma_spread = max_ma_spread
        self.min_volume_ratio = min_volume_ratio
        self.min_change_pct = min_change_pct
        self.min_close_to_high_ratio = min_close_to_high_ratio
        self.min_dollar_volume = min_dollar_volume
        self.max_spread_pct = max_spread_pct
        self.require_risk_snapshot = require_risk_snapshot

        self.manifest = StrategyManifest(
            strategy_id="penny_base_ignition",
            version="2.0.0-exp",
            profile_id=MICROCAP_EXPERIMENTAL_PROFILE,
            family="microcap_ignition",
            minimum_history_days=30,
            preferred_history_days=70,
            warmup_days=20,
            required_features=frozenset(
                {
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.CLOSE.value,
                    FieldKey.VOLUME.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA5.value,
                    FieldKey.MA10.value,
                    FieldKey.MA20.value,
                    FieldKey.ATR14.value,
                }
            ),
            required_datasets=frozenset({"ohlcv", "microcap_risk"}),
            display_name="[Experimental] Penny Base Ignition (仙股窄箱起爆)",
            description="实验性微盘低位极窄箱体放量起爆策略（仅限 microcap-experimental，风险数据缺失 Fail Closed）",
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        bars = context.bars
        history_quality = (
            "full" if len(bars) >= self.manifest.preferred_history_days else "partial"
        )

        # 风险数据门禁：严格模式 Fail Closed；观察模式若已提供风险数据仍拦截已知高危项
        risk = context.microcap_risk
        risk_verified = bool(risk is not None and risk.data_complete)
        if self.require_risk_snapshot and not risk_verified:
            missing = risk.missing_fields if risk is not None else ("ALL",)
            return self._reject(
                context,
                [f"MICROCAP_RISK_INCOMPLETE:{','.join(missing)}"],
                history_quality=history_quality,
            )
        if risk is not None and (
            risk.is_halted
            or risk.has_recent_dilution
            or risk.has_recent_reverse_split
            or risk.upcoming_event
            or (risk.bid_ask_spread_pct is not None and risk.bid_ask_spread_pct > self.max_spread_pct)
        ):
            return self._reject(
                context,
                ["MICROCAP_RISK_REJECTED"],
                history_quality=history_quality,
            )

        last = bars.last_row()
        prev = bars.row(-2)

        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_high = float(last[FieldKey.HIGH.value])
        today_low = float(last[FieldKey.LOW.value])
        today_vol = float(last[FieldKey.VOLUME.value])
        today_dv = float(last[FieldKey.DOLLAR_VOLUME.value])
        prev_close = float(prev[FieldKey.CLOSE.value])

        if today_close < self.min_price or today_close > self.max_price:
            return self._reject(context, ["PRICE_OUT_OF_MICROCAP_RANGE"], history_quality=history_quality)
        if today_dv < self.min_dollar_volume:
            return self._reject(context, ["LOW_DOLLAR_VOLUME"], history_quality=history_quality)
        if prev_close <= 0:
            return self._reject(context, ["INVALID_PREV_CLOSE"], history_quality=history_quality)

        change_pct = (today_close - prev_close) / prev_close
        if change_pct < self.min_change_pct or today_close <= today_open:
            return self._reject(context, ["INSUFFICIENT_IGNITION_GAIN"], history_quality=history_quality)

        range_span = today_high - today_low
        if range_span > 0 and (today_close - today_low) / range_span < self.min_close_to_high_ratio:
            return self._reject(context, ["WEAK_CLOSE_LOCATION"], history_quality=history_quality)

        highs_20 = bars.to_numpy(FieldKey.HIGH.value)[-21:-1]
        lows_20 = bars.to_numpy(FieldKey.LOW.value)[-21:-1]
        closes_20 = bars.to_numpy(FieldKey.CLOSE.value)[-21:-1]
        vols_20 = bars.to_numpy(FieldKey.VOLUME.value)[-21:-1]

        box_high = float(np.nanmax(highs_20))
        box_low = float(np.nanmin(lows_20))
        if np.isnan(box_high) or np.isnan(box_low) or box_low <= 0:
            return self._reject(context, ["INVALID_BASE_BOX"], history_quality=history_quality)
        box_amplitude = (box_high - box_low) / box_low
        if box_amplitude > self.max_base_amplitude:
            return self._reject(context, ["BASE_TOO_WIDE"], history_quality=history_quality)

        prev_ma5 = prev.get(FieldKey.MA5.value)
        prev_ma10 = prev.get(FieldKey.MA10.value)
        prev_ma20 = prev.get(FieldKey.MA20.value)
        if any(pd.isna(v) for v in (prev_ma5, prev_ma10, prev_ma20)):
            return self._reject(context, ["NAN_PREV_MA"], history_quality=history_quality)
        ma_min = min(float(prev_ma5), float(prev_ma10), float(prev_ma20))
        ma_max = max(float(prev_ma5), float(prev_ma10), float(prev_ma20))
        if ma_min <= 0 or (ma_max - ma_min) / ma_min > self.max_ma_spread:
            return self._reject(context, ["MA_NOT_CONVERGED"], history_quality=history_quality)

        if today_close < float(np.nanmax(closes_20)):
            return self._reject(context, ["NOT_BOX_BREAKOUT"], history_quality=history_quality)

        if (
            today_close <= float(last[FieldKey.MA5.value])
            or today_close <= float(last[FieldKey.MA10.value])
            or today_close <= float(last[FieldKey.MA20.value])
        ):
            return self._reject(context, ["NOT_ABOVE_SHORT_MAS"], history_quality=history_quality)

        vol_20_mean = float(np.nanmean(vols_20))
        if np.isnan(vol_20_mean) or vol_20_mean <= 0:
            return self._reject(context, ["INVALID_AVG_VOL"], history_quality=history_quality)
        vol_ratio = today_vol / vol_20_mean
        if vol_ratio < self.min_volume_ratio:
            return self._reject(context, ["INSUFFICIENT_VOL_SPIKE"], history_quality=history_quality)

        # 仙股专属独立评分
        total_score = round(
            min(100.0, min(50.0, change_pct * 200.0) + min(50.0, vol_ratio * 8.0)),
            2,
        )

        # 真实起爆 K 线结构止损（确保 initial_stop <= invalidation）
        body_mid = (today_open + today_close) / 2.0
        invalidation = min(body_mid, max(today_open, box_high))
        hard_floor = today_close * 0.88
        raw_stop = min(today_open, invalidation)
        initial_stop = round(min(invalidation, max(hard_floor, raw_stop)), 4)
        risk_per_share = round(max(0.005, today_close - initial_stop), 4)
        target_price = round(today_close + 2.5 * risk_per_share, 4)
        stop_basis = f"Ignition candle open (${today_open:.3f}) / midpoint"

        if risk_verified and risk is not None:
            risk_ev = Evidence(
                "bid_ask_spread_pct",
                risk.bid_ask_spread_pct,
                f"float={risk.free_float:,.0f}",
            )
            spread_disp = f"{risk.bid_ask_spread_pct:.2f}%"
        else:
            risk_ev = Evidence(
                "risk_data_status",
                "unverified",
                "未接入价差/稀释/停牌风控数据，请人工核查",
            )
            spread_disp = "未核查"

        evidence = (
            Evidence("change_pct", round(change_pct * 100.0, 2), f"+{change_pct*100:.2f}%"),
            Evidence("vol_ratio_20d", round(vol_ratio, 2), f"{vol_ratio:.1f}x avg volume"),
            Evidence("base_amplitude", round(box_amplitude * 100.0, 2), f"{box_amplitude*100:.1f}%"),
            risk_ev,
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
                "ignition_gain": round(min(50.0, change_pct * 200.0), 2),
                "volume_spike": round(min(50.0, vol_ratio * 8.0), 2),
            },
            total_score=total_score,
            entry_reference=round(today_close, 4),
            invalidation_level=round(invalidation, 4),
            initial_stop=initial_stop,
            target_price=target_price,
            risk_per_share=risk_per_share,
            stop_basis=stop_basis,
            history_quality=history_quality,
            setup_type="microcap_base_ignition",
            evidence=evidence,
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${today_close:.3f}",
                "Change %": f"+{change_pct * 100:.2f}%",
                "Vol Ratio": f"{vol_ratio:.1f}x",
                "Spread %": spread_disp,
                "Score": f"{total_score:.1f}",
            },
        )

    def _is_intraday_triggered(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> bool:
        # 仙股盘中触发必须再次核查风险快照（停牌、价差与事件）
        if context.microcap_risk is None or not context.microcap_risk.data_complete:
            return False
        if (
            context.microcap_risk.is_halted
            or context.microcap_risk.upcoming_event
            or (context.microcap_risk.bid_ask_spread_pct or 99.0) > self.max_spread_pct
        ):
            return False
        snap = context.snapshot
        if snap is None or snap.rvol is None or snap.rvol < 2.0:
            return False
        return snap.vwap is not None and snap.last_price >= snap.vwap
