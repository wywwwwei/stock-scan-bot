import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import MICROCAP_FLAG_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class MicrocapPostSurgeFlagStrategy(BaseStrategy):
    """
    Microcap Post-Surge Tight Flag（微盘暴涨后缩量强势旗形二次启动策略）
    仅归属 microcap-flag Profile（市值 $50M ~ $300M，股价 $0.20 ~ $5.00）：
    - 避免在首日暴涨后次日开盘盲目追高接盘，也严禁使用低价区抄底逻辑；
    - 要求近 4~8 个交易日内出现过 >=25% 的主力脉冲拉升，随后连续 3 日缩量横盘（均量 <= 峰值 45%）
      且收盘稳守涨幅 60% 以上，今日温和收阳（0% ~ +8%）二次启动，过滤一日游出货盘；
    - 严格模式强制校验 MicrocapRiskSnapshot（Fail Closed）；观察模式在独立附录中附醒目风险警示。
    """

    def __init__(
        self,
        min_price: float = 0.20,
        max_price: float = 5.00,
        min_avg_dollar_vol: float = 200_000.0,
        min_today_dollar_vol: float = 150_000.0,
        min_surge_pct: float = 0.25,
        min_hold_retracement: float = 0.60,
        max_vol_contraction_ratio: float = 0.45,
        max_today_change_pct: float = 0.08,
        max_spread_pct: float = 3.0,
        require_risk_snapshot: bool = True,
    ) -> None:
        self.min_price = min_price
        self.max_price = max_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.min_today_dollar_vol = min_today_dollar_vol
        self.min_surge_pct = min_surge_pct
        self.min_hold_retracement = min_hold_retracement
        self.max_vol_contraction_ratio = max_vol_contraction_ratio
        self.max_today_change_pct = max_today_change_pct
        self.max_spread_pct = max_spread_pct
        self.require_risk_snapshot = require_risk_snapshot

        self.manifest = StrategyManifest(
            strategy_id="microcap_post_surge_flag",
            version="3.0.0-exp",
            profile_id=MICROCAP_FLAG_PROFILE,
            family="microcap_flag",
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
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                    FieldKey.ATR14.value,
                }
            ),
            required_datasets=frozenset({"ohlcv", "microcap_risk"}),
            display_name="[Observation] Microcap Post-Surge Flag (微盘强势旗形)",
            description="微盘（$50M~$300M）脉冲拉升 >=25% 后 3 日缩量稳守涨幅 >=60% 的二次启动观察",
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        bars = context.bars
        history_quality = (
            "full" if len(bars) >= self.manifest.preferred_history_days else "partial"
        )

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
            risk.is_halted is True
            or risk.has_recent_dilution is True
            or risk.has_recent_reverse_split is True
            or risk.upcoming_event is True
            or (
                risk.bid_ask_spread_pct is not None
                and "bid_ask_spread_pct" not in risk.invalid_fields
                and float(risk.bid_ask_spread_pct) > self.max_spread_pct
            )
        ):
            return self._reject(context, ["MICROCAP_RISK_REJECTED"], history_quality=history_quality)

        last = bars.last_row()
        prev = bars.row(-2)
        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_dv = float(last[FieldKey.DOLLAR_VOLUME.value])
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        prev_close = float(prev[FieldKey.CLOSE.value])

        if today_close < self.min_price or today_close > self.max_price:
            return self._reject(context, ["PRICE_OUT_OF_MICROCAP_RANGE"], history_quality=history_quality)
        if pd.isna(avg_dv_20) or float(avg_dv_20) < self.min_avg_dollar_vol or today_dv < self.min_today_dollar_vol:
            return self._reject(context, ["LOW_DOLLAR_VOLUME"], history_quality=history_quality)
        if prev_close <= 0:
            return self._reject(context, ["INVALID_PREV_CLOSE"], history_quality=history_quality)

        change_pct = (today_close - prev_close) / prev_close
        if today_close <= today_open or change_pct < 0.0 or change_pct > self.max_today_change_pct:
            return self._reject(context, ["INVALID_FLAG_CONTINUATION_CANDLE"], history_quality=history_quality)

        lows = bars.to_numpy(FieldKey.LOW.value)
        highs = bars.to_numpy(FieldKey.HIGH.value)
        closes = bars.to_numpy(FieldKey.CLOSE.value)
        vols = bars.to_numpy(FieldKey.VOLUME.value)

        # 前置脉冲段：[-13..-4] 为起爆前低点，[-9..-3] 为脉冲高点与峰值成交量
        pre_low = float(np.nanmin(lows[-13:-3]))
        surge_high = float(np.nanmax(highs[-9:-2]))
        surge_peak_vol = float(np.nanmax(vols[-9:-2]))
        if np.isnan(pre_low) or np.isnan(surge_high) or pre_low <= 0 or surge_peak_vol <= 0:
            return self._reject(context, ["INVALID_SURGE_WINDOW"], history_quality=history_quality)

        surge_pct = (surge_high - pre_low) / pre_low
        if surge_pct < self.min_surge_pct:
            return self._reject(context, ["NO_PRIOR_SURGE"], history_quality=history_quality)

        # 近 3 日强势缩量横盘：收盘均稳守涨幅 >= 60%，且均量萎缩至脉冲峰值的 <= 45%
        hold_floor = pre_low + self.min_hold_retracement * (surge_high - pre_low)
        recent_min_close = float(np.nanmin(closes[-3:]))
        recent_avg_vol = float(np.nanmean(vols[-3:]))
        if recent_min_close < hold_floor:
            return self._reject(context, ["FAILED_FLAG_RETENTION"], history_quality=history_quality)

        vol_contraction = recent_avg_vol / surge_peak_vol
        if vol_contraction > self.max_vol_contraction_ratio:
            return self._reject(context, ["INSUFFICIENT_VOLUME_DRYUP"], history_quality=history_quality)

        retention_ratio = (recent_min_close - pre_low) / max(1e-6, surge_high - pre_low)
        surge_score = min(40.0, surge_pct * 80.0)
        dryup_score = min(35.0, max(0.0, (self.max_vol_contraction_ratio - vol_contraction) / 0.35 * 35.0 + 10.0))
        retention_score = min(25.0, max(0.0, (retention_ratio - 0.55) / 0.35 * 25.0))
        total_score = round(min(100.0, surge_score + dryup_score + retention_score), 2)

        recent_low_3 = float(np.nanmin(lows[-3:]))
        hard_floor = today_close * 0.88
        invalidation = max(hard_floor, min(recent_low_3, hold_floor))
        initial_stop = round(min(invalidation, max(hard_floor, invalidation * 0.99)), 4)
        risk_per_share = round(max(0.005, today_close - initial_stop), 4)
        target_price = round(today_close * 1.35, 4)
        stop_basis = f"Flag 3d low / 60% retention (${invalidation:.3f}, hard -12%)"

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
            Evidence("prior_surge_pct", round(surge_pct * 100.0, 1), f"+{surge_pct*100:.1f}% impulse"),
            Evidence("flag_vol_ratio", round(vol_contraction, 2), f"{vol_contraction*100:.0f}% of peak vol"),
            Evidence("gain_retention", round(retention_ratio * 100.0, 1), f"held {retention_ratio*100:.0f}% of surge"),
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
                "prior_surge": round(surge_score, 2),
                "volume_dryup": round(dryup_score, 2),
                "gain_retention": round(retention_score, 2),
            },
            total_score=total_score,
            entry_reference=round(today_close, 4),
            invalidation_level=round(invalidation, 4),
            initial_stop=initial_stop,
            target_price=target_price,
            risk_per_share=risk_per_share,
            stop_basis=stop_basis,
            history_quality=history_quality,
            setup_type="microcap_post_surge_flag",
            evidence=evidence,
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${today_close:.3f}",
                "Prior Surge": f"+{surge_pct*100:.1f}%",
                "Flag Vol": f"{vol_contraction*100:.0f}%",
                "Spread %": spread_disp,
                "Score": f"{total_score:.1f}",
            },
        )

    def _is_intraday_triggered(
        self,
        setup: StrategyDecision,
        context: IntradayStrategyContext,
    ) -> bool:
        if context.microcap_risk is None or not context.microcap_risk.data_complete:
            return False
        if (
            context.microcap_risk.is_halted is True
            or context.microcap_risk.upcoming_event is True
            or (context.microcap_risk.bid_ask_spread_pct or 99.0) > self.max_spread_pct
        ):
            return False
        snap = context.snapshot
        if snap is None or snap.rvol is None or snap.rvol < 1.5:
            return False
        return snap.vwap is not None and snap.last_price >= snap.vwap
