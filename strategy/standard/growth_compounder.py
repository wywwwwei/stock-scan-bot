from typing import Dict, Tuple
import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class QualityGrowthTrendStrategy(BaseStrategy):
    """
    Quality Growth Trend（高质量成长趋势复利策略）
    核心特性：
    - 拆分为 minimum_history_days=60 / preferred_history_days=210，使年轻股票 MA20 > MA50 分支真正可达；
    - 策略内零网络/零文件 I/O，只消费 FundamentalsProvider 注入的只读 FundamentalSnapshot；
    - 输出真实结构化失效位、ATR 缓冲止损与完整 Evidence。
    """

    def __init__(
        self,
        min_market_cap: float = 2_000_000_000.0,
        min_rev_growth: float = 0.15,
        min_roe: float = 0.12,
        min_eps_growth: float = 0.15,
        min_op_margin: float = 0.05,
        min_avg_dollar_vol: float = 5_000_000.0,
    ) -> None:
        self.min_market_cap = min_market_cap
        self.min_rev_growth = min_rev_growth
        self.min_roe = min_roe
        self.min_eps_growth = min_eps_growth
        self.min_op_margin = min_op_margin
        self.min_avg_dollar_vol = min_avg_dollar_vol

        self.manifest = StrategyManifest(
            strategy_id="quality_growth_trend",
            version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="quality_growth",
            minimum_history_days=60,
            preferred_history_days=210,
            warmup_days=50,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA20.value,
                    FieldKey.MA50.value,
                    FieldKey.MA200.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                    FieldKey.VOL_RATIO_20.value,
                    FieldKey.REL_STRENGTH_SCORE.value,
                }
            ),
            required_datasets=frozenset({"ohlcv", "fundamentals"}),
            display_name="Quality Growth Trend (价值成长趋势)",
            description="Quality Growth Trend：高质量基本面成长 + Stage 2 趋势通道与相对强度",
        )

    def passes_technical_gate(
        self,
        context: DailyStrategyContext,
    ) -> Tuple[bool, str, Dict[str, float]]:
        """
        纯技术面门禁（供 Stage 3 决定哪些候选需要请求基本面数据）。
        """
        bars = context.bars
        if bars is None or len(bars) < self.manifest.minimum_history_days:
            return False, "INSUFFICIENT_HISTORY", {}

        last = bars.last_row()
        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_low = float(last[FieldKey.LOW.value])
        today_high = float(last[FieldKey.HIGH.value])
        today_ma20 = last.get(FieldKey.MA20.value)
        today_ma50 = last.get(FieldKey.MA50.value)
        today_ma200 = last.get(FieldKey.MA200.value)
        today_dv = float(last[FieldKey.DOLLAR_VOLUME.value])
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_ma20, today_ma50, avg_dv_20)):
            return False, "NAN_TECHNICAL_FEATURES", {}

        if float(avg_dv_20) < self.min_avg_dollar_vol:
            return False, "LOW_LIQUIDITY", {}

        # Stage 2 趋势结构（仅当长历史已核验且确属次新股时走 MA20 > MA50 分支，绝不将长数据缺失伪装为次新）
        if today_close <= float(today_ma50):
            return False, "BELOW_MA50", {}

        long_history_verified = context.features.get("long_history_verified", True)
        has_ma200 = (len(bars) >= 200) and (today_ma200 is not None) and (not pd.isna(today_ma200))
        if has_ma200:
            if float(today_ma50) < float(today_ma200):
                return False, "MA50_BELOW_MA200", {}
        else:
            if long_history_verified is False:
                return False, "LONG_HISTORY_UNVERIFIED", {}
            if float(today_ma20) < float(today_ma50):
                return False, "YOUNG_STOCK_MA20_BELOW_MA50", {}

        # 距区间高点 <= 20%
        highs = bars.to_numpy(FieldKey.HIGH.value)
        lookback_high = highs[-min(250, len(highs)) :]
        high_52w = float(np.nanmax(lookback_high))
        if np.isnan(high_52w) or high_52w <= 0:
            return False, "INVALID_HIGH_52W", {}
        dist_from_high = (high_52w - today_close) / high_52w
        if dist_from_high > 0.20:
            return False, "TOO_FAR_FROM_HIGH", {}

        # 双买点结构
        closes = bars.to_numpy(FieldKey.CLOSE.value)
        prev_20_close_max = float(np.nanmax(closes[-21:-1]))
        vol_ratio = today_dv / float(avg_dv_20) if float(avg_dv_20) > 0 else 0.0
        is_breakout = (today_close >= prev_20_close_max) and (vol_ratio >= 1.2)

        ma50_f = float(today_ma50)
        touch_ma50 = abs(today_low - ma50_f) / ma50_f <= 0.025
        held_ma50 = today_close >= ma50_f
        is_pullback = (
            touch_ma50
            and held_ma50
            and (vol_ratio <= 0.85)
            and (today_close >= today_open)
        )

        if not (is_breakout or is_pullback):
            return False, "NO_ENTRY_SETUP", {}

        setup_type = "stage2_breakout" if is_breakout else "ma50_pullback"
        atr_val = float(atr14) if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0) else today_close * 0.025
        return (
            True,
            setup_type,
            {
                "today_close": today_close,
                "today_low": today_low,
                "today_high": today_high,
                "ma20": float(today_ma20),
                "ma50": ma50_f,
                "has_ma200": 1.0 if has_ma200 else 0.0,
                "high_52w": high_52w,
                "dist_from_high": dist_from_high,
                "prev_20_close_max": prev_20_close_max,
                "vol_ratio": vol_ratio,
                "avg_dv_20": float(avg_dv_20),
                "atr14": atr_val,
            },
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        history_quality = (
            "full"
            if len(context.bars) >= self.manifest.preferred_history_days
            else "partial"
        )

        tech_ok, setup_or_reason, stats = self.passes_technical_gate(context)
        if not tech_ok:
            return self._reject(context, [setup_or_reason], history_quality=history_quality)

        fund = context.fundamentals
        if fund is None:
            return self._reject(context, ["MISSING_FUNDAMENTALS"], history_quality=history_quality)

        # 基本面门禁（区分字段缺失与已知未达标，绝不将缺失值伪造为 0）
        if fund.market_cap is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:market_cap"], history_quality=history_quality)
        if fund.market_cap < self.min_market_cap:
            return self._reject(context, ["MARKET_CAP_TOO_SMALL"], history_quality=history_quality)

        if fund.rev_growth is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:rev_growth"], history_quality=history_quality)
        if fund.rev_growth < self.min_rev_growth:
            return self._reject(context, ["LOW_REV_GROWTH"], history_quality=history_quality)

        roe_ok = fund.roe is not None and fund.roe >= self.min_roe
        eps_ok = fund.eps_growth is not None and fund.eps_growth >= self.min_eps_growth
        if not (roe_ok or eps_ok):
            if fund.roe is None or fund.eps_growth is None:
                missing_pair = [
                    name
                    for name, val in (("roe", fund.roe), ("eps_growth", fund.eps_growth))
                    if val is None
                ]
                return self._reject(
                    context,
                    [f"MISSING_FUNDAMENTAL_FIELD:{','.join(missing_pair)}"],
                    history_quality=history_quality,
                )
            return self._reject(context, ["LOW_ROE_AND_EPS_GROWTH"], history_quality=history_quality)

        if fund.op_margin is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:op_margin"], history_quality=history_quality)
        if fund.op_margin < self.min_op_margin:
            return self._reject(context, ["LOW_OP_MARGIN"], history_quality=history_quality)

        if fund.fcf is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:fcf"], history_quality=history_quality)
        if fund.fcf <= 0:
            return self._reject(context, ["NON_POSITIVE_FCF"], history_quality=history_quality)

        # 评分拆解（确定性）
        eps_for_score = fund.eps_growth if fund.eps_growth is not None else 0.0
        roe_for_score = fund.roe if fund.roe is not None else 0.0
        growth_score = (
            min(fund.rev_growth * 100.0, 100.0) * 0.25
            + min(max(eps_for_score, 0.0) * 100.0, 100.0) * 0.15
            + min(max(roe_for_score, 0.0) * 100.0, 80.0) * 0.20
            + min(max(fund.op_margin, 0.0) * 100.0, 60.0) * 0.10
        )
        rs_raw = context.features.get(FieldKey.REL_STRENGTH_SCORE.value)
        rs_status = str(
            context.features.get(
                "rs_status", "available" if rs_raw is not None else "unavailable"
            )
        )
        rs_score = float(rs_raw) * 0.20 if rs_raw is not None else 10.0
        trend_score = (1.0 - stats["dist_from_high"]) * 15.0
        total_score = round(min(100.0, growth_score + rs_score + trend_score), 2)

        # 真实结构失效位 + ATR 缓冲止损
        entry = stats["today_close"]
        atr = stats["atr14"]
        if setup_or_reason == "stage2_breakout":
            invalidation = min(stats["today_low"], stats["ma20"])
            stop_basis = "Breakout low / MA20 - 0.5*ATR14 (capped at -7%)"
        else:
            invalidation = min(stats["today_low"], stats["ma50"])
            stop_basis = "MA50 structural support - 0.5*ATR14 (capped at -7%)"

        raw_stop = invalidation - 0.5 * atr
        hard_floor = entry * 0.93
        if invalidation < hard_floor:
            invalidation = hard_floor
            stop_basis = f"Hard -7% stop (${hard_floor:.2f})"
            initial_stop = round(hard_floor, 2)
        else:
            initial_stop = round(min(invalidation, max(hard_floor, min(raw_stop, entry * 0.985))), 2)
        risk_per_share = round(max(0.01, entry - initial_stop), 2)
        target_price = round(entry + 3.0 * risk_per_share, 2)

        cap_str = (
            f"${fund.market_cap / 1e9:.1f}B"
            if fund.market_cap >= 1e9
            else f"${fund.market_cap / 1e6:.1f}M"
        )
        setup_label = (
            "Stage 2 放量突破" if setup_or_reason == "stage2_breakout" else "MA50 缩量企稳回踩"
        )

        roe_ev = (
            Evidence("roe", round(fund.roe, 4), f"{fund.roe*100:.1f}%")
            if fund.roe is not None
            else Evidence("roe", "N/A", "missing (passed via EPS growth)")
        )
        evidence = (
            Evidence("setup_type", setup_or_reason, setup_label),
            Evidence("history_quality", history_quality, f"bars={len(context.bars)}"),
            Evidence("rev_growth", round(fund.rev_growth, 4), f"{fund.rev_growth*100:+.1f}%"),
            roe_ev,
            Evidence("ma50", round(stats["ma50"], 2), f"Close > MA50 ({stats['ma50']:.2f})"),
            Evidence(
                "rel_strength_status",
                rs_status,
                f"RS={round(float(rs_raw), 1)}" if rs_raw is not None else "benchmark unavailable",
            ),
            Evidence("atr14", round(atr, 3), stop_basis),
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
                "fundamental_growth": round(growth_score, 2),
                "relative_strength": round(rs_score, 2),
                "trend_structure": round(trend_score, 2),
            },
            total_score=total_score,
            entry_reference=round(entry, 2),
            invalidation_level=round(invalidation, 2),
            initial_stop=initial_stop,
            target_price=target_price,
            risk_per_share=risk_per_share,
            stop_basis=stop_basis,
            history_quality=history_quality,
            setup_type=setup_or_reason,
            evidence=evidence,
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${entry:.2f}",
                "Setup": setup_label,
                "Score": f"{total_score:.1f}",
                "Rev Growth": f"{fund.rev_growth * 100:+.1f}%",
                "ROE": f"{fund.roe * 100:.1f}%" if fund.roe is not None else "N/A",
                "Market Cap": cap_str,
                "History": history_quality,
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
        # 突破 D-1 枢轴位，或回踩后重新站上 VWAP
        if setup.setup_type == "stage2_breakout":
            pivot = setup.entry_reference or 0.0
            return snap.last_price >= pivot and (snap.vwap is None or snap.last_price >= snap.vwap)
        return (snap.vwap is not None and snap.last_price >= snap.vwap) or snap.minute_higher_low
