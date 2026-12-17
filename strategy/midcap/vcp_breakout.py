from typing import Dict, Tuple
import numpy as np
import pandas as pd

from scanner.features.fundamental_rules import evaluate_midcap_growth_fundamentals
from scanner.features.volume_features import volume_expansion_score
from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import MIDCAP_GROWTH_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class MidcapVcpBreakoutStrategy(BaseStrategy):
    """
    Mid-Cap VCP Volatility Contraction Breakout（中市值业绩驱动波动收缩主升突破策略）
    仅归属 midcap-growth Profile（市值 $2B ~ $15B，仅在 bull_attack / overbought_caution 放行）：
    - Stage 2 多头结构（Close > MA50 > MA200，距 52 周高点 <= 15%）+ 强相对强度（RS60 >= +5%）；
    - 典型 VCP 波动收敛（近 10 日振幅 <= 12% 且低于近 30 日振幅的 65%）；
    - 放量阳线突破近 20 日收盘平台 + 业绩/盈利/预期改善硬门槛；
    - 宽初始结构止损（上限 -10%）+ 跌破 MA50 趋势跟踪离场，骑乘主升浪而非短线洗出。
    """

    def __init__(
        self,
        min_market_cap: float = 2_000_000_000.0,
        max_market_cap: float = 15_000_000_000.0,
        min_price: float = 5.0,
        min_avg_dollar_vol: float = 10_000_000.0,
        max_dist_from_high: float = 0.15,
        max_range_10d_pct: float = 0.12,
        max_contraction_ratio: float = 0.65,
        min_volume_ratio: float = 1.30,
        min_rs_60d: float = 0.05,
        hard_stop_pct: float = 0.10,
    ) -> None:
        self.min_market_cap = min_market_cap
        self.max_market_cap = max_market_cap
        self.min_price = min_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.max_dist_from_high = max_dist_from_high
        self.max_range_10d_pct = max_range_10d_pct
        self.max_contraction_ratio = max_contraction_ratio
        self.min_volume_ratio = min_volume_ratio
        self.min_rs_60d = min_rs_60d
        self.hard_stop_pct = hard_stop_pct

        self.manifest = StrategyManifest(
            strategy_id="midcap_vcp_breakout",
            version="3.0.0",
            profile_id=MIDCAP_GROWTH_PROFILE,
            family="midcap_vcp",
            minimum_history_days=60,
            preferred_history_days=251,
            warmup_days=50,
            required_features=frozenset(
                {
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.CLOSE.value,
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
            display_name="Mid-Cap VCP Breakout (中盘业绩 VCP 突破)",
            description="中市值成长股（$2B~$15B）Stage 2 波动收缩放量突破 + 业绩/预期改善门禁",
        )

    def passes_technical_gate(
        self,
        context: DailyStrategyContext,
    ) -> Tuple[bool, str, Dict[str, float]]:
        bars = context.bars
        if bars is None or len(bars) < self.manifest.minimum_history_days:
            return False, "INSUFFICIENT_HISTORY", {}

        if (
            len(bars) < 200
            and context.features.get("long_history_verified") is False
        ):
            return False, "LONG_HISTORY_UNVERIFIED", {}

        last = bars.last_row()
        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_low = float(last[FieldKey.LOW.value])
        ma20 = last.get(FieldKey.MA20.value)
        ma50 = last.get(FieldKey.MA50.value)
        ma200 = last.get(FieldKey.MA200.value)
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        vol_ratio_20 = last.get(FieldKey.VOL_RATIO_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_open, ma20, ma50, avg_dv_20, vol_ratio_20)):
            return False, "NAN_TECHNICAL_FEATURES", {}

        if today_close < self.min_price or float(avg_dv_20) < self.min_avg_dollar_vol:
            return False, "LOW_PRICE_OR_LIQUIDITY", {}

        ma20_f, ma50_f = float(ma20), float(ma50)
        if today_close <= ma50_f:
            return False, "BELOW_MA50", {}

        has_ma200 = (len(bars) >= 200) and (ma200 is not None) and (not pd.isna(ma200))
        if has_ma200:
            if ma50_f < float(ma200):
                return False, "MA50_BELOW_MA200", {}
        elif ma20_f < ma50_f:
            return False, "YOUNG_STOCK_MA20_BELOW_MA50", {}

        # 距 52 周高点 <= 15%
        highs = bars.to_numpy(FieldKey.HIGH.value)
        lows = bars.to_numpy(FieldKey.LOW.value)
        closes = bars.to_numpy(FieldKey.CLOSE.value)
        high_52w = float(np.nanmax(highs[:-1][-min(250, len(highs) - 1) :]))
        if np.isnan(high_52w) or high_52w <= 0:
            return False, "INVALID_HIGH_52W", {}
        dist_high = (high_52w - today_close) / high_52w
        if dist_high > self.max_dist_from_high:
            return False, "TOO_FAR_FROM_52W_HIGH", {}

        # VCP 波动收敛：近 10 日箱体振幅显著小于近 30 日振幅
        r10 = (float(np.nanmax(highs[-11:-1])) - float(np.nanmin(lows[-11:-1]))) / today_close
        r30 = (float(np.nanmax(highs[-31:-1])) - float(np.nanmin(lows[-31:-1]))) / today_close
        if r30 <= 0 or r10 > self.max_range_10d_pct or r10 >= self.max_contraction_ratio * r30:
            return False, "NO_VOLATILITY_CONTRACTION", {}

        # 20 日收盘平台放量阳线突破
        prev_20_close_max = float(np.nanmax(closes[-21:-1]))
        vol_ratio = float(vol_ratio_20)
        if today_close <= today_open or today_close <= prev_20_close_max:
            return False, "NO_PLATFORM_BREAKOUT", {}
        if vol_ratio < self.min_volume_ratio:
            return False, "INSUFFICIENT_VOLUME_EXPANSION", {}

        # 强相对强度校验（有基准区间收益时强制 RS60 >= +5%）
        rs_60 = context.features.get(FieldKey.RS_60D.value)
        if rs_60 is not None and float(rs_60) < self.min_rs_60d:
            return False, "INSUFFICIENT_RS_60D", {}

        atr_val = (
            float(atr14)
            if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0)
            else today_close * 0.025
        )
        return (
            True,
            "vcp_stage2_breakout",
            {
                "today_close": today_close,
                "today_low": today_low,
                "ma20": ma20_f,
                "ma50": ma50_f,
                "dist_high": dist_high,
                "r10": r10,
                "r30": r30,
                "contraction_ratio": r10 / r30,
                "vol_ratio": vol_ratio,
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

        fund_ok, fund_errs, fund_meta = evaluate_midcap_growth_fundamentals(
            fund,
            min_market_cap=self.min_market_cap,
            max_market_cap=self.max_market_cap,
        )
        if not fund_ok:
            return self._reject(context, fund_errs, history_quality=history_quality)

        # 确定性评分：波动收缩紧度 + 放量突破 + 相对强度 + 业绩增速
        contraction_score = min(25.0, max(0.0, (0.65 - stats["contraction_ratio"]) / 0.45 * 25.0 + 10.0))
        vol_score = min(25.0, volume_expansion_score(stats["vol_ratio"]) * 0.72)
        rs_raw = context.features.get(FieldKey.REL_STRENGTH_SCORE.value)
        rs_status = str(
            context.features.get("rs_status", "available" if rs_raw is not None else "unavailable")
        )
        rs_score = float(rs_raw) * 0.25 if rs_raw is not None else 12.5
        rev_g = float(fund_meta["rev_growth"])
        growth_score = min(25.0, min(rev_g * 100.0, 80.0) * 0.25 + len(fund_meta["pillars_passed"]) * 3.0)
        total_score = round(min(100.0, contraction_score + vol_score + rs_score + growth_score), 2)

        entry = stats["today_close"]
        atr = stats["atr14"]
        hard_floor = entry * (1.0 - self.hard_stop_pct)
        invalidation = max(hard_floor, min(stats["today_low"], stats["ma20"]))
        initial_stop = round(min(invalidation, max(hard_floor, invalidation - 0.75 * atr)), 2)
        risk_per_share = round(max(0.01, entry - initial_stop), 2)
        target_price = round(entry + 3.0 * risk_per_share, 2)
        stop_basis = f"VCP pivot low / MA20 - 0.75*ATR14 (hard -{self.hard_stop_pct*100:.0f}%, ride MA50)"

        cap_str = f"${float(fund_meta['market_cap']) / 1e9:.1f}B"
        pillars_txt = "+".join(fund_meta["pillars_passed"])
        evidence = (
            Evidence(
                "vcp_contraction",
                round(stats["contraction_ratio"], 2),
                f"10d={stats['r10']*100:.1f}% / 30d={stats['r30']*100:.1f}%",
            ),
            Evidence("vol_ratio_20", round(stats["vol_ratio"], 2), f"{stats['vol_ratio']:.2f}x 20d avg"),
            Evidence("growth_pillars", cap_str, f"Rev={rev_g*100:+.1f}%, {pillars_txt}"),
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
                "vcp_contraction": round(contraction_score, 2),
                "volume_expansion": round(vol_score, 2),
                "relative_strength": round(rs_score, 2),
                "earnings_growth": round(growth_score, 2),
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
                "Market Cap": cap_str,
                "Rev Growth": f"{rev_g*100:+.1f}%",
                "VCP Ratio": f"{stats['contraction_ratio']:.2f}x",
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
        rvol_ok = snap.rvol is None or snap.rvol >= 1.3
        return snap.last_price >= pivot and rvol_ok
