from typing import Dict, Tuple
import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import LARGE_CAP_VALUE_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class LargeCapDeepValueStrategy(BaseStrategy):
    """
    Large-Cap Deep Value Zone（大市值核心资产合理低价区长线布局策略）
    仅归属 large-cap-value Profile（市值 >= $20B）：
    - 捕捉优质大盘白马在距 52 周高点深度回撤（-15% ~ -35%）、触及或跌破 MA200 且近 10 日进入 RSI 超卖区后，
      当日阳线企稳重站 MA5 的长线配置窗口；
    - 强制基本面盈利底线（FCF > 0、营业利润率 >= 10%、ROE >= 12%、营收未大幅萎缩）防止价值陷阱；
    - 采用宽结构风控线（-15% 硬底线 / 60 日中长线配置视角），避免被短期噪音洗出。
    """

    def __init__(
        self,
        min_market_cap: float = 20_000_000_000.0,
        min_price: float = 10.0,
        min_avg_dollar_vol: float = 20_000_000.0,
        min_drawdown_pct: float = 0.15,
        max_drawdown_pct: float = 0.35,
        max_ma200_ratio: float = 1.02,
        oversold_rsi_threshold: float = 32.0,
        oversold_lookback: int = 10,
        min_op_margin: float = 0.10,
        min_roe: float = 0.12,
        min_rev_growth: float = -0.05,
        hard_stop_pct: float = 0.15,
    ) -> None:
        self.min_market_cap = min_market_cap
        self.min_price = min_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.min_drawdown_pct = min_drawdown_pct
        self.max_drawdown_pct = max_drawdown_pct
        self.max_ma200_ratio = max_ma200_ratio
        self.oversold_rsi_threshold = oversold_rsi_threshold
        self.oversold_lookback = oversold_lookback
        self.min_op_margin = min_op_margin
        self.min_roe = min_roe
        self.min_rev_growth = min_rev_growth
        self.hard_stop_pct = hard_stop_pct

        self.manifest = StrategyManifest(
            strategy_id="large_cap_deep_value",
            version="3.0.0",
            profile_id=LARGE_CAP_VALUE_PROFILE,
            family="large_cap_value",
            minimum_history_days=120,
            preferred_history_days=251,
            warmup_days=50,
            required_features=frozenset(
                {
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.CLOSE.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA5.value,
                    FieldKey.MA20.value,
                    FieldKey.MA50.value,
                    FieldKey.MA200.value,
                    FieldKey.RSI14.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                }
            ),
            required_datasets=frozenset({"ohlcv", "fundamentals"}),
            display_name="Large-Cap Deep Value (大市值低价区长线)",
            description="大市值核心资产（>=$20B）深调至 MA200 超卖低价区企稳 + 盈利质量防陷阱底线",
        )

    def passes_technical_gate(
        self,
        context: DailyStrategyContext,
    ) -> Tuple[bool, str, Dict[str, float]]:
        bars = context.bars
        if bars is None or len(bars) < self.manifest.minimum_history_days:
            return False, "INSUFFICIENT_HISTORY", {}

        if (
            len(bars) < self.manifest.preferred_history_days
            and context.features.get("long_history_verified") is False
        ):
            return False, "LONG_HISTORY_UNVERIFIED", {}

        last = bars.last_row()
        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_low = float(last[FieldKey.LOW.value])
        ma5 = last.get(FieldKey.MA5.value)
        ma200 = last.get(FieldKey.MA200.value)
        rsi_now = last.get(FieldKey.RSI14.value)
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_open, ma5, ma200, rsi_now, avg_dv_20)):
            return False, "NAN_TECHNICAL_FEATURES", {}

        if today_close < self.min_price or float(avg_dv_20) < self.min_avg_dollar_vol:
            return False, "LOW_PRICE_OR_LIQUIDITY", {}

        ma200_f = float(ma200)
        if ma200_f <= 0 or today_close > ma200_f * self.max_ma200_ratio:
            return False, "NOT_IN_MA200_VALUE_ZONE", {}

        highs = bars.to_numpy(FieldKey.HIGH.value)
        prior_highs = highs[:-1][-min(250, len(highs) - 1) :]
        high_52w = float(np.nanmax(prior_highs))
        if np.isnan(high_52w) or high_52w <= 0:
            return False, "INVALID_HIGH_52W", {}

        drawdown = (high_52w - today_close) / high_52w
        if drawdown < self.min_drawdown_pct:
            return False, "DRAWDOWN_TOO_SHALLOW", {}
        if drawdown > self.max_drawdown_pct:
            return False, "DRAWDOWN_TOO_DEEP_DISTRESSED", {}

        # 近 10 个交易日内曾进入超卖冰点区（RSI <= 32）
        rsis = bars.to_numpy(FieldKey.RSI14.value)[-min(self.oversold_lookback + 1, len(bars)) :]
        valid_rsis = rsis[~np.isnan(rsis)]
        if len(valid_rsis) == 0:
            return False, "NAN_RSI_WINDOW", {}
        min_recent_rsi = float(np.min(valid_rsis))
        if min_recent_rsi > self.oversold_rsi_threshold:
            return False, "NO_RECENT_OVERSOLD_WASHOUT", {}

        # 右侧企稳确认：当日收阳并重新站上 MA5
        if today_close <= today_open or today_close < float(ma5):
            return False, "NO_STABILIZATION_CANDLE", {}

        lows_10 = bars.to_numpy(FieldKey.LOW.value)[-min(10, len(bars)) :]
        recent_low_10 = float(np.nanmin(lows_10))
        atr_val = (
            float(atr14)
            if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0)
            else today_close * 0.025
        )
        return (
            True,
            "deep_value_ma200_reclaim",
            {
                "today_close": today_close,
                "today_low": today_low,
                "ma5": float(ma5),
                "ma200": ma200_f,
                "high_52w": high_52w,
                "drawdown": drawdown,
                "min_recent_rsi": min_recent_rsi,
                "rsi_now": float(rsi_now),
                "recent_low_10": recent_low_10,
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

        # 市值与防价值陷阱基本面底线（严格区分字段缺失与业务不达标）
        if fund.market_cap is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:market_cap"], history_quality=history_quality)
        if fund.market_cap < self.min_market_cap:
            return self._reject(context, ["MARKET_CAP_BELOW_LARGE_CAP"], history_quality=history_quality)

        if fund.fcf is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:fcf"], history_quality=history_quality)
        if fund.fcf <= 0:
            return self._reject(context, ["NON_POSITIVE_FCF"], history_quality=history_quality)

        if fund.op_margin is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:op_margin"], history_quality=history_quality)
        if fund.op_margin < self.min_op_margin:
            return self._reject(context, ["LOW_OP_MARGIN"], history_quality=history_quality)

        if fund.roe is None:
            return self._reject(context, ["MISSING_FUNDAMENTAL_FIELD:roe"], history_quality=history_quality)
        if fund.roe < self.min_roe:
            return self._reject(context, ["LOW_ROE"], history_quality=history_quality)

        if fund.rev_growth is not None and fund.rev_growth < self.min_rev_growth:
            return self._reject(context, ["SHRINKING_REVENUE"], history_quality=history_quality)

        # 确定性评分：合理回撤折价 + 超卖充分度 + 盈利质量 + 市值安全垫
        dd = stats["drawdown"]
        discount_score = min(35.0, max(0.0, (dd - 0.12) / 0.23 * 35.0))
        oversold_score = min(25.0, max(0.0, (36.0 - stats["min_recent_rsi"]) * 1.4))
        quality_score = min(
            30.0,
            min(fund.op_margin * 100.0, 40.0) * 0.40
            + min(max(fund.roe, 0.0) * 100.0, 50.0) * 0.28,
        )
        size_bonus = 10.0 if fund.market_cap >= 50_000_000_000.0 else 6.0
        total_score = round(
            min(100.0, discount_score + oversold_score + quality_score + size_bonus), 2
        )

        # 宽结构风控线（长线配置视角，避免 -5% 噪音洗盘）
        entry = stats["today_close"]
        atr = stats["atr14"]
        hard_floor = entry * (1.0 - self.hard_stop_pct)
        invalidation = max(hard_floor, min(stats["recent_low_10"], entry * 0.96))
        raw_stop = invalidation - 1.0 * atr
        initial_stop = round(min(invalidation, max(hard_floor, raw_stop)), 2)
        risk_per_share = round(max(0.01, entry - initial_stop), 2)
        target_price = round(entry * 1.30, 2)
        stop_basis = f"10d low (${stats['recent_low_10']:.2f}) - 1.0*ATR14 (capped at -{self.hard_stop_pct*100:.0f}%)"

        cap_str = f"${fund.market_cap / 1e9:.1f}B"
        dist_ma200_pct = (entry - stats["ma200"]) / stats["ma200"] * 100.0
        pe_detail = (
            f"Forward PE={fund.forward_pe:.1f}"
            if fund.forward_pe is not None
            else f"Cap={cap_str}"
        )

        evidence = (
            Evidence("drawdown_52w", round(-dd * 100.0, 1), f"-{dd*100:.1f}% from 52w high ${stats['high_52w']:.2f}"),
            Evidence("dist_ma200_pct", round(dist_ma200_pct, 2), f"{dist_ma200_pct:+.1f}% vs MA200 (${stats['ma200']:.2f})"),
            Evidence("min_rsi_10d", round(stats["min_recent_rsi"], 1), f"10d low RSI={stats['min_recent_rsi']:.1f} -> {stats['rsi_now']:.1f}"),
            Evidence("quality_floor", cap_str, f"OpM={fund.op_margin*100:.1f}%, ROE={fund.roe*100:.1f}%, {pe_detail}"),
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
                "value_discount": round(discount_score, 2),
                "oversold_washout": round(oversold_score, 2),
                "profit_quality": round(quality_score, 2),
                "large_cap_anchor": round(size_bonus, 2),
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
                "52w DD": f"-{dd*100:.1f}%",
                "Op Margin": f"{fund.op_margin*100:.1f}%",
                "ROE": f"{fund.roe*100:.1f}%",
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
        above_vwap = snap.vwap is None or snap.last_price >= snap.vwap
        return above_vwap and (snap.minute_higher_low or snap.last_price >= (setup.entry_reference or 0.0))
