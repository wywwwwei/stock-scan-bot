from datetime import date
from typing import Any, Dict, Tuple
import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import LARGE_CAP_VALUE_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class LargeCapMacdDivergenceStrategy(BaseStrategy):
    """
    Large-Cap Underwater MACD Divergence（大市值水下 MACD 底背离配置策略）
    仅归属 large-cap-value Profile（市值 >= $20B）：
    - 在具备高流动性和盈利质量底线的大市值核心标的（如回撤但尚未深跌至 MA200 下方）中，
      捕捉水下 MACD 严格底背离（L2 DIF > L1 DIF）+ 柱体收敛/金叉 + 当日收阳企稳信号；
    - 彻底隔离小盘股（如 $1B 标的），仅在优质大盘股上做左侧低吸补充。
    """

    def __init__(
        self,
        min_market_cap: float = 20_000_000_000.0,
        min_price: float = 10.0,
        min_avg_dollar_vol: float = 20_000_000.0,
        min_op_margin: float = 0.10,
        min_roe: float = 0.10,
    ) -> None:
        self.min_market_cap = min_market_cap
        self.min_price = min_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.min_op_margin = min_op_margin
        self.min_roe = min_roe

        self.manifest = StrategyManifest(
            strategy_id="large_cap_macd_div",
            version="3.0.0",
            profile_id=LARGE_CAP_VALUE_PROFILE,
            family="large_cap_divergence",
            minimum_history_days=60,
            preferred_history_days=120,
            warmup_days=35,
            required_features=frozenset(
                {
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.CLOSE.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA20.value,
                    FieldKey.RSI14.value,
                    FieldKey.MACD_DIF.value,
                    FieldKey.MACD_DEA.value,
                    FieldKey.MACD_HISTOGRAM.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                }
            ),
            required_datasets=frozenset({"ohlcv", "fundamentals"}),
            display_name="Large-Cap MACD Divergence (大市值底背离)",
            description="大市值核心资产（>=$20B）水下 MACD 严格底背离企稳 + 盈利质量底线",
        )

    @staticmethod
    def _find_macd_divergence(
        lows: np.ndarray,
        difs: np.ndarray,
        deas: np.ndarray,
        hists: np.ndarray,
        dates: Tuple[date, ...],
    ) -> Tuple[bool, Dict[str, Any]]:
        n = len(lows)
        if n < 20 or np.isnan(deas[-1]) or deas[-1] >= 0:
            return False, {}
        if np.isnan(hists[-1]) or np.isnan(hists[-2]) or not (hists[-2] < 0 and hists[-1] > hists[-2]):
            return False, {}
        gold_cross = difs[-1] >= deas[-1]
        near_cross = difs[-2] < deas[-2] and (deas[-1] - difs[-1]) < abs(deas[-1]) * 0.15
        if not (gold_cross or near_cross):
            return False, {}

        early_lows = lows[:-7]
        recent_lows = lows[-7:]
        if np.isnan(early_lows).all() or np.isnan(recent_lows).all():
            return False, {}

        l1_idx = int(np.nanargmin(early_lows))
        l2_idx = (n - 7) + int(np.nanargmin(recent_lows))
        if l2_idx - l1_idx < 5:
            return False, {}

        l1_low, l2_low = float(lows[l1_idx]), float(lows[l2_idx])
        l1_dif, l2_dif = float(difs[l1_idx]), float(difs[l2_idx])
        if np.isnan(l1_dif) or np.isnan(l2_dif):
            return False, {}
        if l2_low <= l1_low * 1.05 and l1_dif < 0 and l2_dif < 0 and l2_dif > l1_dif + 1e-3:
            return True, {
                "l1_date": dates[l1_idx],
                "l2_date": dates[l2_idx],
                "l1_low": l1_low,
                "l2_low": l2_low,
                "l1_dif": l1_dif,
                "l2_dif": l2_dif,
                "dif_spread": l2_dif - l1_dif,
            }
        return False, {}

    def passes_technical_gate(
        self,
        context: DailyStrategyContext,
    ) -> Tuple[bool, str, Dict[str, Any]]:
        bars = context.bars
        if bars is None or len(bars) < self.manifest.minimum_history_days:
            return False, "INSUFFICIENT_HISTORY", {}

        last = bars.last_row()
        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        ma20 = last.get(FieldKey.MA20.value)
        rsi = last.get(FieldKey.RSI14.value)
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_open, ma20, rsi, avg_dv_20)):
            return False, "NAN_TECHNICAL_FEATURES", {}
        if today_close < self.min_price or float(avg_dv_20) < self.min_avg_dollar_vol:
            return False, "LOW_PRICE_OR_LIQUIDITY", {}
        if today_close < today_open:
            return False, "BEARISH_CLOSE", {}
        if float(rsi) > 55.0:
            return False, "NOT_OVERSOLD_ZONE", {}

        win = min(35, len(bars))
        ok_div, info = self._find_macd_divergence(
            bars.to_numpy(FieldKey.LOW.value)[-win:],
            bars.to_numpy(FieldKey.MACD_DIF.value)[-win:],
            bars.to_numpy(FieldKey.MACD_DEA.value)[-win:],
            bars.to_numpy(FieldKey.MACD_HISTOGRAM.value)[-win:],
            bars.session_dates()[-win:],
        )
        if not ok_div:
            return False, "NO_MACD_DIVERGENCE", {}

        l2_low = float(info["l2_low"])
        if l2_low < today_close * 0.88:
            return False, "STOP_RISK_TOO_WIDE", {}

        atr_val = (
            float(atr14)
            if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0)
            else today_close * 0.025
        )
        info["today_close"] = today_close
        info["ma20"] = float(ma20)
        info["rsi"] = float(rsi)
        info["atr14"] = atr_val
        return True, "large_cap_macd_div", info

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
        if fund.roe is not None and fund.roe < self.min_roe:
            return self._reject(context, ["LOW_ROE"], history_quality=history_quality)

        entry = float(stats["today_close"])
        ma20 = float(stats["ma20"])
        atr = float(stats["atr14"])
        l2_low = float(stats["l2_low"])
        dist_ma20_pct = (entry - ma20) / ma20 * 100.0

        div_score = min(45.0, 20.0 + float(stats["dif_spread"]) * 40.0)
        stretch_score = min(25.0, max(0.0, -dist_ma20_pct * 2.5))
        quality_score = min(20.0, min(fund.op_margin * 100.0, 35.0) * 0.55)
        size_bonus = 10.0 if fund.market_cap >= 50_000_000_000.0 else 6.0
        total_score = round(min(100.0, div_score + stretch_score + quality_score + size_bonus), 2)

        hard_floor = entry * 0.88
        invalidation = l2_low
        initial_stop = round(min(invalidation, max(hard_floor, invalidation - 0.75 * atr)), 2)
        risk_per_share = round(max(0.01, entry - initial_stop), 2)
        target_price = round(max(ma20, entry + 2.5 * risk_per_share), 2)
        stop_basis = f"MACD L2 low (${l2_low:.2f}) - 0.75*ATR14"

        cap_str = f"${fund.market_cap / 1e9:.1f}B"
        evidence = (
            Evidence(
                "macd_divergence",
                round(float(stats["dif_spread"]), 3),
                f"L1({stats['l1_date']}):${stats['l1_low']:.2f}/DIF={stats['l1_dif']:.2f} -> L2({stats['l2_date']}):${l2_low:.2f}/DIF={stats['l2_dif']:.2f}",
            ),
            Evidence("dist_ma20_pct", round(dist_ma20_pct, 2), f"{dist_ma20_pct:+.2f}%"),
            Evidence("quality_floor", cap_str, f"OpM={fund.op_margin*100:.1f}%, FCF>0"),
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
                "macd_divergence": round(div_score, 2),
                "oversold_stretch": round(stretch_score, 2),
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
                "Dist MA20": f"{dist_ma20_pct:+.2f}%",
                "Score": f"{total_score:.1f}",
            },
        )
