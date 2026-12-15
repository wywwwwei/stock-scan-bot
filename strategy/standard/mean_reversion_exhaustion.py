from datetime import date
from typing import Any, Dict, Optional, Tuple
import numpy as np
import pandas as pd

from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class MeanReversionExhaustionStrategy(BaseStrategy):
    """
    Mean-Reversion Exhaustion（RSI 与 MACD 超跌双底背离反弹策略）
    核心特性：
    - 同一超跌背离机会仅生成一条标准决策，输出 RSI/MACD 特征贡献与统一结构失效位；
    - 严格限定 RSI V2 位于最近 7 根 K 线 max(v1+3, n-7) .. n-1，且 V1/V2 均须为局部极值低点；
    - 输出 V1/V2 与 L1/L2 的真实交易日期 (session date) 便于人工复核；
    - 仅适用于高流动性标的，与趋势策略使用不同 Regime 门禁。
    """

    def __init__(
        self,
        min_price: float = 3.0,
        min_avg_dollar_vol: float = 5_000_000.0,
        oversold_rsi_limit: float = 30.0,
        min_rsi_spread: float = 2.5,
        min_rsi_close_location: float = 0.50,
        bear_defensive_macd_only: bool = True,
    ) -> None:
        self.min_price = min_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.oversold_rsi_limit = oversold_rsi_limit
        self.min_rsi_spread = min_rsi_spread
        self.min_rsi_close_location = min_rsi_close_location
        self.bear_defensive_macd_only = bear_defensive_macd_only

        self.manifest = StrategyManifest(
            strategy_id="mean_reversion_exhaustion",
            version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="mean_reversion",
            minimum_history_days=50,
            preferred_history_days=120,
            warmup_days=35,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA5.value,
                    FieldKey.MA20.value,
                    FieldKey.RSI14.value,
                    FieldKey.MACD_DIF.value,
                    FieldKey.MACD_DEA.value,
                    FieldKey.MACD_HISTOGRAM.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                }
            ),
            required_datasets=frozenset({"ohlcv"}),
            display_name="Mean-Reversion Exhaustion (超跌背离衰竭)",
            description="Mean-Reversion Exhaustion：高流动性标的超跌偏离 + RSI/MACD 动量背离衰竭",
        )

    @staticmethod
    def _is_local_low(arr: np.ndarray, idx: int) -> bool:
        n = len(arr)
        if idx < 0 or idx >= n or np.isnan(arr[idx]):
            return False
        left_ok = True if idx == 0 else (not np.isnan(arr[idx - 1]) and arr[idx] <= arr[idx - 1])
        right_ok = True if idx == n - 1 else (not np.isnan(arr[idx + 1]) and arr[idx] <= arr[idx + 1])
        return bool(left_ok and right_ok)

    @classmethod
    def find_rsi_divergence(
        cls,
        lows: np.ndarray,
        rsis: np.ndarray,
        dates: Tuple[date, ...],
        oversold_limit: float = 30.0,
        min_spread: float = 2.5,
    ) -> Tuple[bool, Dict[str, Any]]:
        """
        RSI 双底背离检测：
        - 在近 25 根 K 线中寻找 V1（位于 [-25, -7]）和 V2（严格限定在最近 7 根：max(v1+3, n-7) .. n-1）；
        - V1/V2 必须为局部低点；
        - 两谷之间必须有 RSI 反弹确认；
        - 返回 V1/V2 价格、RSI 与确切交易日。
        """
        n = len(rsis)
        if n < 15:
            return False, {}

        # V1 搜索区间：前部区间，确保与末尾留出足够空间
        v1_start = max(0, n - 25)
        v1_end = n - 6  # exclusive -> 最多到 n-7
        best_v1_idx: Optional[int] = None
        min_v1_rsi = 999.0

        for i in range(v1_start, v1_end):
            if np.isnan(rsis[i]) or np.isnan(lows[i]):
                continue
            if rsis[i] < oversold_limit and rsis[i] < min_v1_rsi:
                if cls._is_local_low(rsis, i) and cls._is_local_low(lows, i):
                    min_v1_rsi = float(rsis[i])
                    best_v1_idx = i

        if best_v1_idx is None:
            return False, {}

        v1_price = float(lows[best_v1_idx])
        v1_rsi = min_v1_rsi

        # V2 严格限定在最近 7 根 K 线内，且与 V1 至少间隔 3 根
        v2_start = max(best_v1_idx + 3, n - 7)
        best_v2_idx: Optional[int] = None
        min_v2_price = float("inf")

        for j in range(v2_start, n):
            if np.isnan(rsis[j]) or np.isnan(lows[j]):
                continue
            if not cls._is_local_low(lows, j):
                continue
            if lows[j] <= v1_price * 1.03 and rsis[j] >= v1_rsi + min_spread:
                if lows[j] < min_v2_price:
                    min_v2_price = float(lows[j])
                    best_v2_idx = j

        if best_v2_idx is None:
            return False, {}

        between_rsis = rsis[best_v1_idx + 1 : best_v2_idx]
        if len(between_rsis) == 0 or float(np.nanmax(between_rsis)) < v1_rsi + 4.0:
            return False, {}

        return True, {
            "v1_idx": best_v1_idx,
            "v2_idx": best_v2_idx,
            "v1_date": dates[best_v1_idx],
            "v2_date": dates[best_v2_idx],
            "v1_low": v1_price,
            "v1_rsi": v1_rsi,
            "v2_low": float(lows[best_v2_idx]),
            "v2_rsi": float(rsis[best_v2_idx]),
            "rsi_spread": float(rsis[best_v2_idx]) - v1_rsi,
        }

    @classmethod
    def find_macd_divergence(
        cls,
        lows: np.ndarray,
        highs: np.ndarray,
        difs: np.ndarray,
        deas: np.ndarray,
        hists: np.ndarray,
        dates: Tuple[date, ...],
    ) -> Tuple[bool, Dict[str, Any]]:
        """
        检测水下 MACD 金叉 + 绿柱收敛 + 双波谷价格/DIF 底背离（严格局部低点与最近 7 根窗口）。
        """
        n = len(lows)
        if n < 15:
            return False, {}

        # 水下金叉 + 连续三根柱体递增收敛
        if any(np.isnan(x) for x in (difs[-1], deas[-1], difs[-2], deas[-2], hists[-1], hists[-2], hists[-3])):
            return False, {}

        golden_cross = (difs[-2] < deas[-2]) and (difs[-1] >= deas[-1])
        underwater = deas[-1] < 0.0
        shrink_hist = (
            hists[-3] < 0.0
            and hists[-2] < 0.0
            and hists[-3] < hists[-2]
            and hists[-2] < hists[-1]
        )
        if not (golden_cross and underwater and shrink_hist):
            return False, {}

        # 在最近 7 根中找局部低点 L2
        l2_candidates = [j for j in range(max(4, n - 7), n) if cls._is_local_low(lows, j)]
        if not l2_candidates:
            return False, {}
        l2_idx = min(l2_candidates, key=lambda idx: float(lows[idx]))

        # 在 L2 至少 3 根之前找局部低点 L1
        l1_candidates = [i for i in range(0, l2_idx - 2) if cls._is_local_low(lows, i)]
        if not l1_candidates:
            return False, {}
        l1_idx = min(l1_candidates, key=lambda idx: float(lows[idx]))

        l1_low, l2_low = float(lows[l1_idx]), float(lows[l2_idx])
        l1_dif, l2_dif = float(difs[l1_idx]), float(difs[l2_idx])

        between_highs = highs[l1_idx + 1 : l2_idx]
        between_difs = difs[l1_idx + 1 : l2_idx]
        if len(between_highs) == 0:
            return False, {}

        has_bounce = (float(np.nanmax(between_highs)) >= l1_low * 1.01) or (
            float(np.nanmax(between_difs)) > l1_dif
        )
        if not has_bounce:
            return False, {}

        if l2_low <= l1_low * 1.05 and l2_dif > l1_dif + 1e-3:
            return True, {
                "l1_date": dates[l1_idx],
                "l2_date": dates[l2_idx],
                "l1_low": l1_low,
                "l1_dif": l1_dif,
                "l2_low": l2_low,
                "l2_dif": l2_dif,
            }
        return False, {}

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        contract_err = self._check_contract(context)
        if contract_err is not None:
            return contract_err

        bars = context.bars
        history_quality = (
            "full" if len(bars) >= self.manifest.preferred_history_days else "partial"
        )
        last = bars.last_row()

        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_high = float(last[FieldKey.HIGH.value])
        today_low = float(last[FieldKey.LOW.value])
        today_ma5 = last.get(FieldKey.MA5.value)
        today_ma20 = last.get(FieldKey.MA20.value)
        today_rsi = last.get(FieldKey.RSI14.value)
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_open, today_ma5, today_ma20, today_rsi, avg_dv_20)):
            return self._reject(context, ["NAN_FEATURES"], history_quality=history_quality)

        if today_close < self.min_price or float(avg_dv_20) < self.min_avg_dollar_vol:
            return self._reject(context, ["LOW_PRICE_OR_LIQUIDITY"], history_quality=history_quality)

        # 价格结构门禁：当日收阳企稳，且尚未回到高位钝化区
        if today_close < today_open:
            return self._reject(context, ["BEARISH_CLOSE"], history_quality=history_quality)
        if float(today_rsi) > 58.0:
            return self._reject(context, ["NOT_OVERSOLD_ZONE"], history_quality=history_quality)

        # 提取窗口数组与日期
        win = min(35, len(bars))
        all_dates = bars.session_dates()[-win:]
        lows = bars.to_numpy(FieldKey.LOW.value)[-win:]
        highs = bars.to_numpy(FieldKey.HIGH.value)[-win:]
        rsis = bars.to_numpy(FieldKey.RSI14.value)[-win:]
        difs = bars.to_numpy(FieldKey.MACD_DIF.value)[-win:]
        deas = bars.to_numpy(FieldKey.MACD_DEA.value)[-win:]
        hists = bars.to_numpy(FieldKey.MACD_HISTOGRAM.value)[-win:]

        has_rsi_div, rsi_info = self.find_rsi_divergence(
            lows[-min(25, win) :],
            rsis[-min(25, win) :],
            all_dates[-min(25, win) :],
            oversold_limit=self.oversold_rsi_limit,
            min_spread=self.min_rsi_spread,
        )
        # RSI 背离需配合收复 MA5、当日阳线收于振幅上半区，且在弱势破位防守期屏蔽纯 RSI 接飞刀
        if has_rsi_div and today_close < float(today_ma5):
            has_rsi_div = False
        candle_range = today_high - today_low
        if (
            has_rsi_div
            and candle_range > 0
            and (today_close - today_low) / candle_range < self.min_rsi_close_location
        ):
            has_rsi_div = False

        has_macd_div, macd_info = self.find_macd_divergence(
            lows, highs, difs, deas, hists, all_dates
        )

        # 大盘处于 bear_defensive 时，仅保留胜率更高的 MACD 水下底背离（屏蔽纯 RSI 信号）
        if (
            self.bear_defensive_macd_only
            and context.market_context is not None
            and context.market_context.regime_id == "bear_defensive"
            and not has_macd_div
        ):
            if has_rsi_div:
                return self._reject(
                    context,
                    ["BEAR_DEFENSIVE_REQUIRES_MACD_DIV"],
                    history_quality=history_quality,
                )

        if not (has_rsi_div or has_macd_div):
            return self._reject(context, ["NO_DIVERGENCE_CONFIRMATION"], history_quality=history_quality)

        # 距离 MA20 偏离度（超跌弹性空间）
        ma20_f = float(today_ma20)
        dist_ma20_pct = (today_close - ma20_f) / ma20_f * 100.0

        # 拉宽 RSI 背离强度评分曲线（spread 2.5 -> ~18.5，spread 25+ -> 50），避免在 10 以上过早触顶
        rsi_contrib = (
            min(50.0, 15.0 + rsi_info.get("rsi_spread", 0.0) * 1.4) if has_rsi_div else 0.0
        )
        # 经典价格新低/平底底背离（V2 低点 <= V1 低点）额外加分
        lower_low_bonus = (
            5.0 if (has_rsi_div and rsi_info.get("v2_low", float("inf")) <= rsi_info.get("v1_low", 0.0)) else 0.0
        )
        macd_contrib = 45.0 if has_macd_div else 0.0
        stretch_contrib = min(20.0, max(0.0, -dist_ma20_pct * 1.5))
        total_score = round(
            min(100.0, rsi_contrib + lower_low_bonus + macd_contrib + stretch_contrib),
            2,
        )

        confirmations = []
        ev_list = []
        structural_lows = [today_low]

        if has_rsi_div:
            confirmations.append("RSI_DIV")
            structural_lows.append(rsi_info["v2_low"])
            ev_list.append(
                Evidence(
                    "rsi_divergence",
                    round(rsi_info["rsi_spread"], 2),
                    f"V1({rsi_info['v1_date']}):${rsi_info['v1_low']:.2f}/RSI={rsi_info['v1_rsi']:.1f} -> "
                    f"V2({rsi_info['v2_date']}):${rsi_info['v2_low']:.2f}/RSI={rsi_info['v2_rsi']:.1f}",
                )
            )
        if has_macd_div:
            confirmations.append("MACD_DIV")
            structural_lows.append(macd_info["l2_low"])
            ev_list.append(
                Evidence(
                    "macd_divergence",
                    round(macd_info["l2_dif"] - macd_info["l1_dif"], 3),
                    f"L1({macd_info['l1_date']}):${macd_info['l1_low']:.2f}/DIF={macd_info['l1_dif']:.2f} -> "
                    f"L2({macd_info['l2_date']}):${macd_info['l2_low']:.2f}/DIF={macd_info['l2_dif']:.2f}",
                )
            )

        atr_val = float(atr14) if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0) else today_close * 0.025
        invalidation = min(structural_lows)
        hard_floor = today_close * 0.88
        # 若结构失效位距离当前价已超过 12%，说明已大幅脱离底部或止损过宽，拒绝追高
        if invalidation < hard_floor:
            return self._reject(context, ["STOP_RISK_TOO_WIDE"], history_quality=history_quality)

        raw_stop = invalidation - 0.5 * atr_val
        initial_stop = round(min(invalidation, max(hard_floor, raw_stop)), 2)
        risk_per_share = round(max(0.01, today_close - initial_stop), 2)
        target_price = round(max(ma20_f, today_close + 2.0 * risk_per_share), 2)
        if raw_stop < hard_floor:
            stop_basis = f"Divergence V2/L2 low (${invalidation:.2f}) / -12% risk cap"
        else:
            stop_basis = f"Divergence V2/L2 low (${invalidation:.2f}) - 0.5*ATR14"

        ev_list.append(Evidence("dist_ma20_pct", round(dist_ma20_pct, 2), f"{dist_ma20_pct:+.2f}%"))
        ev_list.append(Evidence("atr14", round(atr_val, 3), stop_basis))

        setup_type = "+".join(confirmations).lower()
        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version=self.manifest.version,
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=True,
            score_components={
                "rsi_divergence": round(rsi_contrib, 2),
                "lower_low_structure": round(lower_low_bonus, 2),
                "macd_divergence": round(macd_contrib, 2),
                "ma20_stretch": round(stretch_contrib, 2),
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
            evidence=tuple(ev_list),
            display_fields={
                "Symbol": context.symbol,
                "Close": f"${today_close:.2f}",
                "RSI14": f"{float(today_rsi):.1f}",
                "Confirmations": "+".join(confirmations),
                "Dist MA20": f"{dist_ma20_pct:+.2f}%",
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
        # 收复 VWAP / 开盘区间高点，或形成分钟级双底/higher low
        reclaim_vwap = snap.vwap is not None and snap.last_price >= snap.vwap
        reclaim_orh = snap.opening_range_high is not None and snap.last_price >= snap.opening_range_high
        return reclaim_vwap or reclaim_orh or snap.minute_higher_low
