import numpy as np
import pandas as pd

from scanner.features.volume_features import volume_expansion_score
from scanner.fields import FieldKey
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext, IntradayStrategyContext
from strategy.base import BaseStrategy


class TrendContinuationStrategy(BaseStrategy):
    """
    Trend Continuation / Pullback（MA20 缩量回踩与机构口袋支点延续策略）
    核心特性：
    - Pocket Pivot 作为 setup_type='pocket_pivot'，MA20 缩量回踩作为 setup_type='ma20_pullback'，
      同一标的只出一张标准决策，不再因趋势延续因子重复计票；
    - 回踩贴合度按绝对距离 abs(close / ma20 - 1) 评估排序；
    - 使用真实 MA 支撑位 / 信号日低点 + ATR14 缓冲计算结构失效位与初始止损。
    """

    def __init__(
        self,
        support_tolerance: float = 0.015,
        max_pullback_vol_ratio: float = 0.65,
        pocket_max_dist_ma: float = 0.035,
        lookback_down_days: int = 10,
        min_price: float = 3.0,
        min_avg_dollar_vol: float = 5_000_000.0,
        enable_pocket_pivot: bool = False,
    ) -> None:
        self.support_tolerance = support_tolerance
        self.max_pullback_vol_ratio = max_pullback_vol_ratio
        self.pocket_max_dist_ma = pocket_max_dist_ma
        self.lookback_down_days = lookback_down_days
        self.min_price = min_price
        self.min_avg_dollar_vol = min_avg_dollar_vol
        self.enable_pocket_pivot = enable_pocket_pivot

        self.manifest = StrategyManifest(
            strategy_id="trend_continuation",
            version="2.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="trend_continuation",
            minimum_history_days=60,
            preferred_history_days=210,
            warmup_days=50,
            required_features=frozenset(
                {
                    FieldKey.CLOSE.value,
                    FieldKey.OPEN.value,
                    FieldKey.HIGH.value,
                    FieldKey.LOW.value,
                    FieldKey.VOLUME.value,
                    FieldKey.DOLLAR_VOLUME.value,
                    FieldKey.MA10.value,
                    FieldKey.MA20.value,
                    FieldKey.MA50.value,
                    FieldKey.MA200.value,
                    FieldKey.ATR14.value,
                    FieldKey.AVG_DOLLAR_VOL_20.value,
                    FieldKey.VOL_RATIO_20.value,
                    FieldKey.REL_STRENGTH_SCORE.value,
                }
            ),
            required_datasets=frozenset({"ohlcv"}),
            display_name="Trend Continuation (趋势回踩 / 口袋支点)",
            description="Trend Continuation：上升趋势中的 MA20 缩量回踩与机构口袋支点延续",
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

        today_close = float(last[FieldKey.CLOSE.value])
        today_open = float(last[FieldKey.OPEN.value])
        today_low = float(last[FieldKey.LOW.value])
        today_vol = float(last[FieldKey.VOLUME.value])
        prev_close = float(prev[FieldKey.CLOSE.value])
        ma10 = last.get(FieldKey.MA10.value)
        ma20 = last.get(FieldKey.MA20.value)
        ma50 = last.get(FieldKey.MA50.value)
        ma200 = last.get(FieldKey.MA200.value)
        avg_dv_20 = last.get(FieldKey.AVG_DOLLAR_VOL_20.value)
        vol_ratio_20 = last.get(FieldKey.VOL_RATIO_20.value)
        atr14 = last.get(FieldKey.ATR14.value)

        if any(pd.isna(v) for v in (today_close, today_open, ma10, ma20, ma50, avg_dv_20, vol_ratio_20)):
            return self._reject(context, ["NAN_FEATURES"], history_quality=history_quality)

        if today_close < self.min_price or float(avg_dv_20) < self.min_avg_dollar_vol:
            return self._reject(context, ["LOW_PRICE_OR_LIQUIDITY"], history_quality=history_quality)

        ma10_f, ma20_f, ma50_f = float(ma10), float(ma20), float(ma50)
        if today_close <= ma50_f or ma20_f < ma50_f:
            return self._reject(context, ["NOT_UPTREND"], history_quality=history_quality)

        if len(bars) >= 200 and ma200 is not None and not pd.isna(ma200) and ma50_f < float(ma200):
            return self._reject(context, ["MA50_BELOW_MA200"], history_quality=history_quality)
        if len(bars) < 200 and context.features.get("long_history_verified") is False:
            return self._reject(context, ["LONG_HISTORY_UNVERIFIED"], history_quality="partial")

        # 要求 MA20 近 5 个交易日呈明确上升斜率，过滤横盘走平阶段的伪回踩
        ma20_series = bars.to_numpy(FieldKey.MA20.value)
        if len(ma20_series) >= 6 and (
            np.isnan(ma20_series[-6]) or ma20_f <= float(ma20_series[-6])
        ):
            return self._reject(context, ["MA20_NOT_RISING"], history_quality=history_quality)

        # ---- 子形态 1：MA20 缩量回踩 ----
        highs = bars.to_numpy(FieldKey.HIGH.value)
        max_recent_high = float(np.nanmax(highs[-11:-1]))
        abs_ma20_dist = abs(today_close / ma20_f - 1.0)
        touched_ma20 = today_low <= ma20_f * (1.0 + self.support_tolerance)
        held_ma20 = today_close >= ma20_f * (1.0 - self.support_tolerance)
        is_pullback = (
            max_recent_high >= ma20_f * 1.025
            and touched_ma20
            and held_ma20
            and float(vol_ratio_20) <= self.max_pullback_vol_ratio
            and today_close >= today_open
        )

        # ---- 子形态 2：机构口袋支点 (Pocket Pivot，默认关闭以降低噪音，可显式开启) ----
        is_pocket = False
        pocket_ratio = 0.0
        pivot_anchor = ma20_f
        pivot_name = "MA20"
        if self.enable_pocket_pivot and today_close > today_open and today_close > prev_close:
            dist_10 = (today_close - ma10_f) / ma10_f if ma10_f > 0 else 1.0
            dist_20 = (today_close - ma20_f) / ma20_f if ma20_f > 0 else 1.0
            near_10 = 0.0 <= dist_10 <= self.pocket_max_dist_ma
            near_20 = 0.0 <= dist_20 <= self.pocket_max_dist_ma
            if near_10 or near_20:
                pivot_anchor = ma10_f if near_10 else ma20_f
                pivot_name = "MA10" if near_10 else "MA20"
                closes_arr = bars.to_numpy(FieldKey.CLOSE.value)
                opens_arr = bars.to_numpy(FieldKey.OPEN.value)
                vols_arr = bars.to_numpy(FieldKey.VOLUME.value)
                n = len(closes_arr)
                start_i = max(1, n - 1 - self.lookback_down_days)
                down_vols = [
                    vols_arr[i]
                    for i in range(start_i, n - 1)
                    if (closes_arr[i] < opens_arr[i] or closes_arr[i] < closes_arr[i - 1])
                    and not np.isnan(vols_arr[i])
                ]
                if down_vols:
                    max_down_vol = float(max(down_vols))
                    if max_down_vol > 0 and today_vol > max_down_vol:
                        is_pocket = True
                        pocket_ratio = today_vol / max_down_vol
                else:
                    avg_vol_20 = float(np.nanmean(vols_arr[-21:-1]))
                    if avg_vol_20 > 0 and today_vol > avg_vol_20 * 1.5:
                        is_pocket = True
                        pocket_ratio = today_vol / avg_vol_20

        if not (is_pullback or is_pocket):
            return self._reject(context, ["NO_CONTINUATION_SETUP"], history_quality=history_quality)

        atr_val = float(atr14) if (atr14 is not None and not pd.isna(atr14) and float(atr14) > 0) else today_close * 0.02
        rs_raw = context.features.get(FieldKey.REL_STRENGTH_SCORE.value)
        rs_status = str(
            context.features.get(
                "rs_status", "available" if rs_raw is not None else "unavailable"
            )
        )
        rs_score = float(rs_raw) * 0.30 if rs_raw is not None else 15.0

        if is_pocket:
            setup_type = "pocket_pivot"
            setup_label = f"Pocket Pivot ({pivot_name})"
            vol_score = volume_expansion_score(max(pocket_ratio, float(vol_ratio_20)))
            proximity_score = max(0.0, 35.0 * (1.0 - abs(today_close / pivot_anchor - 1.0) / self.pocket_max_dist_ma))
            total_score = round(min(100.0, rs_score + vol_score + proximity_score), 2)
            invalidation = min(today_low, pivot_anchor)
            stop_basis = f"{pivot_name} (${pivot_anchor:.2f}) / pivot low - 1.0*ATR14"
            metric_label = f"{pocket_ratio:.2f}x down-vol"
            score_components = {
                "relative_strength": round(rs_score, 2),
                "volume_expansion": round(vol_score, 2),
                "ma_proximity": round(proximity_score, 2),
            }
        else:
            setup_type = "ma20_pullback"
            setup_label = "MA20 缩量回踩"
            # 按 abs(close/ma20 - 1) 绝对贴合度评分，越接近 0 分数越高
            tightness_score = max(0.0, 45.0 * (1.0 - abs_ma20_dist / max(self.support_tolerance, 1e-6)))
            dryup_score = max(0.0, 25.0 * (1.0 - float(vol_ratio_20) / self.max_pullback_vol_ratio))
            total_score = round(min(100.0, rs_score + tightness_score + dryup_score), 2)
            invalidation = min(today_low, ma20_f)
            stop_basis = f"MA20 (${ma20_f:.2f}) / pullback low - 1.0*ATR14"
            metric_label = f"abs_dist={abs_ma20_dist*100:.2f}%"
            score_components = {
                "relative_strength": round(rs_score, 2),
                "ma20_abs_tightness": round(tightness_score, 2),
                "volume_dryup": round(dryup_score, 2),
            }

        hard_floor = today_close * 0.88
        if invalidation < hard_floor:
            return self._reject(context, ["STOP_RISK_TOO_WIDE"], history_quality=history_quality)
        initial_stop = round(min(invalidation, max(hard_floor, invalidation - 1.0 * atr_val)), 2)
        risk_per_share = round(max(0.01, today_close - initial_stop), 2)
        target_price = round(today_close + 2.5 * risk_per_share, 2)

        evidence = (
            Evidence("setup_type", setup_type, setup_label),
            Evidence("ma20_abs_dist", round(abs_ma20_dist, 5), f"{abs_ma20_dist*100:.2f}%"),
            Evidence("vol_ratio_20", round(float(vol_ratio_20), 2), metric_label),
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
            score_components=score_components,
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
                "Setup": setup_label,
                "Abs Dist MA20": f"{abs_ma20_dist * 100:.2f}%",
                "Vol Ratio (20d)": f"{float(vol_ratio_20):.2f}x",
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
        # 触及支撑后出现分钟级 higher low 并重新站上 VWAP
        above_vwap = snap.vwap is not None and snap.last_price >= snap.vwap
        if setup.setup_type == "ma20_pullback":
            return above_vwap and snap.minute_higher_low
        return above_vwap and (snap.rvol is None or snap.rvol >= 1.2)
