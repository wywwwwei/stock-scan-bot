from dataclasses import dataclass, field, replace
from datetime import date
import re
from typing import Dict, Iterable, Optional, Tuple
import numpy as np
import pandas as pd

from scanner.indicators import compute_wilder_rsi
from scanner.models.market_context import MarketContext, RegimeId
from scanner.session_calendar import normalize_bar_date, trim_to_completed_session


REGIME_LABELS_CN: Dict[str, str] = {
    "bull_attack": "多头进攻期",
    "overbought_caution": "过热警戒期",
    "pullback_accumulation": "逆风蓄力期",
    "bear_defensive": "弱势防守期",
    "unknown": "待观察",
}


def format_conflict_reason_cn(reason: str) -> str:
    """将内部英文分歧/宽度标识转换为面向读者的自然中文说明。"""
    if not reason:
        return ""
    if reason.startswith("QQQ_SPY_DIVERGENCE:"):
        m_qqq = re.search(r"QQQ=([a-z_]+)", reason)
        m_spy = re.search(r"SPY=([a-z_]+)", reason)
        if m_qqq and m_spy:
            q_cn = REGIME_LABELS_CN.get(m_qqq.group(1), m_qqq.group(1))
            s_cn = REGIME_LABELS_CN.get(m_spy.group(1), m_spy.group(1))
            return f"QQQ（{q_cn}）与 SPY（{s_cn}）走势分化"
        return "QQQ 与 SPY 走势分化"
    if reason.startswith("INDEX_BREADTH_DIVERGENCE:"):
        m_pct = re.search(r"breadth_above_ma50=([0-9.]+%)", reason)
        if m_pct:
            return f"指数与市场宽度背离（仅 {m_pct.group(1)} 标的站上 MA50）"
        return "指数与市场宽度背离"
    if reason.startswith("WEAK_MARKET_BREADTH:"):
        m_pct = re.search(r"breadth_above_ma50=([0-9.]+%)", reason)
        if m_pct:
            return f"市场宽度偏弱（仅 {m_pct.group(1)} 标的站上 MA50）"
        return "市场宽度偏弱"
    mapping = {
        "MISSING_QQQ_FALLBACK_TO_SPY": "缺少 QQQ 数据，回退至 SPY 评估",
        "MISSING_SPY_FALLBACK_TO_QQQ": "缺少 SPY 数据，回退至 QQQ 评估",
        "MISSING_BOTH_QQQ_AND_SPY": "缺少 QQQ 与 SPY 行情数据",
        "STALE_QQQ_FALLBACK_TO_SPY": "QQQ 行情滞后于目标交易日，回退至 SPY 评估",
        "STALE_SPY_FALLBACK_TO_QQQ": "SPY 行情滞后于目标交易日，回退至 QQQ 评估",
        "STALE_BOTH_QQQ_AND_SPY": "QQQ 与 SPY 行情均滞后于目标交易日，无法确认大盘状态",
        "BENCHMARK_WINDOW_MISMATCH": "QQQ 与 SPY 相对强度窗口起止日不一致",
    }
    return mapping.get(reason, reason)


def format_conflict_reasons_cn(reasons: Iterable[str]) -> str:
    parts = [format_conflict_reason_cn(r) for r in reasons if r]
    return "；".join(parts)


def _currency_symbol(snap: "IndexSnapshot") -> str:
    sym = (snap.symbol or "").upper()
    if sym.endswith(".SS") or sym.endswith(".SZ"):
        return "¥"
    return "$"


@dataclass
class IndexSnapshot:
    symbol: str
    close: float
    change_1d_pct: float
    change_5d_pct: float
    ma20: float
    ma50: float
    dist_ma20_pct: float
    dist_ma50_pct: float
    rsi14: float
    is_above_ma20: bool
    is_above_ma50: bool
    name: str = ""
    unit: str = ""
    return_60d: Optional[float] = None
    return_120d: Optional[float] = None
    return_250d: Optional[float] = None
    as_of_date: Optional[date] = None
    window_start_dates: Dict[str, date] = field(default_factory=dict)


@dataclass
class MarketRegimeResult:
    regime_id: RegimeId
    regime_name: str
    regime_badge: str
    temperature: str
    bias_color: str
    tactical_guidance: str
    confidence: float = 1.0
    conflict_reasons: Tuple[str, ...] = field(default_factory=tuple)
    breadth_above_ma20_pct: Optional[float] = None
    breadth_above_ma50_pct: Optional[float] = None
    macro_narrative: str = ""
    as_of_session: Optional[date] = None
    raw_index_regime_id: Optional[RegimeId] = None
    raw_index_regime_name: Optional[str] = None
    breadth_sample_size: int = 0
    breadth_is_watchlist_only: bool = False
    benchmark_source: str = "QQQ+SPY"
    qqq: Optional[IndexSnapshot] = None
    spy: Optional[IndexSnapshot] = None
    gold: Optional[IndexSnapshot] = None
    silver: Optional[IndexSnapshot] = None
    oil: Optional[IndexSnapshot] = None
    gas: Optional[IndexSnapshot] = None
    btc: Optional[IndexSnapshot] = None
    eth: Optional[IndexSnapshot] = None
    cgb_30y: Optional[IndexSnapshot] = None
    cgb_10y: Optional[IndexSnapshot] = None
    cgb_short: Optional[IndexSnapshot] = None
    credit_chengtou: Optional[IndexSnapshot] = None
    credit_corp: Optional[IndexSnapshot] = None

    def to_market_context(
        self,
        breadth_above_ma20_pct: Optional[float] = None,
        breadth_above_ma50_pct: Optional[float] = None,
        *,
        above_ma20_count: Optional[int] = None,
        valid_ma20_count: Optional[int] = None,
        above_ma50_count: Optional[int] = None,
        valid_ma50_count: Optional[int] = None,
        expected_breadth_count: Optional[int] = None,
        min_breadth_sample_size: int = 50,
        min_breadth_coverage: float = 0.70,
        is_custom_watchlist: bool = False,
    ) -> MarketContext:
        b20_ratio: Optional[float] = None
        b50_ratio: Optional[float] = None
        b20_pct: Optional[float] = None
        b50_pct: Optional[float] = None
        sample_size = 0
        coverage_ratio: Optional[float] = None

        if valid_ma20_count is not None:
            if valid_ma20_count > 0 and above_ma20_count is not None:
                b20_ratio = above_ma20_count / valid_ma20_count
                b20_pct = round(b20_ratio * 100.0, 1)
        elif breadth_above_ma20_pct is not None:
            b20_pct = breadth_above_ma20_pct
            b20_ratio = breadth_above_ma20_pct / 100.0
        elif self.breadth_above_ma20_pct is not None:
            b20_pct = self.breadth_above_ma20_pct
            b20_ratio = self.breadth_above_ma20_pct / 100.0

        if valid_ma50_count is not None:
            sample_size = valid_ma50_count
            if expected_breadth_count is not None and expected_breadth_count > 0:
                coverage_ratio = valid_ma50_count / expected_breadth_count
            if valid_ma50_count > 0 and above_ma50_count is not None:
                b50_ratio = above_ma50_count / valid_ma50_count
                b50_pct = round(b50_ratio * 100.0, 1)
        elif breadth_above_ma50_pct is not None:
            b50_pct = breadth_above_ma50_pct
            b50_ratio = breadth_above_ma50_pct / 100.0
            sample_size = min_breadth_sample_size
            coverage_ratio = 1.0
        elif self.breadth_above_ma50_pct is not None:
            b50_pct = self.breadth_above_ma50_pct
            b50_ratio = self.breadth_above_ma50_pct / 100.0
            sample_size = self.breadth_sample_size or min_breadth_sample_size
            coverage_ratio = 1.0

        bench_returns: Dict[str, float] = {}
        bench_window_dates: Dict[str, Tuple[date, date]] = {}
        active_snaps = [s for s in (self.qqq, self.spy) if s is not None]
        if len(active_snaps) == 2:
            bench_source = "QQQ+SPY"
        elif len(active_snaps) == 1:
            bench_source = active_snaps[0].symbol
        else:
            bench_source = "unavailable"

        conflicts = list(self.conflict_reasons)
        for label, attr in (("60d", "return_60d"), ("120d", "return_120d"), ("250d", "return_250d")):
            eligible = [s for s in active_snaps if getattr(s, attr) is not None]
            if not eligible:
                continue
            start_dates = {
                s.window_start_dates.get(label)
                for s in eligible
                if label in s.window_start_dates
            }
            end_dates = {s.as_of_date for s in eligible if s.as_of_date is not None}
            if len(start_dates) > 1 or len(end_dates) > 1:
                if "BENCHMARK_WINDOW_MISMATCH" not in conflicts:
                    conflicts.append("BENCHMARK_WINDOW_MISMATCH")
                continue
            vals = [float(getattr(s, attr)) for s in eligible]
            bench_returns[label] = round(float(np.mean(vals)), 4)
            if len(start_dates) == 1 and len(end_dates) == 1:
                bench_window_dates[label] = (next(iter(start_dates)), next(iter(end_dates)))

        raw_id = self.raw_index_regime_id or self.regime_id
        raw_name = self.raw_index_regime_name or _REGIME_PRESENTATION[raw_id][0]
        regime_id = self.regime_id
        confidence = self.confidence

        breadth_representative = (
            not is_custom_watchlist
            and b50_ratio is not None
            and sample_size >= min_breadth_sample_size
            and (coverage_ratio is None or coverage_ratio >= min_breadth_coverage)
        )

        if breadth_representative and b50_ratio is not None:
            if regime_id == "bull_attack" and b50_ratio < 0.40:
                conflicts.append(f"INDEX_BREADTH_DIVERGENCE:breadth_above_ma50={b50_ratio * 100.0:.1f}%")
                confidence = round(max(0.35, confidence - 0.25), 2)
                regime_id = "pullback_accumulation"
            elif regime_id == "pullback_accumulation" and b50_ratio < 0.25:
                conflicts.append(f"WEAK_MARKET_BREADTH:breadth_above_ma50={b50_ratio * 100.0:.1f}%")
                regime_id = "bear_defensive"

        effective_name = _REGIME_PRESENTATION[regime_id][0]

        return MarketContext(
            as_of_session=self.as_of_session,
            regime_id=regime_id,
            regime_name=effective_name,
            confidence=confidence,
            conflict_reasons=tuple(dict.fromkeys(conflicts)),
            breadth_above_ma20_pct=b20_pct,
            breadth_above_ma50_pct=b50_pct,
            benchmark_returns=bench_returns,
            benchmark_window_dates=bench_window_dates,
            benchmark_source=bench_source,
            qqq_above_ma20=self.qqq.is_above_ma20 if self.qqq else None,
            qqq_above_ma50=self.qqq.is_above_ma50 if self.qqq else None,
            spy_above_ma20=self.spy.is_above_ma20 if self.spy else None,
            spy_above_ma50=self.spy.is_above_ma50 if self.spy else None,
            raw_regime=self,
            raw_index_regime_id=raw_id,
            raw_index_regime_name=raw_name,
            breadth_above_ma20_ratio=b20_ratio,
            breadth_above_ma50_ratio=b50_ratio,
            breadth_sample_size=sample_size,
            breadth_coverage_ratio=coverage_ratio,
            breadth_is_watchlist_only=is_custom_watchlist,
        )

    def with_effective_context(self, ctx: MarketContext) -> "MarketRegimeResult":
        """用最终生效的 MarketContext 同步展示名称、徽章、温度与指引，保证下游零口径分裂。"""
        eff_name, eff_badge, eff_temp, eff_color, eff_guidance = _REGIME_PRESENTATION[ctx.regime_id]
        return replace(
            self,
            regime_id=ctx.regime_id,
            regime_name=eff_name,
            regime_badge=eff_badge,
            temperature=eff_temp,
            bias_color=eff_color,
            tactical_guidance=eff_guidance,
            confidence=ctx.confidence,
            conflict_reasons=ctx.conflict_reasons,
            breadth_above_ma20_pct=ctx.breadth_above_ma20_pct,
            breadth_above_ma50_pct=ctx.breadth_above_ma50_pct,
            raw_index_regime_id=ctx.raw_index_regime_id or self.raw_index_regime_id or self.regime_id,
            raw_index_regime_name=ctx.raw_index_regime_name or self.raw_index_regime_name or self.regime_name,
            breadth_sample_size=ctx.breadth_sample_size,
            breadth_is_watchlist_only=ctx.breadth_is_watchlist_only,
            benchmark_source=ctx.benchmark_source,
        )

    def to_text(self) -> str:
        lines = [
            "==================================================",
            f"🌍 大盘宏观感知 (Market Regime): {self.regime_badge}",
            "--------------------------------------------------",
            f"市场状态: 【{self.regime_name}】 ({self.regime_id}) | "
            f"情绪温度: {self.temperature} | 置信度: {self.confidence:.0%}",
        ]
        if self.conflict_reasons:
            lines.append(f"指数分歧提示: {format_conflict_reasons_cn(self.conflict_reasons)}")
        if self.breadth_above_ma50_pct is not None:
            lines.append(f"市场宽度: 站上 MA50 占比 {self.breadth_above_ma50_pct:.1f}%")
        if self.qqq:
            lines.append(
                f"纳指 QQQ: ${self.qqq.close:.2f} ({self.qqq.change_1d_pct:+.2f}%) | "
                f"vs MA20: {self.qqq.dist_ma20_pct:+.2f}% | RSI(14): {self.qqq.rsi14:.1f}"
            )
        if self.spy:
            lines.append(
                f"标普 SPY: ${self.spy.close:.2f} ({self.spy.change_1d_pct:+.2f}%) | "
                f"vs MA20: {self.spy.dist_ma20_pct:+.2f}% | RSI(14): {self.spy.rsi14:.1f}"
            )

        macro_lines = []
        if self.gold or self.silver:
            metals = []
            if self.gold:
                metals.append(f"黄金 ${self.gold.close:.2f} ({self.gold.change_1d_pct:+.2f}%)")
            if self.silver:
                metals.append(f"白银 ${self.silver.close:.2f} ({self.silver.change_1d_pct:+.2f}%)")
            macro_lines.append(f"🪙 贵金属: {' | '.join(metals)}")
        if self.oil or self.gas:
            energies = []
            if self.oil:
                energies.append(f"WTI原油 ${self.oil.close:.2f} ({self.oil.change_1d_pct:+.2f}%)")
            if self.gas:
                energies.append(f"天然气 ${self.gas.close:.2f} ({self.gas.change_1d_pct:+.2f}%)")
            macro_lines.append(f"🛢️ 油气能源: {' | '.join(energies)}")
        if self.btc or self.eth:
            cryptos = []
            if self.btc:
                cryptos.append(f"BTC ${self.btc.close:,.2f} ({self.btc.change_1d_pct:+.2f}%)")
            if self.eth:
                cryptos.append(f"ETH ${self.eth.close:,.2f} ({self.eth.change_1d_pct:+.2f}%)")
            macro_lines.append(f"⚡ 数字资产: {' | '.join(cryptos)}")
        if self.cgb_30y or self.cgb_10y or self.cgb_short:
            cgbs = []
            if self.cgb_30y:
                cgbs.append(f"30年国债ETF ¥{self.cgb_30y.close:.2f} ({self.cgb_30y.change_1d_pct:+.2f}%)")
            if self.cgb_10y:
                cgbs.append(f"10年国债ETF ¥{self.cgb_10y.close:.2f} ({self.cgb_10y.change_1d_pct:+.2f}%)")
            if self.cgb_short:
                cgbs.append(f"短融ETF ¥{self.cgb_short.close:.2f} ({self.cgb_short.change_1d_pct:+.2f}%)")
            macro_lines.append(f"🇨🇳 中国利率债ETF: {' | '.join(cgbs)}")
        if self.credit_chengtou or self.credit_corp:
            credits = []
            if self.credit_chengtou:
                credits.append(f"城投债ETF ¥{self.credit_chengtou.close:.2f} ({self.credit_chengtou.change_1d_pct:+.2f}%)")
            if self.credit_corp:
                credits.append(f"公司债ETF ¥{self.credit_corp.close:.2f} ({self.credit_corp.change_1d_pct:+.2f}%)")
            macro_lines.append(f"🏢 中国信用债ETF: {' | '.join(credits)}")

        if macro_lines:
            lines.append("--------------------------------------------------")
            lines.extend(macro_lines)
            lines.append("--------------------------------------------------")

        if self.macro_narrative:
            lines.append(f"🌐 宏观主线: {self.macro_narrative}")
            lines.append("--------------------------------------------------")

        lines.append(f"战术指引: {self.tactical_guidance}")
        lines.append("==================================================")
        return "\n".join(lines)

    def to_html(self) -> str:
        def _fmt_idx(snap: Optional[IndexSnapshot]) -> str:
            if not snap:
                return "--"
            c = "#16a34a" if snap.change_1d_pct >= 0 else "#dc2626"
            return (
                f"<b>${snap.close:.2f}</b> "
                f"(<span style='color:{c}'><b>{snap.change_1d_pct:+.2f}%</b></span>) | "
                f"距MA20: <b>{snap.dist_ma20_pct:+.2f}%</b> | RSI: <b>{snap.rsi14:.1f}</b>"
            )

        def _fmt_badge(snap: Optional[IndexSnapshot]) -> str:
            if not snap:
                return "--"
            c = "#16a34a" if snap.change_1d_pct >= 0 else "#dc2626"
            cur = _currency_symbol(snap)
            price_str = f"{cur}{snap.close:,.2f}" if snap.close >= 1000 else f"{cur}{snap.close:.2f}"
            return f"<b>{price_str}</b> (<span style='color:{c}'><b>{snap.change_1d_pct:+.2f}%</b></span>)"

        macro_items = []
        if self.gold or self.silver:
            macro_items.append(f"<div style='margin-bottom:4px;'>🪙 <b>贵金属：</b>黄金 {_fmt_badge(self.gold)} | 白银 {_fmt_badge(self.silver)}</div>")
        if self.oil or self.gas:
            macro_items.append(f"<div style='margin-bottom:4px;'>🛢️ <b>油气能源：</b>WTI原油 {_fmt_badge(self.oil)} | 天然气 {_fmt_badge(self.gas)}</div>")
        if self.btc or self.eth:
            macro_items.append(f"<div style='margin-bottom:4px;'>⚡ <b>数字资产：</b>比特币 {_fmt_badge(self.btc)} | 以太币 {_fmt_badge(self.eth)}</div>")
        if self.cgb_30y or self.cgb_10y or self.cgb_short:
            macro_items.append(
                f"<div style='margin-bottom:4px;'>🇨🇳 <b>中国利率债ETF：</b>30年 {_fmt_badge(self.cgb_30y)} | 10年 {_fmt_badge(self.cgb_10y)} | 短融 {_fmt_badge(self.cgb_short)}</div>"
            )
        if self.credit_chengtou or self.credit_corp:
            macro_items.append(
                f"<div>🏢 <b>中国信用债ETF：</b>城投债 {_fmt_badge(self.credit_chengtou)} | 公司债 {_fmt_badge(self.credit_corp)}</div>"
            )

        macro_html = ""
        if macro_items:
            narrative_html = (
                f"<div style='margin-bottom:6px;padding:6px 10px;background-color:#f1f5f9;border-left:3px solid #0284c7;border-radius:4px;font-size:12.5px;color:#0f172a;'>"
                f"🌐 <b>大类资产主线定调：</b><span style='color:#0369a1;font-weight:600;'>{self.macro_narrative}</span></div>"
                if self.macro_narrative
                else ""
            )
            macro_html = (
                "<div style='background-color:#ffffff;border:1px solid #e2e8f0;border-radius:6px;padding:8px 12px;margin-top:6px;font-size:12.5px;color:#334155;'>"
                f"{narrative_html}{''.join(macro_items)}</div>"
            )

        conflict_html = ""
        if self.conflict_reasons:
            conflict_cn = format_conflict_reasons_cn(self.conflict_reasons)
            conflict_html = (
                f"<div style='margin-top:4px;font-size:12px;color:#b45309;'>"
                f"⚠️ <b>指数分歧 / 宽度提示：</b>{conflict_cn}（置信度 {self.confidence:.0%}）</div>"
            )
        breadth_html = (
            f" &nbsp;|&nbsp; <b>市场宽度（站上 MA50）：</b>{self.breadth_above_ma50_pct:.1f}%"
            if self.breadth_above_ma50_pct is not None
            else ""
        )

        return f"""
<div style="background-color: #f8fafc; border: 1px solid #e2e8f0; border-left: 6px solid {self.bias_color}; border-radius: 8px; padding: 14px 18px; margin-bottom: 20px; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
  <div style="display: flex; align-items: center; justify-content: space-between; margin-bottom: 8px;">
    <span style="font-size: 16px; font-weight: 700; color: #1e293b;">🌍 大盘宏观感知与大类资产联动</span>
    <span style="background-color: {self.bias_color}; color: white; padding: 3px 10px; border-radius: 12px; font-size: 13px; font-weight: 600;">{self.regime_badge}</span>
  </div>
  <div style="font-size: 14px; color: #334155; line-height: 1.6;">
    <div style="margin-bottom: 4px;">
      <b>市场环境评级：</b><span style="color: {self.bias_color}; font-weight: 700;">{self.regime_name}</span> &nbsp;|&nbsp;
      <b>市场情绪温度：</b>{self.temperature} &nbsp;|&nbsp;
      <b>置信度：</b>{self.confidence:.0%}{breadth_html}
    </div>
    <div style="margin-bottom: 4px; font-size: 13px; color: #475569;">
      <b>QQQ (纳指 100):</b> {_fmt_idx(self.qqq)}<br>
      <b>SPY (标普 500):</b> {_fmt_idx(self.spy)}
    </div>
    {conflict_html}
    {macro_html}
    <div style="background-color: #ffffff; border: 1px dashed #cbd5e1; border-radius: 6px; padding: 8px 12px; margin-top: 8px; font-size: 13px; color: #0f172a;">
      💡 <b>门禁与操作指引：</b>{self.tactical_guidance}
    </div>
  </div>
</div>
""".strip()


def _calc_snapshot(
    symbol: str,
    df: Optional[pd.DataFrame],
    name: str = "",
    unit: str = "",
    as_of_session: Optional[date] = None,
    require_exact_session: bool = False,
) -> Optional[IndexSnapshot]:
    if df is None or df.empty or "Close" not in df.columns:
        return None

    working = df.copy()
    if as_of_session is not None:
        working, _ = trim_to_completed_session(working, as_of_session)

    if working.empty:
        return None

    close_raw = pd.to_numeric(working["Close"], errors="coerce")
    valid_mask = np.isfinite(close_raw.to_numpy(dtype=float)) & (close_raw.to_numpy(dtype=float) > 0)
    valid_df = working.loc[valid_mask].copy()
    if len(valid_df) < 20:
        return None

    dates = [normalize_bar_date(idx) for idx in valid_df.index]
    last_date = dates[-1]
    if require_exact_session and as_of_session is not None and last_date != as_of_session:
        return None

    close = valid_df["Close"].astype(float)
    today_close = float(close.iloc[-1])
    prev_close = float(close.iloc[-2])

    if pd.isna(today_close) or pd.isna(prev_close) or prev_close <= 0:
        return None

    change_1d = (today_close - prev_close) / prev_close * 100.0
    c5 = float(close.iloc[-6]) if len(close) >= 6 else prev_close
    change_5d = (today_close - c5) / c5 * 100.0 if (c5 > 0 and pd.notna(c5)) else 0.0

    ma20_val = close.rolling(20).mean().iloc[-1]
    if pd.isna(ma20_val) or ma20_val <= 0:
        return None
    ma20 = float(ma20_val)

    ma50_val = close.rolling(50).mean().iloc[-1] if len(close) >= 50 else ma20
    ma50 = float(ma50_val) if pd.notna(ma50_val) and ma50_val > 0 else ma20

    dist_ma20 = (today_close - ma20) / ma20 * 100.0
    dist_ma50 = (today_close - ma50) / ma50 * 100.0

    rsi_series = compute_wilder_rsi(close, period=14)
    rsi14_val = rsi_series.iloc[-1]
    rsi14 = float(rsi14_val) if pd.notna(rsi14_val) else 50.0

    win_starts: Dict[str, date] = {}

    def _window_return(w: int, lbl: str) -> Optional[float]:
        if len(close) > w:
            base = float(close.iloc[-w - 1])
            if base > 0 and not np.isnan(base):
                win_starts[lbl] = dates[-w - 1]
                return round((today_close - base) / base, 4)
        return None

    r60 = _window_return(60, "60d")
    r120 = _window_return(120, "120d")
    r250 = _window_return(250, "250d")

    return IndexSnapshot(
        symbol=symbol,
        close=today_close,
        change_1d_pct=change_1d,
        change_5d_pct=change_5d,
        ma20=ma20,
        ma50=ma50,
        dist_ma20_pct=dist_ma20,
        dist_ma50_pct=dist_ma50,
        rsi14=rsi14,
        is_above_ma20=(today_close > ma20),
        is_above_ma50=(today_close > ma50),
        name=name,
        unit=unit,
        return_60d=r60,
        return_120d=r120,
        return_250d=r250,
        as_of_date=last_date,
        window_start_dates=win_starts,
    )


def _classify_single_index(snap: IndexSnapshot) -> RegimeId:
    if snap.is_above_ma20 and (snap.rsi14 >= 68.0 or snap.dist_ma20_pct >= 3.5):
        return "overbought_caution"
    if snap.is_above_ma20 and snap.is_above_ma50 and snap.rsi14 < 68.0:
        return "bull_attack"
    if not snap.is_above_ma50 and snap.rsi14 <= 38.0:
        return "bear_defensive"
    return "pullback_accumulation"


def _synthesize_qqq_spy_regime(
    qqq: Optional[IndexSnapshot],
    spy: Optional[IndexSnapshot],
) -> Tuple[RegimeId, float, Tuple[str, ...]]:
    """
    综合评估 QQQ 与 SPY 的市场状态，检测冲突并显式输出置信度与冲突原因。
    """
    if qqq is None and spy is None:
        return "unknown", 0.0, ("MISSING_BOTH_QQQ_AND_SPY",)
    if qqq is None:
        return _classify_single_index(spy), 0.65, ("MISSING_QQQ_FALLBACK_TO_SPY",)
    if spy is None:
        return _classify_single_index(qqq), 0.65, ("MISSING_SPY_FALLBACK_TO_QQQ",)

    r_qqq = _classify_single_index(qqq)
    r_spy = _classify_single_index(spy)
    if r_qqq == r_spy:
        return r_qqq, 0.95, ()

    conflicts = (f"QQQ_SPY_DIVERGENCE:QQQ={r_qqq},SPY={r_spy}",)

    # 任一主要指数进入恐慌破位防守 -> 保守降级
    if "bear_defensive" in (r_qqq, r_spy):
        if not qqq.is_above_ma50 and not spy.is_above_ma50:
            return "bear_defensive", 0.80, conflicts
        return "pullback_accumulation", 0.55, conflicts

    # 任一过热而另一处于健康多头 -> 偏谨慎超买预警或降级为中性蓄力
    if "overbought_caution" in (r_qqq, r_spy):
        if "bull_attack" in (r_qqq, r_spy):
            return "overbought_caution", 0.70, conflicts
        return "pullback_accumulation", 0.55, conflicts

    # bull_attack vs pullback_accumulation -> 降级为逆风/分化蓄力期，置信度降低
    return "pullback_accumulation", 0.60, conflicts


def _generate_macro_narrative(
    qqq: Optional[IndexSnapshot],
    spy: Optional[IndexSnapshot],
    gold: Optional[IndexSnapshot],
    oil: Optional[IndexSnapshot],
    btc: Optional[IndexSnapshot],
    cgb_30y: Optional[IndexSnapshot],
    cgb_10y: Optional[IndexSnapshot],
) -> str:
    parts = []
    if qqq and spy:
        if qqq.is_above_ma20 and spy.is_above_ma20:
            parts.append("QQQ 与 SPY 同步位于 20 日均线上方，风险偏好偏积极")
        elif not qqq.is_above_ma50 and not spy.is_above_ma50:
            parts.append("QQQ 与 SPY 均位于 50 日均线下方，市场处于防御区间")
        else:
            parts.append("QQQ 与 SPY 走势出现分化，以结构性轮动为主")
    elif qqq or spy:
        ref = qqq or spy
        parts.append("美股主要指数站上 MA20" if ref.is_above_ma20 else "美股主要指数承压于 MA20 下方")

    if btc:
        if btc.change_1d_pct > 1.5 or btc.is_above_ma20:
            parts.append("加密资产走势偏强")
        elif btc.change_1d_pct < -2.0:
            parts.append("加密资产波动回落")

    if oil and gold:
        if oil.change_1d_pct < 0 and gold.change_1d_pct >= 0:
            parts.append("原油回落、黄金偏强")
        elif oil.change_1d_pct > 1.5:
            parts.append("油价上行")
        elif gold.change_1d_pct > 1.0:
            parts.append("黄金走强")

    if cgb_30y or cgb_10y:
        bond_up = (cgb_30y and cgb_30y.change_1d_pct >= 0) or (cgb_10y and cgb_10y.change_1d_pct >= 0)
        parts.append("中国长端国债 ETF 价格偏强" if bond_up else "中国长端国债 ETF 价格震荡回落")

    if not parts:
        return "跨资产行情处于中性观察区间。"
    return "；".join(parts) + "。"


_REGIME_PRESENTATION: Dict[RegimeId, Tuple[str, str, str, str, str]] = {
    "bull_attack": (
        "顺风多头进攻期",
        "🚀 多头进攻",
        "75°C (健康活跃)",
        "#10b981",
        "QQQ 与 SPY 同步处于多头通道，允许全部正常股策略族运行；严格遵循各标的真实结构止损。",
    ),
    "overbought_caution": (
        "高位超买预警期",
        "⚠️ 超买预警",
        "88°C (偏热谨慎)",
        "#f59e0b",
        "主要指数短期偏离均线较远或 RSI 偏高，门禁已屏蔽 TTM 挤压释放，放行成长、强势突破、回踩与背离标的。",
    ),
    "pullback_accumulation": (
        "震荡回踩蓄力期",
        "🛡️ 分化蓄力",
        "48°C (中性分化)",
        "#3b82f6",
        "指数处于均线震荡或 QQQ/SPY 分化区间，门禁已屏蔽追高突破与 TTM 挤压，以质量成长、趋势回踩与超跌背离标的为主。",
    ),
    "bear_defensive": (
        "弱势破位防守期",
        "❄️ 弱势防守",
        "25°C (防御区)",
        "#ef4444",
        "主要指数跌破 50 日均线且动能偏弱，策略门禁已自动屏蔽进攻与趋势策略，仅保留高流动性 MACD 水下底背离观察。",
    ),
    "unknown": (
        "大盘数据未就绪",
        "⚪ 未知状态",
        "--",
        "#64748b",
        "无法完整获取 QQQ/SPY 基准行情，默认按中性防御门禁处理。",
    ),
}


def detect_market_regime(
    datasource,
    as_of_session: Optional[date] = None,
) -> MarketRegimeResult:
    """
    拉取 QQQ、SPY 及跨资产行情（采用独立 benchmark 限流与已完成日线截断），
    输出综合 QQQ + SPY 的 MarketRegimeResult。
    """
    symbols = [
        "QQQ", "SPY", "GC=F", "SI=F", "CL=F", "NG=F", "BTC-USD", "ETH-USD",
        "511090.SS", "511260.SS", "511360.SS", "511220.SS", "511030.SS",
    ]
    histories: Dict[str, pd.DataFrame] = {}

    if hasattr(datasource, "history_batch"):
        try:
            try:
                histories = datasource.history_batch(symbols, days=265, is_benchmark=True)
            except TypeError:
                histories = datasource.history_batch(symbols, days=265)
        except Exception as e:
            print(f"[WARN] 批量获取宏观大类资产失败: {e}")

    for s in symbols:
        if s not in histories or histories[s] is None or histories[s].empty:
            if hasattr(datasource, "history"):
                try:
                    try:
                        df = datasource.history(s, days=265, is_benchmark=True)
                    except TypeError:
                        df = datasource.history(s, days=265)
                    if df is not None and not df.empty:
                        histories[s] = df
                except Exception:
                    pass

    # 基准指数必须与目标交易日严格同日对齐，滞后快照不可进入大盘定调
    require_exact = as_of_session is not None
    qqq_raw = histories.get("QQQ")
    spy_raw = histories.get("SPY")
    qqq_snap = _calc_snapshot(
        "QQQ",
        qqq_raw,
        name="纳指 100",
        as_of_session=as_of_session,
        require_exact_session=require_exact,
    )
    spy_snap = _calc_snapshot(
        "SPY",
        spy_raw,
        name="标普 500",
        as_of_session=as_of_session,
        require_exact_session=require_exact,
    )
    qqq_was_stale = qqq_snap is None and qqq_raw is not None and not qqq_raw.empty
    spy_was_stale = spy_snap is None and spy_raw is not None and not spy_raw.empty

    # 非美股时区大类资产不做美股日历强截断，保留各自真实最新日期
    gold_snap = _calc_snapshot("GC=F", histories.get("GC=F"), name="黄金", unit="美元/盎司")
    silver_snap = _calc_snapshot("SI=F", histories.get("SI=F"), name="白银", unit="美元/盎司")
    oil_snap = _calc_snapshot("CL=F", histories.get("CL=F"), name="WTI原油", unit="美元/桶")
    gas_snap = _calc_snapshot("NG=F", histories.get("NG=F"), name="天然气", unit="美元/MMBtu")
    btc_snap = _calc_snapshot("BTC-USD", histories.get("BTC-USD"), name="比特币", unit="USD")
    eth_snap = _calc_snapshot("ETH-USD", histories.get("ETH-USD"), name="以太币", unit="USD")

    cgb_30y_snap = _calc_snapshot("511090.SS", histories.get("511090.SS"), name="30年国债ETF")
    cgb_10y_snap = _calc_snapshot("511260.SS", histories.get("511260.SS"), name="10年国债ETF")
    cgb_short_snap = _calc_snapshot("511360.SS", histories.get("511360.SS"), name="短融ETF")
    credit_chengtou_snap = _calc_snapshot("511220.SS", histories.get("511220.SS"), name="城投债ETF")
    credit_corp_snap = _calc_snapshot("511030.SS", histories.get("511030.SS"), name="公司债ETF")

    regime_id, confidence, conflicts_raw = _synthesize_qqq_spy_regime(qqq_snap, spy_snap)
    conflicts_list = list(conflicts_raw)
    if qqq_was_stale and spy_was_stale:
        conflicts_list = ["STALE_BOTH_QQQ_AND_SPY"]
    elif qqq_was_stale and spy_snap is not None:
        conflicts_list = [
            "STALE_QQQ_FALLBACK_TO_SPY" if c == "MISSING_QQQ_FALLBACK_TO_SPY" else c
            for c in conflicts_list
        ]
    elif spy_was_stale and qqq_snap is not None:
        conflicts_list = [
            "STALE_SPY_FALLBACK_TO_QQQ" if c == "MISSING_SPY_FALLBACK_TO_QQQ" else c
            for c in conflicts_list
        ]
    conflicts = tuple(conflicts_list)

    if qqq_snap and spy_snap:
        bench_src = "QQQ+SPY"
    elif qqq_snap:
        bench_src = "QQQ"
    elif spy_snap:
        bench_src = "SPY"
    else:
        bench_src = "unavailable"

    name, badge, temp, color, guidance = _REGIME_PRESENTATION[regime_id]
    macro_narrative = _generate_macro_narrative(
        qqq=qqq_snap,
        spy=spy_snap,
        gold=gold_snap,
        oil=oil_snap,
        btc=btc_snap,
        cgb_30y=cgb_30y_snap,
        cgb_10y=cgb_10y_snap,
    )

    return MarketRegimeResult(
        regime_id=regime_id,
        regime_name=name,
        regime_badge=badge,
        temperature=temp,
        bias_color=color,
        tactical_guidance=guidance,
        confidence=confidence,
        conflict_reasons=conflicts,
        macro_narrative=macro_narrative,
        as_of_session=as_of_session,
        raw_index_regime_id=regime_id,
        raw_index_regime_name=name,
        benchmark_source=bench_src,
        qqq=qqq_snap,
        spy=spy_snap,
        gold=gold_snap,
        silver=silver_snap,
        oil=oil_snap,
        gas=gas_snap,
        btc=btc_snap,
        eth=eth_snap,
        cgb_30y=cgb_30y_snap,
        cgb_10y=cgb_10y_snap,
        cgb_short=cgb_short_snap,
        credit_chengtou=credit_chengtou_snap,
        credit_corp=credit_corp_snap,
    )
