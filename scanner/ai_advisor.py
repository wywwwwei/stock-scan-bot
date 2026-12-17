import html
import re
from typing import Any, List, Optional, Sequence
import requests

from scanner.config.ai import (
    AI_ENABLED,
    AI_MAX_STOCKS_CONTEXT,
    AI_MAX_TOKENS,
    AI_TEMPERATURE,
    AI_THINKING_ENABLED,
    DEEPSEEK_API_KEY,
    DEEPSEEK_BASE_URL,
    DEEPSEEK_MODEL,
    DEEPSEEK_TIMEOUT_SEC,
)
from scanner.market_regime import format_conflict_reasons_cn
from scanner.models.profile import (
    EQUITY_PROFILES,
    LARGE_CAP_VALUE_PROFILE,
    MIDCAP_GROWTH_PROFILE,
)
from scanner.ranking import CandidateScore


_AI_PROFILE_LABELS = {
    LARGE_CAP_VALUE_PROFILE: "大市值核心低价区(≥$20B)",
    MIDCAP_GROWTH_PROFILE: "中市值超级成长主升($2B~$15B)",
}

_AI_STRATEGY_LABELS = {
    "large_cap_deep_value": "大市值核心低价区",
    "large_cap_macd_div": "大市值水下MACD底背离",
    "midcap_vcp_breakout": "中盘业绩VCP突破",
    "midcap_rs_stage2_breakout": "中盘强RS主升突破",
    "microcap_post_surge_flag": "微盘强势旗形",
    "quality_growth_trend": "价值成长趋势",
    "momentum_breakout": "主升新高突破",
    "trend_continuation": "趋势缩量延续",
    "volatility_expansion": "TTM波动率挤压释放",
    "mean_reversion_exhaustion": "超跌底背离反弹",
    "penny_base_ignition": "微盘仙股起爆",
}

_AI_SETUP_LABELS = {
    "deep_value_ma200_reclaim": "深度低价区重站MA5",
    "deep_value_reclaim": "深度低价区重站MA5",
    "large_cap_macd_div": "大盘水下MACD底背离",
    "vcp_stage2_breakout": "Stage 2波动收缩VCP突破",
    "rs_stage2_breakout": "强相对强度Stage 2突破",
    "microcap_post_surge_flag": "暴涨后缩量强势旗形",
    "rsi_div": "RSI底背离",
    "macd_div": "MACD底背离",
    "rsi_div+macd_div": "RSI+MACD双底背离",
    "ma20_pullback": "MA20缩量回踩",
    "pocket_pivot": "机构口袋支点",
    "stage2_breakout": "Stage 2放量突破",
    "ma50_pullback": "MA50缩量回踩",
    "ttm_squeeze": "TTM挤压释放",
    "52w_high": "52周新高突破",
    "ath_breakout": "历史新高突破",
}

_AI_EVIDENCE_LABELS = {
    "drawdown_52w": "距52周高点回撤",
    "dist_ma200_pct": "距MA200",
    "min_rsi_10d": "近10日最低RSI",
    "quality_floor": "市值与盈利质量底线",
    "vcp_contraction": "VCP波动收敛",
    "growth_pillars": "市值与业绩支柱",
    "prior_surge_pct": "前脉冲涨幅",
    "flag_vol_ratio": "旗形缩量比",
    "gain_retention": "涨幅守住比例",
    "rsi_divergence": "RSI背离幅度",
    "macd_divergence": "MACD背离幅度",
    "dist_ma20_pct": "距MA20",
    "atr14": "ATR14",
    "abs_ma20_dist": "距MA20偏离",
    "vol_ratio_20": "20日量比",
    "vol_ratio_50": "50日量比",
    "pocket_ratio": "口袋支点量比",
    "squeeze_bars": "挤压天数",
    "squeeze_momentum": "挤压动量",
    "rel_strength_score": "相对强度",
    "rel_strength_status": "相对强度状态",
    "rev_growth": "营收增速",
    "eps_growth": "EPS增速",
    "roe": "ROE",
    "op_margin": "营业利润率",
    "breakout_pct": "突破幅度",
}


def _format_inline_markdown(escaped_text: str) -> str:
    """对已 HTML 转义的单行文本执行安全的行内 Markdown 渲染（不破坏 0.5*ATR14 等乘号）。"""
    out = re.sub(
        r"`([^`]+)`",
        r'<code style="background-color:#f1f5f9;color:#334155;padding:1px 4px;border-radius:3px;font-size:12px;">\1</code>',
        escaped_text,
    )
    out = re.sub(
        r"\*\*(.+?)\*\*",
        r'<strong style="color:#1e1b4b;">\1</strong>',
        out,
    )
    out = re.sub(
        r"(?<!\w)\*(?!\s)([^\*]+?)(?<!\s)\*(?!\w)",
        r"<em>\1</em>",
        out,
    )
    return out


def _is_table_separator_line(line: str) -> bool:
    stripped = line.strip()
    if "|" not in stripped:
        return False
    inner = stripped.strip("|").strip()
    if not inner:
        return False
    cells = [c.strip() for c in inner.split("|")]
    return all(bool(re.fullmatch(r":?-{2,}:?", c)) for c in cells)


def _split_table_row(line: str) -> List[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [c.strip() for c in stripped.split("|")]


def _render_markdown_table(header_line: str, body_lines: List[str]) -> str:
    headers = _split_table_row(header_line)
    th_html = "".join(
        f"<th style='background-color:#f1f5f9;color:#334155;font-weight:600;text-align:left;"
        f"padding:6px 10px;border:1px solid #cbd5e1;white-space:nowrap;'>"
        f"{_format_inline_markdown(html.escape(h))}</th>"
        for h in headers
    )
    rows_html: List[str] = []
    for idx, raw_row in enumerate(body_lines):
        cells = _split_table_row(raw_row)
        # 对齐列数，防止缺列导致表格错位
        if len(cells) < len(headers):
            cells.extend([""] * (len(headers) - len(cells)))
        elif len(cells) > len(headers) and headers:
            cells = cells[: len(headers) - 1] + [" | ".join(cells[len(headers) - 1 :])]
        bg = "#f8fafc" if idx % 2 == 1 else "#ffffff"
        td_html = "".join(
            f"<td style='padding:6px 10px;border:1px solid #e2e8f0;color:#1e293b;vertical-align:top;'>"
            f"{_format_inline_markdown(html.escape(c))}</td>"
            for c in cells
        )
        rows_html.append(f"<tr style='background-color:{bg};'>{td_html}</tr>")

    return (
        "<div style='overflow-x:auto;margin:8px 0 12px 0;'>"
        "<table style='border-collapse:collapse;width:100%;font-size:12.5px;"
        "font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif;'>"
        f"<thead><tr>{th_html}</tr></thead>"
        f"<tbody>{''.join(rows_html)}</tbody>"
        "</table></div>"
    )


def _markdown_to_html(md_text: str) -> str:
    """将标准 Markdown（含标题、表格、列表、引用、分割线与行内样式）安全转换为邮件兼容 HTML。"""
    if not md_text:
        return ""

    raw_lines = md_text.replace("\r\n", "\n").split("\n")
    out: List[str] = []
    in_ul = False
    in_ol = False
    i = 0
    n = len(raw_lines)

    def _close_lists() -> None:
        nonlocal in_ul, in_ol
        if in_ul:
            out.append("</ul>")
            in_ul = False
        if in_ol:
            out.append("</ol>")
            in_ol = False

    while i < n:
        line = raw_lines[i]
        stripped = line.strip()

        if not stripped:
            _close_lists()
            i += 1
            continue

        # 1) Markdown 表格块（表头行 + |---| 分隔行 + 数据行）
        if (
            "|" in stripped
            and i + 1 < n
            and _is_table_separator_line(raw_lines[i + 1])
        ):
            _close_lists()
            header_line = stripped
            i += 2
            body_lines: List[str] = []
            while i < n:
                row_s = raw_lines[i].strip()
                if not row_s or "|" not in row_s:
                    break
                body_lines.append(row_s)
                i += 1
            out.append(_render_markdown_table(header_line, body_lines))
            continue

        # 2) 分割线
        if re.fullmatch(r"[-*_]{3,}", stripped):
            _close_lists()
            out.append('<hr style="border:none;border-top:1px solid #e2e8f0;margin:12px 0;">')
            i += 1
            continue

        # 3) 标题（# / ## / ### / ####），绝不外包 <p>
        m_heading = re.match(r"^(#{1,4})\s+(.+)$", stripped)
        if m_heading:
            _close_lists()
            level = len(m_heading.group(1))
            title_html = _format_inline_markdown(html.escape(m_heading.group(2).strip()))
            if level <= 2:
                out.append(
                    f'<h3 style="color:#3b0764;font-size:15px;margin:14px 0 8px 0;">{title_html}</h3>'
                )
            elif level == 3:
                out.append(
                    f'<h4 style="color:#4c1d95;font-size:14px;margin:12px 0 6px 0;'
                    f'border-left:3px solid #7c3aed;padding-left:8px;">{title_html}</h4>'
                )
            else:
                out.append(
                    f'<h5 style="color:#5b21b6;font-size:13px;margin:10px 0 5px 0;">{title_html}</h5>'
                )
            i += 1
            continue

        # 4) 引用块 (> ...)
        if stripped.startswith(">"):
            _close_lists()
            quote_lines: List[str] = []
            while i < n and raw_lines[i].strip().startswith(">"):
                q_text = re.sub(r"^>\s?", "", raw_lines[i].strip())
                quote_lines.append(_format_inline_markdown(html.escape(q_text)))
                i += 1
            out.append(
                '<blockquote style="margin:8px 0;padding:8px 12px;background-color:#f8fafc;'
                'border-left:3px solid #7c3aed;color:#374151;line-height:1.55;border-radius:0 4px 4px 0;">'
                f"{'<br>'.join(quote_lines)}</blockquote>"
            )
            continue

        # 5) 无序列表 (- / * / •)
        m_ul = re.match(r"^[-*•]\s+(.+)$", stripped)
        if m_ul:
            if in_ol:
                out.append("</ol>")
                in_ol = False
            if not in_ul:
                out.append('<ul style="margin:4px 0 8px 18px;padding:0;color:#374151;">')
                in_ul = True
            item_html = _format_inline_markdown(html.escape(m_ul.group(1)))
            out.append(f'<li style="margin:3px 0;line-height:1.55;">{item_html}</li>')
            i += 1
            continue

        # 6) 有序列表 (1. ...)
        m_ol = re.match(r"^\d+\.\s+(.+)$", stripped)
        if m_ol:
            if in_ul:
                out.append("</ul>")
                in_ul = False
            if not in_ol:
                out.append('<ol style="margin:4px 0 8px 20px;padding:0;color:#374151;">')
                in_ol = True
            item_html = _format_inline_markdown(html.escape(m_ol.group(1)))
            out.append(f'<li style="margin:3px 0;line-height:1.55;">{item_html}</li>')
            i += 1
            continue

        # 7) 普通段落
        _close_lists()
        p_html = _format_inline_markdown(html.escape(stripped))
        out.append(f'<p style="margin:4px 0 6px 0;line-height:1.6;color:#374151;">{p_html}</p>')
        i += 1

    _close_lists()
    return "\n".join(out)


class AIAdvisorResult:
    def __init__(self, content: str, model_name: str = DEEPSEEK_MODEL):
        self.content = content.strip() if content else ""
        self.model_name = model_name

    def to_text(self) -> str:
        if not self.content:
            return ""
        return "\n".join(
            [
                "==================================================",
                f"🤖 AI 首席复盘与操盘解释 ({self.model_name})",
                "--------------------------------------------------",
                self.content,
                "==================================================",
            ]
        )

    def to_html(self) -> str:
        if not self.content:
            return ""
        body_html = _markdown_to_html(self.content)
        if not body_html.strip():
            return ""
        return f"""
<div style="background: linear-gradient(135deg, #f5f3ff 0%, #ede9fe 100%); border: 1px solid #ddd6fe; border-left: 6px solid #7c3aed; border-radius: 8px; padding: 14px 18px; margin-bottom: 22px; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif;">
  <div style="display: flex; align-items: center; justify-content: space-between; margin-bottom: 8px;">
    <span style="font-size: 15.5px; font-weight: 700; color: #5b21b6;">🤖 AI 首席复盘与候选解释</span>
    <span style="background-color: #7c3aed; color: #ffffff; padding: 2px 9px; border-radius: 12px; font-size: 11px; font-weight: 600;">{self.model_name}</span>
  </div>
  <div style="background-color: #ffffff; border: 1px solid #e9d5ff; border-radius: 6px; padding: 12px 16px; font-size: 13px;">
    {body_html}
  </div>
  <div style="margin-top: 6px; font-size: 11px; color: #7c3aed; text-align: right; font-style: italic;">
    💡 提示：AI 仅基于代码确定性排名的 Top N 与实际输入字段进行解释，不参与候选初筛与排序。
  </div>
</div>
""".strip()


def build_system_prompt() -> str:
    """
    构建 AI 复盘系统提示词：
    - 严禁编造输入中不存在的数据（例如输入只有债券 ETF 价格，没有国债收益率曲线时，
      严禁臆造 10Y/30Y 收益率数字，必须明确写“数据不足”）；
    - AI 只解释已由代码确定性排名的 Top N 候选，不拥有选股初筛或改写结构止损的权限。
    """
    return (
        "你是一名严谨的量化研究分析师。你的职责仅是对系统代码已经完成确定性评分和排序的盘后候选清单与跨资产行情进行客观解读。\n\n"
        "【硬性事实边界（必须严格遵守）】：\n"
        "1. 只能引用下方输入数据中明确出现的字段和数值；\n"
        "2. 严禁补造或猜测输入中未提供的数据！例如输入仅提供中国国债/信用债 ETF 的价格、涨跌幅与 RSI，并未提供国债到期收益率曲线或信用利差基点时，必须明确写“收益率曲线数据不足，仅能基于 ETF 价格与 RSI 观察”，绝不允许编造具体收益率百分比买入点位；\n"
        "3. 不得编造历史胜率、盈亏比或承诺收益；所有风险位须直接引用候选中的参考入场价、结构失效位与初始止损位；\n"
        "4. 请使用自然流畅的中文专业金融术语表达，不要在正文中直接输出内部英文代码标识符（如 bear_defensive、pullback_accumulation、rsi_divergence、dist_ma20_pct、auto_adjusted 等）。\n\n"
        "【输出结构（标准 Markdown，简洁高信息密度）】：\n"
        "### 1. 🌍【大盘环境与门禁解读】\n"
        "- 结合 QQQ/SPY、置信度、指数分歧提示与市场宽度，总结当前市场风险环境；\n"
        "### 2. 🌐【跨资产量价观察（严格基于输入字段）】\n"
        "- 简要点评金银、油气、BTC/ETH 及中国债券 ETF 的价格趋势与 RSI 状态；缺失收益率/利差数据时明确标注“数据不足”；\n"
        "### 3. ⭐【确定性排名 Top 候选结构解读】\n"
        "- 仅针对系统已排序的正常股候选，剖析其命中依据、结构失效位与初始止损依据；\n"
        "### 4. ⚠️【风险与局限提示】\n"
        "- 指出扫描是否完整、历史长度是否完整、波动差异与事件风险提示。"
    )


def format_context_for_ai(
    candidates: Sequence[CandidateScore],
    market_regime: Optional[Any] = None,
    *,
    market_context: Optional[Any] = None,
    is_partial: bool = False,
    run_status: str = "complete",
) -> str:
    """
    构建确定性的 AI 上下文：
    - 只接收已经过 CandidateRanker 去重、配额与固定排序的 standard-equity 候选列表；
    - 绝不混入 microcap-experimental 候选；
    - 相同输入产生 100% 字节一致的上下文字符串。
    """
    lines: List[str] = []

    if run_status == "failed":
        lines.append("【❌ 扫描状态提示】：本轮扫描为 FAILED（未能获取有效标的日线），请勿将其解释为正常 0 命中。")
        lines.append("")
    elif is_partial or run_status == "partial":
        lines.append("【⚠️ 扫描完整性提示】：本轮扫描为 PARTIAL（不完整扫描），存在预算耗尽或数据源缺口。")
        lines.append("")

    lines.append("【一、美股大盘宏观感知数据】")
    if market_context is not None or market_regime is not None:
        eff_name = (
            getattr(market_context, "regime_name", "")
            if market_context is not None
            else ""
        ) or (getattr(market_regime, "regime_name", "未知") if market_regime is not None else "未知")
        eff_conf = (
            getattr(market_context, "confidence", 1.0)
            if market_context is not None
            else getattr(market_regime, "confidence", 1.0)
        )
        lines.append(f"- 有效市场环境评级: {eff_name} （规则置信度={eff_conf:.0%}）")
        if market_context is not None:
            raw_id = getattr(market_context, "raw_index_regime_id", None)
            raw_name = getattr(market_context, "raw_index_regime_name", None)
            if raw_id and raw_id != getattr(market_context, "regime_id", None) and raw_name:
                lines.append(f"- 原始指数判定（降级前）: {raw_name}")
        conflicts = (
            getattr(market_context, "conflict_reasons", ())
            if market_context is not None
            else getattr(market_regime, "conflict_reasons", ())
        )
        if conflicts:
            lines.append(f"- 指数/宽度分歧: {format_conflict_reasons_cn(conflicts)}")
        b50 = (
            getattr(market_context, "breadth_above_ma50_pct", None)
            if market_context is not None
            else getattr(market_regime, "breadth_above_ma50_pct", None)
        )
        if b50 is not None:
            lines.append(f"- 市场宽度 (站上 MA50 比例): {b50:.1f}%")
        qqq = getattr(market_regime, "qqq", None) if market_regime is not None else None
        if qqq:
            q_date = f", 行情日: {qqq.as_of_date}" if getattr(qqq, "as_of_date", None) else ""
            lines.append(
                f"- 纳指 QQQ: 收盘 ${qqq.close:.2f} ({qqq.change_1d_pct:+.2f}%), "
                f"距MA20: {qqq.dist_ma20_pct:+.2f}%, RSI14: {qqq.rsi14:.1f}{q_date}"
            )
        spy = getattr(market_regime, "spy", None) if market_regime is not None else None
        if spy:
            s_date = f", 行情日: {spy.as_of_date}" if getattr(spy, "as_of_date", None) else ""
            lines.append(
                f"- 标普 SPY: 收盘 ${spy.close:.2f} ({spy.change_1d_pct:+.2f}%), "
                f"距MA20: {spy.dist_ma20_pct:+.2f}%, RSI14: {spy.rsi14:.1f}{s_date}"
            )
    else:
        lines.append("- 未提供大盘宏观感知数据（数据不足）")

    lines.append("")
    lines.append("【二、跨资产 ETF/期货价格快照（注：仅含价格/涨跌/RSI，不含国债收益率曲线；各资产单独标注行情日期）】")
    if market_regime is not None:
        macro_assets = [
            ("黄金 (GC=F)", "$", getattr(market_regime, "gold", None)),
            ("白银 (SI=F)", "$", getattr(market_regime, "silver", None)),
            ("WTI原油 (CL=F)", "$", getattr(market_regime, "oil", None)),
            ("天然气 (NG=F)", "$", getattr(market_regime, "gas", None)),
            ("比特币 (BTC-USD)", "$", getattr(market_regime, "btc", None)),
            ("以太币 (ETH-USD)", "$", getattr(market_regime, "eth", None)),
            ("30年国债ETF (511090.SS，仅ETF价格)", "¥", getattr(market_regime, "cgb_30y", None)),
            ("10年国债ETF (511260.SS，仅ETF价格)", "¥", getattr(market_regime, "cgb_10y", None)),
            ("短融ETF (511360.SS，仅ETF价格)", "¥", getattr(market_regime, "cgb_short", None)),
            ("城投债ETF (511220.SS，仅ETF价格)", "¥", getattr(market_regime, "credit_chengtou", None)),
            ("公司债ETF (511030.SS，仅ETF价格)", "¥", getattr(market_regime, "credit_corp", None)),
        ]
        found_any = False
        for label, cur, snap in macro_assets:
            if snap is not None:
                found_any = True
                snap_date = (
                    f", 日期: {snap.as_of_date}"
                    if getattr(snap, "as_of_date", None) is not None
                    else ""
                )
                lines.append(
                    f"- {label}: {cur}{snap.close:,.2f} (1d: {snap.change_1d_pct:+.2f}%, "
                    f"5d: {snap.change_5d_pct:+.2f}%, RSI14: {snap.rsi14:.1f}, 距MA20: {snap.dist_ma20_pct:+.2f}%{snap_date})"
                )
        if not found_any:
            lines.append("- 跨资产行情数据不足")
    else:
        lines.append("- 跨资产行情数据不足")

    lines.append("")
    lines.append("【三、主权益确定性排名候选清单（已按市值分层、已去重、已过大盘风控门禁；微盘观察区已隔离）】")

    std_candidates = [c for c in candidates if c.profile_id in EQUITY_PROFILES]
    std_candidates = std_candidates[:AI_MAX_STOCKS_CONTEXT]

    if not std_candidates:
        lines.append("- 当前无命中候选标的。")
    else:
        for idx, cand in enumerate(std_candidates, start=1):
            prof_cn = _AI_PROFILE_LABELS.get(cand.profile_id, "")
            prof_seg = f"分层={prof_cn} | " if prof_cn else ""
            strat_cn = _AI_STRATEGY_LABELS.get(cand.primary_strategy_id, cand.primary_strategy_id)
            setup_cn = _AI_SETUP_LABELS.get(cand.primary_setup_type, cand.primary_setup_type)
            hist_cn = "完整" if cand.history_quality == "full" else "部分（次新股）"
            ev_status_cn = ""
            if cand.event_status == "unknown":
                ev_status_cn = " | 财报事件=待人工核验"
            elif cand.event_status == "checked_clear":
                ev_status_cn = " | 财报事件=已核验窗外"
            ev_parts = []
            for e in cand.evidence[:4]:
                ev_label = _AI_EVIDENCE_LABELS.get(e.name, e.name)
                if e.name in ("dist_ma20_pct", "drawdown_52w", "dist_ma200_pct") and e.detail:
                    ev_parts.append(f"{ev_label}={e.detail}")
                elif e.detail and e.name != "atr14":
                    ev_parts.append(f"{ev_label}={e.value} ({e.detail})")
                else:
                    ev_parts.append(f"{ev_label}={e.value}")
            ev_txt = "；".join(ev_parts)
            lines.append(
                f"{idx}. {cand.symbol} | {prof_seg}评分={cand.total_score:.1f} | "
                f"策略={strat_cn}（{setup_cn}） | "
                f"参考入场=${cand.entry_reference:.2f}, 结构失效位=${cand.invalidation_level:.2f}, "
                f"初始止损=${cand.initial_stop:.2f} | "
                f"历史数据={hist_cn}{ev_status_cn} | 依据: {ev_txt}"
            )

    return "\n".join(lines)


def generate_ai_advice(
    candidates: Sequence[CandidateScore],
    market_regime: Optional[Any] = None,
    *,
    market_context: Optional[Any] = None,
    is_partial: bool = False,
    run_status: str = "complete",
) -> Optional[AIAdvisorResult]:
    """
    调用 DeepSeek API 对已确定性排序的 Standard Equity 候选进行解释。
    关闭 AI 时不影响任何候选、分数或排序。
    """
    if not AI_ENABLED:
        return None

    if not DEEPSEEK_API_KEY:
        print("[INFO] DEEPSEEK_API_KEY 未配置，跳过 AI 复盘解释")
        return None

    context_text = format_context_for_ai(
        candidates,
        market_regime=market_regime,
        market_context=market_context,
        is_partial=is_partial,
        run_status=run_status,
    )
    system_prompt = build_system_prompt()

    endpoint = f"{DEEPSEEK_BASE_URL.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {DEEPSEEK_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": DEEPSEEK_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": context_text},
        ],
        "thinking": {"type": "enabled" if AI_THINKING_ENABLED else "disabled"},
        "max_tokens": AI_MAX_TOKENS,
        "stream": False,
    }
    if not AI_THINKING_ENABLED:
        payload["temperature"] = AI_TEMPERATURE

    try:
        resp = requests.post(
            endpoint,
            json=payload,
            headers=headers,
            timeout=DEEPSEEK_TIMEOUT_SEC,
        )
        if resp.status_code == 200:
            data = resp.json()
            choices = data.get("choices", [])
            if not choices:
                return None
            choice = choices[0]
            message = choice.get("message", {})
            content = (message.get("content") or "").strip()
            reasoning = (message.get("reasoning_content") or "").strip()
            final_content = content or reasoning
            if not final_content:
                return None
            return AIAdvisorResult(content=final_content, model_name=DEEPSEEK_MODEL)
        print(f"[WARN] DeepSeek API 返回状态码 {resp.status_code}")
        return None
    except requests.exceptions.Timeout:
        print(f"[WARN] DeepSeek API 请求超时（阈值 {DEEPSEEK_TIMEOUT_SEC} 秒），跳过 AI 解释")
        return None
    except Exception as e:
        print(f"[WARN] DeepSeek API 调用失败: {e}，跳过 AI 解释")
        return None
