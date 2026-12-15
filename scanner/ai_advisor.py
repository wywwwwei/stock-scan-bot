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
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.ranking import CandidateScore


def _markdown_to_html(md_text: str) -> str:
    if not md_text:
        return ""
    text = html.escape(md_text)
    text = re.sub(
        r"^###\s+(.*?)$",
        r'<h4 style="color: #4c1d95; font-size: 14px; margin: 12px 0 6px 0; border-left: 3px solid #7c3aed; padding-left: 8px;">\1</h4>',
        text,
        flags=re.MULTILINE,
    )
    text = re.sub(
        r"^##\s+(.*?)$",
        r'<h3 style="color: #3b0764; font-size: 15px; margin: 14px 0 8px 0;">\1</h3>',
        text,
        flags=re.MULTILINE,
    )
    text = re.sub(r"\*\*(.*?)\*\*", r'<strong style="color: #1e1b4b;">\1</strong>', text)
    text = re.sub(r"\*(.*?)\*", r"<em>\1</em>", text)

    lines = text.split("\n")
    formatted_lines: List[str] = []
    in_ul = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("- ") or stripped.startswith("* "):
            if not in_ul:
                formatted_lines.append('<ul style="margin: 4px 0 8px 18px; padding: 0; color: #374151;">')
                in_ul = True
            formatted_lines.append(f'<li style="margin: 3px 0; line-height: 1.5;">{stripped[2:]}</li>')
        else:
            if in_ul:
                formatted_lines.append("</ul>")
                in_ul = False
            if stripped:
                formatted_lines.append(f'<p style="margin: 4px 0 6px 0; line-height: 1.6; color: #374151;">{line}</p>')
    if in_ul:
        formatted_lines.append("</ul>")
    return "\n".join(formatted_lines)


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
    修复 B11：
    - 严禁编造输入中不存在的数据（例如输入只有债券 ETF 价格，没有国债收益率曲线时，
      严禁臆造 10Y/30Y 收益率数字，必须明确写“数据不足”）；
    - AI 只解释已由代码确定性排名的 Top N 候选，不拥有选股初筛或改写结构止损的权限 (A10)。
    """
    return (
        "你是一名严谨的量化研究分析师。你的职责仅是对系统代码已经完成确定性评分和排序的盘后候选清单与跨资产行情进行客观解读。\n\n"
        "【硬性事实边界（必须严格遵守）】：\n"
        "1. 只能引用下方输入数据中明确出现的字段和数值；\n"
        "2. 严禁补造或猜测输入中未提供的数据！例如输入仅提供中国国债/信用债 ETF 的价格、涨跌幅与 RSI，并未提供国债到期收益率曲线或信用利差基点时，必须明确写“收益率曲线数据不足，仅能基于 ETF 价格与 RSI 观察”，绝不允许编造具体收益率百分比买入点位；\n"
        "3. 不得编造历史胜率、盈亏比或承诺收益；所有风险位须直接引用候选中的 Entry / Invalidation / Initial Stop。\n\n"
        "【输出结构（标准 Markdown，简洁高信息密度）】：\n"
        "### 1. 🌍【大盘环境与门禁解读】\n"
        "- 结合 QQQ/SPY、置信度、指数分歧提示与市场宽度，总结当前市场风险环境；\n"
        "### 2. 🌐【跨资产量价观察（严格基于输入字段）】\n"
        "- 简要点评金银、油气、BTC/ETH 及中国债券 ETF 的价格趋势与 RSI 状态；缺失收益率/利差数据时明确标注“数据不足”；\n"
        "### 3. ⭐【确定性排名 Top 候选结构解读】\n"
        "- 仅针对系统已排序的 Standard Equity 候选，剖析其命中证据、结构失效位与初始止损依据；\n"
        "### 4. ⚠️【风险与局限提示】\n"
        "- 指出扫描是否 partial、历史长度是否为 partial、流动性与事件风险提示。"
    )


def format_context_for_ai(
    candidates: Sequence[CandidateScore],
    market_regime: Optional[Any] = None,
    *,
    is_partial: bool = False,
) -> str:
    """
    构建确定性的 AI 上下文 (B10 / M18 / A09 / A10)：
    - 只接收已经过 CandidateRanker 去重、配额与固定排序的 standard-equity 候选列表；
    - 绝不混入 microcap-experimental 候选；
    - 相同输入产生 100% 字节一致的上下文字符串。
    """
    lines: List[str] = []

    if is_partial:
        lines.append("【⚠️ 扫描完整性提示】：本轮扫描为 PARTIAL（不完整扫描），存在预算耗尽或数据源缺口。")
        lines.append("")

    lines.append("【一、美股大盘宏观感知数据】")
    if market_regime is not None:
        lines.append(
            f"- 市场环境评级: {getattr(market_regime, 'regime_name', '未知')} "
            f"(regime_id={getattr(market_regime, 'regime_id', 'unknown')}, "
            f"置信度={getattr(market_regime, 'confidence', 1.0):.0%})"
        )
        conflicts = getattr(market_regime, "conflict_reasons", ())
        if conflicts:
            lines.append(f"- 指数/宽度分歧: {', '.join(conflicts)}")
        b50 = getattr(market_regime, "breadth_above_ma50_pct", None)
        if b50 is not None:
            lines.append(f"- 市场宽度 (站上 MA50 比例): {b50:.1f}%")
        qqq = getattr(market_regime, "qqq", None)
        if qqq:
            lines.append(
                f"- 纳指 QQQ: 收盘 ${qqq.close:.2f} ({qqq.change_1d_pct:+.2f}%), "
                f"距MA20: {qqq.dist_ma20_pct:+.2f}%, RSI14: {qqq.rsi14:.1f}"
            )
        spy = getattr(market_regime, "spy", None)
        if spy:
            lines.append(
                f"- 标普 SPY: 收盘 ${spy.close:.2f} ({spy.change_1d_pct:+.2f}%), "
                f"距MA20: {spy.dist_ma20_pct:+.2f}%, RSI14: {spy.rsi14:.1f}"
            )
    else:
        lines.append("- 未提供大盘宏观感知数据（数据不足）")

    lines.append("")
    lines.append("【二、跨资产 ETF/期货价格快照（注：仅含价格/涨跌/RSI，不含国债收益率曲线）】")
    if market_regime is not None:
        macro_assets = [
            ("黄金 (GC=F)", getattr(market_regime, "gold", None)),
            ("白银 (SI=F)", getattr(market_regime, "silver", None)),
            ("WTI原油 (CL=F)", getattr(market_regime, "oil", None)),
            ("天然气 (NG=F)", getattr(market_regime, "gas", None)),
            ("比特币 (BTC-USD)", getattr(market_regime, "btc", None)),
            ("以太币 (ETH-USD)", getattr(market_regime, "eth", None)),
            ("30年国债ETF (511090.SS，仅ETF价格)", getattr(market_regime, "cgb_30y", None)),
            ("10年国债ETF (511260.SS，仅ETF价格)", getattr(market_regime, "cgb_10y", None)),
            ("短融ETF (511360.SS，仅ETF价格)", getattr(market_regime, "cgb_short", None)),
            ("城投债ETF (511220.SS，仅ETF价格)", getattr(market_regime, "credit_chengtou", None)),
            ("公司债ETF (511030.SS，仅ETF价格)", getattr(market_regime, "credit_corp", None)),
        ]
        found_any = False
        for label, snap in macro_assets:
            if snap is not None:
                found_any = True
                lines.append(
                    f"- {label}: ${snap.close:,.2f} (1d: {snap.change_1d_pct:+.2f}%, "
                    f"5d: {snap.change_5d_pct:+.2f}%, RSI14: {snap.rsi14:.1f}, 距MA20: {snap.dist_ma20_pct:+.2f}%)"
                )
        if not found_any:
            lines.append("- 跨资产行情数据不足")
    else:
        lines.append("- 跨资产行情数据不足")

    lines.append("")
    lines.append("【三、Standard Equity 确定性排名候选清单（已去重、已过 Regime 风控门禁）】")

    std_candidates = [c for c in candidates if c.profile_id == STANDARD_EQUITY_PROFILE]
    std_candidates = std_candidates[:AI_MAX_STOCKS_CONTEXT]

    if not std_candidates:
        lines.append("- 当前无命中候选标的。")
    else:
        for idx, cand in enumerate(std_candidates, start=1):
            ev_txt = "; ".join(f"{e.name}={e.value}" for e in cand.evidence[:4])
            lines.append(
                f"{idx}. {cand.symbol} | Score={cand.total_score:.1f} | "
                f"Primary={cand.primary_strategy_id}({cand.primary_setup_type}) | "
                f"Entry=${cand.entry_reference:.2f}, Invalidation=${cand.invalidation_level:.2f}, "
                f"Stop=${cand.initial_stop:.2f} ({cand.stop_basis}) | "
                f"History={cand.history_quality} | Evidence: {ev_txt}"
            )

    return "\n".join(lines)


def generate_ai_advice(
    candidates: Sequence[CandidateScore],
    market_regime: Optional[Any] = None,
    *,
    is_partial: bool = False,
) -> Optional[AIAdvisorResult]:
    """
    调用 DeepSeek API 对已确定性排序的 Standard Equity 候选进行解释。
    关闭 AI 时不影响任何候选、分数或排序 (A10)。
    """
    if not AI_ENABLED:
        return None

    if not DEEPSEEK_API_KEY:
        print("[INFO] DEEPSEEK_API_KEY 未配置，跳过 AI 复盘解释")
        return None

    context_text = format_context_for_ai(
        candidates,
        market_regime=market_regime,
        is_partial=is_partial,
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
