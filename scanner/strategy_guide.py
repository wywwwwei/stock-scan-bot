from typing import Dict, Optional

# ==============================================================================
# 正交策略族操作手册 (Strategic Playbooks)
# 注意：在完成可复现 walk-forward 与 out-of-sample 回测前，
# 绝不展示未经代码与逐笔清单验证的“实测胜率 / 盈亏比 / 历史收益率”声明。
# ==============================================================================

STRATEGY_PLAYBOOKS: Dict[str, Dict[str, str]] = {
    "quality_growth_trend": {
        "name": "quality_growth_trend",
        "title": "Quality Growth Trend (价值成长趋势)",
        "category": "🏆 Standard / Quality Growth / 趋势成长",
        "purpose": "结合基本面成长与盈利质量（营收增速>=15%、ROE>=12% 或净利增速>=15%、营业利润率>=5%、自由现金流为正）与 Stage 2 长期趋势通道（Close > MA50、多头均线排列及相对强度），筛选中长期趋势候选。",
        "entry": "等待 D-1 日线确认 Stage 2 放量突破或缩量回踩 MA50 企稳后，结合次日开盘结构与枢轴位执行。",
        "holding_period": "中长线波段观察（以 MA50 趋势结构作为持续跟踪基准）。",
        "take_profit": "分批跟踪止盈，结构走弱或跌破关键趋势均线时评估减仓。",
        "stop_loss": "以策略输出的结构失效位（突破低点 / MA50 支撑 - 0.5*ATR14，硬上限 -7%）为准。",
        "tips": "基本面快照来自当期最新数据，仅适用于当前盘后筛选；历史验证须接入 point-in-time 财务数据集。",
    },
    "momentum_breakout": {
        "name": "momentum_breakout",
        "title": "Momentum Breakout (52周/ATH 放量突破)",
        "category": "Standard / Momentum Breakout / 龙头突破",
        "purpose": "筛选价格突破 52 周高点（次新股按 60~250 日实际历史进入 ATH 分支）、收盘位于日内上 25% 区间、且 50 日成交额显著扩张的高流动性领涨标的。",
        "entry": "突破前高平台且无过度隔夜跳空时纳入观察；盘中执行需等待价格维持在突破枢轴上方且同时间 RVOL 达标。",
        "holding_period": "中短线动量跟踪周期（15 ~ 25 个交易日，给予主升浪充分发酵空间）。",
        "take_profit": "随趋势推进动态上移止盈保护，出现放量滞涨或跌破短期均线时分批结清。",
        "stop_loss": "以策略输出的真实平台颈线 / 突破日低点减去 0.75×ATR14 作为初始止损（最大风险上限 -12%）。",
        "tips": "仅在多头进攻期与偏热强势期放行；大盘处于回踩洗盘期或弱势防守期时，风控门禁会自动屏蔽本策略族。",
    },
    "trend_continuation": {
        "name": "trend_continuation",
        "title": "Trend Continuation (MA20 缩量回踩延续)",
        "category": "Standard / Trend Continuation / 趋势延续",
        "purpose": "专注上升趋势（要求 MA20 近 5 日呈上升斜率）中的 MA20 缩量回踩企稳形态，按绝对距离 abs(Close/MA20 - 1) 评估贴合度；低效口袋支点形态默认关闭。",
        "entry": "上升趋势中，MA20 向上且缩量回踩 MA20 企稳收阳时纳入观察。",
        "holding_period": "波段延续周期（10 ~ 20 个交易日）。",
        "take_profit": "以结构风险的倍数或前高阻力区作为阶段性减仓参考。",
        "stop_loss": "以策略输出的 MA20 支撑位 / 回踩低点减去 1.0×ATR14 作为结构止损（降低日内洗盘扫损率）。",
        "tips": "缩量回踩要求无明显抛压放大，放量跌破关键均线时立即失效。",
    },
    "volatility_expansion": {
        "name": "volatility_expansion",
        "title": "Volatility Expansion (TTM 挤压动量释放)",
        "category": "Standard / Volatility Expansion / 波动率扩张",
        "purpose": "捕捉布林带收缩进肯特纳通道（近 10 日至少 3 日挤压）后首次向外释放、同时满足动量方向为正且斜率加速（Momentum > 0 且 Slope > 0）并伴随量能扩张的标的。",
        "entry": "挤压释放首日温和收阳（+0.5% ~ +6.0%）且站上布林带中轨；仅在多头进攻期放行，并过滤临近财报窗口。",
        "holding_period": "中线波段周期（10 ~ 15 个交易日）。",
        "take_profit": "动量斜率转弱或偏离通道过远时评估分批止盈。",
        "stop_loss": "以策略输出的布林带中轨 / 释放日低点减去 0.75×ATR14 作为结构止损。",
        "tips": "强依赖多头顺风环境；在偏热、回踩或弱势防守期会自动屏蔽，避免假突破。",
    },
    "mean_reversion_exhaustion": {
        "name": "mean_reversion_exhaustion",
        "title": "Mean-Reversion Exhaustion (超跌背离衰竭)",
        "category": "Standard / Mean Reversion / 均值回归",
        "purpose": "合并高流动性标的的 RSI 双底背离（V2 严格限定在最近 7 根 K 线且阳线收于振幅上半区）与 MACD 水下底背离，输出统一动量特征贡献，避免重复计票。",
        "entry": "价格结构企稳收阳且至少具备一项动量背离确认；大盘处于弱势破位防守期时，仅放行 MACD 水下底背离（屏蔽纯 RSI 接飞刀）。",
        "holding_period": "波段均值回归周期（10 ~ 15 个交易日，给予底部修复充足发酵时间）。",
        "take_profit": "反弹向 MA20 均线或结构风险目标推进时分批兑现。",
        "stop_loss": "以策略输出的 V2 / L2 真实波谷低点减去 0.5×ATR14 作为结构失效止损（距离现价超 -12% 时自动拒绝）。",
        "tips": "逆势博弈须严格限定在高流动性标的并控制轻仓，跌破二次探底低点必须无条件离场。",
    },
    "penny_base_ignition": {
        "name": "penny_base_ignition",
        "title": "[Experimental] Penny Base Ignition (仙股窄箱起爆)",
        "category": "⚠️ Microcap Experimental / 默认关闭",
        "purpose": "仅归属 microcap-experimental 隔离实验池。须先通过 spread、float、增发、反向拆股、停牌与事件完整风险校验（缺任一字段 Fail Closed），再评估低位窄箱放量起爆。",
        "entry": "严禁与正常股混排或共用阈值；仅限实验跟踪，盘中须再次复核盘口价差与停牌状态。",
        "holding_period": "极短线实验观察周期。",
        "take_profit": "快速分批兑现，防止流动性枯竭回撤。",
        "stop_loss": "以策略输出的起爆阳线开盘价 / 实体中轴作为结构失效位。",
        "tips": "微盘股存在极高滑点、跳空、增发与退市风险；本策略默认关闭，风险数据不完整时自动拒绝。",
    },
}

_KEYWORD_TO_STRATEGY = {
    "quality_growth": "quality_growth_trend",
    "Quality Growth": "quality_growth_trend",
    "GrowthCompounder": "quality_growth_trend",
    "momentum_breakout": "momentum_breakout",
    "Momentum Breakout": "momentum_breakout",
    "NewHighBreakout": "momentum_breakout",
    "trend_continuation": "trend_continuation",
    "Trend Continuation": "trend_continuation",
    "TrendPullback": "trend_continuation",
    "PocketPivot": "trend_continuation",
    "volatility_expansion": "volatility_expansion",
    "Volatility Expansion": "volatility_expansion",
    "TTMSqueeze": "volatility_expansion",
    "mean_reversion": "mean_reversion_exhaustion",
    "Mean-Reversion": "mean_reversion_exhaustion",
    "CDSignal": "mean_reversion_exhaustion",
    "RSIDivergence": "mean_reversion_exhaustion",
    "penny_base_ignition": "penny_base_ignition",
    "PennyBaseIgnition": "penny_base_ignition",
}


def get_strategy_playbook(
    identifier: str, description: Optional[str] = None
) -> Dict[str, str]:
    if identifier in STRATEGY_PLAYBOOKS:
        return STRATEGY_PLAYBOOKS[identifier]

    search_text = f"{identifier} {description or ''}"
    for kw, strategy_name in _KEYWORD_TO_STRATEGY.items():
        if kw in search_text and strategy_name in STRATEGY_PLAYBOOKS:
            return STRATEGY_PLAYBOOKS[strategy_name]

    desc = description or identifier
    return {
        "name": identifier,
        "title": identifier,
        "category": "Standard Strategy",
        "purpose": desc,
        "entry": "结合 D-1 已完成日线 setup 与次日盘中结构确认。",
        "holding_period": "视策略族周期跟踪。",
        "take_profit": "结合结构阻力与移动止盈分批管理。",
        "stop_loss": "严格执行策略输出的结构失效位与初始止损。",
        "tips": "所有候选仅作为盘后研究清单，须结合个人风控执行。",
    }


def format_playbook_html(playbook: Dict[str, str]) -> str:
    category_text = playbook.get("category", "")
    is_compounder = "🏆" in category_text or "Quality Growth" in category_text
    is_experimental = "Experimental" in category_text

    if is_experimental:
        border_color = "#d97706"
        bg_color = "#fffbeb"
        title_color = "#92400e"
        badge_style = "background-color: #fef3c7; color: #92400e; border: 1px solid #fcd34d;"
    elif is_compounder:
        border_color = "#059669"
        bg_color = "linear-gradient(135deg, #f0fdf4 0%, #ecfdf5 100%)"
        title_color = "#065f46"
        badge_style = "background-color: #d1fae5; color: #065f46; border: 1px solid #a7f3d0;"
    else:
        border_color = "#2563eb"
        bg_color = "#f8fafc"
        title_color = "#1e40af"
        badge_style = "background-color: #e0f2fe; color: #0369a1;"

    category_badge = ""
    if category_text:
        category_badge = (
            f'<span style="display: inline-block; {badge_style} '
            f'font-size: 11px; font-weight: 600; padding: 2px 8px; border-radius: 9999px; '
            f'margin-left: 8px; vertical-align: middle;">{category_text}</span>'
        )

    return f"""
<div style="background: {bg_color}; border-left: 4px solid {border_color}; border-radius: 6px; padding: 12px 16px; margin: 8px 0 14px 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif; font-size: 13px; line-height: 1.6; color: #334155;">
  <div style="margin-bottom: 8px;">
    <strong style="color: {title_color}; font-size: 13.5px;">🎯 策略定位：</strong>
    <span style="color: #1e293b;">{playbook.get('purpose', '')}</span>
    {category_badge}
  </div>
  <div style="background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 4px; padding: 8px 12px; margin-top: 6px; font-size: 12.5px; color: #475569;">
    <div style="margin: 3px 0;">• <strong>入场条件：</strong>{playbook.get('entry', '')}</div>
    <div style="margin: 3px 0;">• <strong>周期定位：</strong>{playbook.get('holding_period', '')}</div>
    <div style="margin: 3px 0;">• <strong>止盈管理：</strong>{playbook.get('take_profit', '')}</div>
    <div style="margin: 3px 0;">• <strong>结构止损：</strong>{playbook.get('stop_loss', '')}</div>
    <div style="margin: 3px 0;">• <strong>风险提示：</strong><span style="color: #b91c1c;">{playbook.get('tips', '')}</span></div>
  </div>
</div>
""".strip()


def format_playbook_compact_badge_html(
    playbook: Dict[str, str], anchor_id: str = ""
) -> str:
    category_text = playbook.get("category", "")
    is_compounder = "🏆" in category_text or "Quality Growth" in category_text
    badge_bg = "#ecfdf5" if is_compounder else "#f0f9ff"
    badge_color = "#065f46" if is_compounder else "#0369a1"
    badge_border = "#a7f3d0" if is_compounder else "#bae6fd"

    holding = playbook.get("holding_period", "").split("（")[0].strip()
    sl = playbook.get("stop_loss", "").split("（")[0].strip()

    anchor_html = ""
    if anchor_id:
        anchor_html = f'<a href="#{anchor_id}" style="color: #2563eb; text-decoration: none; font-weight: 500; font-size: 11.5px; margin-left: 6px;">[📖 详见手册↓]</a>'

    return f"""
<div style="margin: 4px 0 10px 0; font-size: 12px; color: #475569; display: flex; flex-wrap: wrap; align-items: center; gap: 8px; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;">
  <span style="background-color: {badge_bg}; color: {badge_color}; border: 1px solid {badge_border}; font-weight: 600; padding: 1px 7px; border-radius: 4px; font-size: 11px;">{category_text}</span>
  <span>⏱️ 周期: <b>{holding}</b></span>
  <span style="color: #cbd5e1;">|</span>
  <span>🛡️ 止损依据: <b style="color: #dc2626;">{sl}</b></span>
  {anchor_html}
</div>
""".strip()


def format_all_playbooks_appendix_html(strategy_keys: list) -> str:
    cards = []
    for key in strategy_keys:
        playbook = get_strategy_playbook(key)
        anchor_id = f"appendix-{key.lower()}"
        card_html = format_playbook_html(playbook)
        cards.append(
            f"""
<div id="{anchor_id}" style="margin-bottom: 16px;">
  <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 4px;">
    <span style="font-size: 13px; font-weight: 700; color: #1e293b;">📘 {playbook.get('title', key)} 规则说明</span>
    <a href="#top" style="color: #64748b; font-size: 11.5px; text-decoration: none;">[↑ 回到顶部]</a>
  </div>
  {card_html}
</div>
"""
        )

    return f"""
<div style="margin-top: 32px; padding: 16px; background-color: #f8fafc; border: 1px solid #e2e8f0; border-radius: 8px; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;">
  <div style="display: flex; justify-content: space-between; align-items: center; border-bottom: 2px solid #cbd5e1; padding-bottom: 8px; margin-bottom: 14px;">
    <span style="font-size: 15px; font-weight: 700; color: #0f172a;">📚 附录：策略族规则与风控说明 (Playbooks Appendix)</span>
    <span style="font-size: 12px; color: #64748b;">点击正文 [📖 详见手册↓] 可直达</span>
  </div>
  {''.join(cards)}
</div>
""".strip()


def format_playbook_text(playbook: Dict[str, str]) -> str:
    return "\n".join(
        [
            f"🎯 策略定位: {playbook.get('purpose', '')}",
            f"🎮 规则概要: [入场] {playbook.get('entry', '')} | [周期] {playbook.get('holding_period', '')}",
            f"           [止盈] {playbook.get('take_profit', '')} | [止损] {playbook.get('stop_loss', '')}",
            f"💡 风险提示: {playbook.get('tips', '')}",
        ]
    )
