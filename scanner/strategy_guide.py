from typing import Dict, Optional

# ==============================================================================
# 正交策略族操作手册 (Strategic Playbooks)
# 注意：在完成可复现 walk-forward 与 out-of-sample 回测前，
# 绝不展示未经代码与逐笔清单验证的“实测胜率 / 盈亏比 / 历史收益率”声明。
# ==============================================================================

STRATEGY_PLAYBOOKS: Dict[str, Dict[str, str]] = {
    "large_cap_deep_value": {
        "name": "large_cap_deep_value",
        "title": "Large-Cap Deep Value Zone (大市值核心低价区)",
        "category": "🏛️ Profile 1 · 大市值低价区 (≥ $20B · 全周期开放)",
        "purpose": "专注市值 ≥ $20B、高流动性（ADV20 ≥ $20M）的优质大盘白马，在距 52 周高点深度回调 -15% ~ -35%、触及或跌破 MA200 且近 10 日出现 RSI 超卖后，捕捉当日阳线重站 MA5 的长线配置窗口；同时强制自由现金流为正、营业利润率 ≥ 10%、ROE ≥ 12%、营收未显著下滑以规避基本面恶化陷阱。",
        "entry": "左侧深度回撤企稳收阳重站 MA5 时分批建仓，避免在下跌加速阴线中一次性满仓。",
        "holding_period": "中长线价值修复周期（60 个交易日左右，给予大市值机构回补充分时间）。",
        "take_profit": "回归 52 周高点阻力区或估值中枢修复后分批止盈。",
        "stop_loss": "采用宽结构风控线（-15% 硬底线与近 10 日低点 - 1.0×ATR14 结合），防止大盘正常波动洗出。",
        "tips": "全大盘周期开放（大盘回踩洗盘与弱势防守期往往是优质大盘股的黄金布局窗口）；切勿套用于中小市值题材股。",
    },
    "large_cap_macd_div": {
        "name": "large_cap_macd_div",
        "title": "Large-Cap Underwater MACD Divergence (大市值水下底背离)",
        "category": "🏛️ Profile 1 · 大市值低价区 (≥ $20B · 全周期开放)",
        "purpose": "在市值 ≥ $20B 且具备盈利质量底线（FCF > 0、营业利润率 ≥ 10%、ROE ≥ 10%）的大盘核心标的池中，捕捉水下 MACD 严格底背离（二次探底 DIF 抬高）叠加柱体收敛或金叉的企稳买点，补充尚未深跌至 MA200 下方的蓝筹回调机会。",
        "entry": "水下底背离确立且当日收阳或平盘企稳时分批介入。",
        "holding_period": "中线波段修复周期（30 ~ 60 个交易日）。",
        "take_profit": "反弹回归 MA50 / 前高阻力区时分批兑现。",
        "stop_loss": "以二次探底 L2 低点减去 0.75×ATR14 作为结构失效止损（上限 -12%）。",
        "tips": "仅在大市值优质白马上执行左侧背离低吸；若放量跌穿二次探底低点，说明下跌中继，应果断止损。",
    },
    "midcap_vcp_breakout": {
        "name": "midcap_vcp_breakout",
        "title": "Mid-Cap VCP Breakout (中盘业绩 VCP 突破)",
        "category": "🏆 Profile 2 · 中市值超级成长 ($2B ~ $15B · 全周期开放)",
        "purpose": "锁定市值 $2B ~ $15B 的中市值高成长标的，要求业绩与预期改善（营收增速 ≥ 15% + EPS 增速/一致预期盈利上修/优质盈利三项支柱至少满足两项），在 Stage 2 多头通道内经历波动收缩（10日振幅 < 30日振幅 65%）后放量阳线突破 20 日平台。",
        "entry": "右侧突破 20 日收盘平台且成交量放大至 20 日均量 1.3 倍以上时顺势跟进，严禁临近财报日追入。",
        "holding_period": "中线主升波段（以 MA50 作为趋势骑乘生命线）。",
        "take_profit": "沿 MA50 趋势跟踪持有主升浪，出现放量破位或有效跌破 MA50 时分批结清。",
        "stop_loss": "以突破枢轴低点 / MA20 减去 0.75×ATR14 作为初始止损（硬底线 -10%）。",
        "tips": "全周期默认开放扫描并强制过滤财报前 2 个交易日；大盘处于回踩洗盘或弱势防守期时假突破风险偏高，介入宜显著降仓并严格执行初始止损。",
    },
    "midcap_rs_stage2_breakout": {
        "name": "midcap_rs_stage2_breakout",
        "title": "Mid-Cap RS Stage 2 Breakout (中盘强RS主升突破)",
        "category": "🏆 Profile 2 · 中市值超级成长 ($2B ~ $15B · 全周期开放)",
        "purpose": "筛选市值 $2B ~ $15B、业绩与盈利预期同步改善且多周期相对强度持续跑赢大盘（RS60 ≥ +5%、RS120 ≥ +10%）的中盘领涨成长股，在 MA50 明确上行且距 52 周高点 ≤ 15% 时捕捉放量平台突破。",
        "entry": "确认放量阳线站上近 20 日收盘高点、远离财报窗口时介入。",
        "holding_period": "中线趋势骑乘周期（沿 MA50 趋势跟踪，不因短期震荡提前离场）。",
        "take_profit": "主升浪加速远离均线后分批止盈，或跌破 MA50 趋势支撑离场。",
        "stop_loss": "以突破日低点 / MA20 减去 0.75×ATR14 作为初始止损（硬底线 -10%）。",
        "tips": "全周期默认开放扫描并强制过滤财报前 2 个交易日；顺风多头期表现最佳，弱势大盘环境中仅作精选观察或轻仓试探。",
    },
    "microcap_post_surge_flag": {
        "name": "microcap_post_surge_flag",
        "title": "[Observation] Microcap Post-Surge Tight Flag (微盘强势旗形)",
        "category": "⚠️ Profile 3 · 微盘观察区 ($50M ~ $300M · 独立高危附录)",
        "purpose": "仅归属 microcap-flag 独立高危观察区（市值 $50M ~ $300M，股价 $0.20 ~ $5.00，严禁使用抄底逻辑）。要求近 4~8 个交易日先出现 ≥25% 的真实主力脉冲拉升，随后连续 3 日缩量强势横盘（均量 ≤ 峰值 45%、稳守涨幅 60% 以上），今日温和收阳二次启动。",
        "entry": "绝不在首日暴涨后追高接盘，也不抄底无资金问津的阴跌仙股；仅极小仓位观察缩量旗形二次启动，盘前务必人工核查盘口价差、增发稀释与停牌公告。",
        "holding_period": "短线快进快出周期（5 ~ 10 个交易日，严禁长期死扛）。",
        "take_profit": "出现再次放量冲高时果断分批兑现，防止流动性突然枯竭回撤。",
        "stop_loss": "以旗形整理区间下沿减去 0.5×ATR14 作为结构失效位（硬止损 -12%）。",
        "tips": "微盘股存在极高滑点、隔夜跳空、增发稀释与退市风险；本附录与大盘/中盘主池严格物理隔离，绝不混排。",
    },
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
    "large_cap_deep_value": "large_cap_deep_value",
    "LargeCapDeepValue": "large_cap_deep_value",
    "large_cap_macd_div": "large_cap_macd_div",
    "LargeCapMacdDivergence": "large_cap_macd_div",
    "midcap_vcp_breakout": "midcap_vcp_breakout",
    "MidcapVcpBreakout": "midcap_vcp_breakout",
    "midcap_rs_stage2_breakout": "midcap_rs_stage2_breakout",
    "MidcapRsStage2Breakout": "midcap_rs_stage2_breakout",
    "microcap_post_surge_flag": "microcap_post_surge_flag",
    "MicrocapPostSurgeFlag": "microcap_post_surge_flag",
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
    is_compounder = "🏆" in category_text or "Quality Growth" in category_text or "Profile 2" in category_text
    is_value = "🏛️" in category_text or "Profile 1" in category_text
    is_experimental = "Experimental" in category_text or "Profile 3" in category_text or "⚠️" in category_text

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
    elif is_value:
        border_color = "#1d4ed8"
        bg_color = "linear-gradient(135deg, #eff6ff 0%, #f8fafc 100%)"
        title_color = "#1e3a8a"
        badge_style = "background-color: #dbeafe; color: #1e40af; border: 1px solid #93c5fd;"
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
