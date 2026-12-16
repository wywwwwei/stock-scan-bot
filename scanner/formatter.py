import html as html_lib
from typing import Any, Dict, List, Optional, Sequence

from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    STANDARD_EQUITY_PROFILE,
)
from scanner.orchestrator import ScanRunReport
from scanner.ranking import CandidateScore
from scanner.risk.risk_gate import StandardRiskGate
from scanner.strategy_guide import (
    format_all_playbooks_appendix_html,
    format_playbook_compact_badge_html,
    format_playbook_text,
    get_strategy_playbook,
)

MAX_DISPLAY_PER_FAMILY = 5

STRATEGY_SHORT_NAMES = {
    "quality_growth_trend": "价值成长",
    "momentum_breakout": "新高突破",
    "trend_continuation": "趋势延续",
    "volatility_expansion": "TTM扩张",
    "mean_reversion_exhaustion": "超跌背离",
    "penny_base_ignition": "仙股起爆(实验)",
}

ADJUSTMENT_MODE_LABELS = {
    "auto_adjusted": "前复权",
    "raw": "未复权",
}

SETUP_TYPE_LABELS = {
    "rsi_div": "RSI 底背离",
    "macd_div": "MACD 底背离",
    "rsi_div+macd_div": "RSI + MACD 双底背离",
    "ma20_pullback": "MA20 缩量回踩",
    "pocket_pivot": "机构口袋支点",
    "stage2_breakout": "Stage 2 放量突破",
    "ma50_pullback": "MA50 缩量回踩",
    "ttm_squeeze": "TTM 挤压释放",
    "52w_high": "52周新高突破",
    "ath_breakout": "历史新高突破",
    "penny_base_ignition": "低位放量起爆",
    "microcap_base_ignition": "微盘窄箱放量起爆",
}

STRATEGY_FAMILIES = {
    "quality_growth_trend": "quality_growth",
    "momentum_breakout": "momentum_breakout",
    "trend_continuation": "trend_continuation",
    "volatility_expansion": "volatility_expansion",
    "mean_reversion_exhaustion": "mean_reversion",
    "penny_base_ignition": "microcap_ignition",
}

STRATEGY_BRIEF_PURPOSE = {
    "quality_growth_trend": "基本面高成长 + Stage 2 趋势复利（原 CAN SLIM 价值成长）",
    "momentum_breakout": "主升趋势 52 周/历史新高放量突破",
    "trend_continuation": "上升趋势 MA20 向上缩量回踩（已关闭低效口袋支点）",
    "volatility_expansion": "TTM 波动率挤压正向动量释放（仅多头进攻期放行）",
    "mean_reversion_exhaustion": "超跌底背离反弹（弱势防守期仅放行 MACD 水下底背离）",
    "penny_base_ignition": "微盘 $0.20~$5.00 低位窄箱放量起爆（独立观察区）",
}

EVIDENCE_LABELS = {
    "rsi_divergence": "RSI 背离幅度",
    "macd_divergence": "MACD 背离幅度",
    "dist_ma20_pct": "距 MA20",
    "atr14": "ATR14",
    "abs_ma20_dist": "距 MA20 偏离",
    "vol_ratio_20": "20日量比",
    "vol_ratio_20d": "20日量比",
    "vol_ratio_50": "50日量比",
    "vol_ratio_50d": "50日量比",
    "pocket_ratio": "口袋支点量比",
    "squeeze_bars": "挤压天数",
    "squeeze_days_10d": "近10日挤压天数",
    "squeeze_momentum": "挤压动量",
    "rel_strength_score": "相对强度",
    "rel_strength_status": "相对强度状态",
    "rev_growth": "营收增速",
    "eps_growth": "EPS 增速",
    "roe": "ROE",
    "op_margin": "营业利润率",
    "breakout_pct": "突破幅度",
    "change_pct": "当日涨幅",
    "base_amplitude": "箱体振幅",
    "bid_ask_spread_pct": "买卖价差%",
    "risk_data_status": "风控核查",
}


def _format_stop_basis_cn(stop_basis: str) -> str:
    if not stop_basis:
        return ""
    s = stop_basis
    s = s.replace("Divergence V2/L2 low", "双底低点")
    s = s.replace("Breakout pivot / low", "突破颈线/低点")
    s = s.replace("Breakout pivot", "突破颈线")
    s = s.replace("Pullback low", "回踩低点")
    s = s.replace("Squeeze midline / low", "挤压中轴/低点")
    s = s.replace("BB Midline", "布林中轨")
    s = s.replace("MA50 support", "MA50 支撑")
    s = s.replace("Ignition candle open", "起爆阳线开盘价")
    s = s.replace("/ midpoint", "/ 实体中轴")
    s = s.replace("/ -12% risk cap", "/ -12% 风控上限")
    s = s.replace("Hard -7% stop", "-7% 机械止损")
    s = s.replace("0.5*ATR14", "0.5×ATR14")
    s = s.replace("0.75*ATR14", "0.75×ATR14")
    s = s.replace("1.0*ATR14", "1.0×ATR14")
    return s


def _format_evidence_html(cand: CandidateScore, limit: int = 4) -> str:
    items: List[str] = []
    for ev in cand.evidence[:limit]:
        label = EVIDENCE_LABELS.get(ev.name, ev.name)
        if ev.name in ("dist_ma20_pct", "change_pct", "base_amplitude") and ev.detail:
            items.append(f"<b>{html_lib.escape(label)}：</b>{html_lib.escape(ev.detail)}")
        elif ev.name == "risk_data_status" and ev.detail:
            items.append(
                f"<b>{html_lib.escape(label)}：</b>"
                f"<span style='color:#b45309;font-weight:600;'>{html_lib.escape(ev.detail)}</span>"
            )
        elif ev.name == "atr14":
            items.append(f"<b>{html_lib.escape(label)}：</b>{html_lib.escape(str(ev.value))}")
        elif ev.detail:
            detail_clean = ev.detail.replace(" -> ", " → ")
            items.append(
                f"<b>{html_lib.escape(label)}：</b>{html_lib.escape(str(ev.value))}"
                f" <span style='color:#64748b;'>（{html_lib.escape(detail_clean)}）</span>"
            )
        else:
            items.append(f"<b>{html_lib.escape(label)}：</b>{html_lib.escape(str(ev.value))}")
    return "<br>".join(items)


def _format_strategy_status_overview_html(report: ScanRunReport) -> str:
    """渲染今日各策略运行状态一览表，让读者一眼看清哪些策略放行、命中几只、哪些被大盘门禁关闭。"""
    if not report.strategy_metadata:
        return ""

    allowed_families = StandardRiskGate().allowed_families(report.market_context)
    regime_id = report.market_context.regime_id if report.market_context else "unknown"
    blocked_reason_map = {
        "bear_defensive": "⛔ 已屏蔽（大盘弱势防守）",
        "overbought_caution": "⛔ 已屏蔽（大盘偏热警戒）",
        "pullback_accumulation": "⛔ 已屏蔽（大盘回踩洗盘）",
        "unknown": "⛔ 已屏蔽（大盘风控门禁）",
    }
    blocked_label = blocked_reason_map.get(regime_id, "⛔ 已屏蔽（大盘风控门禁）")

    hit_counts: Dict[str, int] = {}
    for cand in report.standard_candidates:
        for sid in cand.matched_strategy_ids:
            hit_counts[sid] = hit_counts.get(sid, 0) + 1
    mc_hit_counts: Dict[str, int] = {}
    for cand in report.microcap_candidates:
        for sid in cand.matched_strategy_ids:
            mc_hit_counts[sid] = mc_hit_counts.get(sid, 0) + 1

    rows: List[str] = []
    std_keys = [k for k in report.strategy_metadata.keys() if k != "penny_base_ignition"]
    for idx, sid in enumerate(std_keys):
        bg = "#f8fafc" if idx % 2 == 1 else "#ffffff"
        name = STRATEGY_SHORT_NAMES.get(sid, sid)
        purpose = STRATEGY_BRIEF_PURPOSE.get(sid, report.strategy_metadata.get(sid, ""))
        family = STRATEGY_FAMILIES.get(sid, "")
        if family and family not in allowed_families:
            status_badge = (
                "<span style='background-color:#fef3c7;color:#92400e;border:1px solid #fcd34d;"
                "font-size:11px;font-weight:600;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
                f"{blocked_label}</span>"
            )
        else:
            cnt = hit_counts.get(sid, 0)
            if cnt > 0:
                status_badge = (
                    f"<span style='background-color:#dcfce7;color:#166534;border:1px solid #86efac;"
                    f"font-size:11px;font-weight:700;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
                    f"✅ 已运行 · 命中 {cnt} 只</span>"
                )
            else:
                status_badge = (
                    "<span style='background-color:#f1f5f9;color:#475569;border:1px solid #cbd5e1;"
                    "font-size:11px;font-weight:600;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
                    "⚪ 已运行 · 今日 0 命中</span>"
                )
        rows.append(
            f"<tr style='background-color:{bg};'>"
            f"<td style='padding:6px 10px;border:1px solid #e2e8f0;font-weight:700;color:#0f172a;white-space:nowrap;'>{html_lib.escape(name)}</td>"
            f"<td style='padding:6px 10px;border:1px solid #e2e8f0;'>{status_badge}</td>"
            f"<td style='padding:6px 10px;border:1px solid #e2e8f0;color:#475569;font-size:12px;'>{html_lib.escape(purpose)}</td>"
            f"<td style='padding:6px 10px;border:1px solid #e2e8f0;white-space:nowrap;'>"
            f"<a href='#appendix-{sid.lower()}' style='color:#2563eb;text-decoration:none;font-size:11.5px;'>[📖 手册↓]</a></td>"
            f"</tr>"
        )

    # 仙股观察区状态行
    mc_bg = "#fffbeb"
    mc_purpose = STRATEGY_BRIEF_PURPOSE["penny_base_ignition"]
    if report.microcap_result is None:
        mc_badge = (
            "<span style='background-color:#f1f5f9;color:#64748b;border:1px solid #cbd5e1;"
            "font-size:11px;font-weight:600;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
            "⏸️ 未启用</span>"
        )
    else:
        mc_cnt = len(report.microcap_candidates)
        if mc_cnt > 0:
            mc_badge = (
                f"<span style='background-color:#fef3c7;color:#92400e;border:1px solid #f59e0b;"
                f"font-size:11px;font-weight:700;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
                f"🧪 观察区已开启 · 命中 {mc_cnt} 只</span>"
            )
        else:
            mc_badge = (
                "<span style='background-color:#fef3c7;color:#92400e;border:1px solid #fcd34d;"
                "font-size:11px;font-weight:600;padding:2px 7px;border-radius:4px;white-space:nowrap;'>"
                "🧪 观察区已开启 · 今日 0 命中</span>"
            )
    rows.append(
        f"<tr style='background-color:{mc_bg};'>"
        f"<td style='padding:6px 10px;border:1px solid #fde68a;font-weight:700;color:#92400e;white-space:nowrap;'>仙股观察区</td>"
        f"<td style='padding:6px 10px;border:1px solid #fde68a;'>{mc_badge}</td>"
        f"<td style='padding:6px 10px;border:1px solid #fde68a;color:#78350f;font-size:12px;'>{html_lib.escape(mc_purpose)}</td>"
        f"<td style='padding:6px 10px;border:1px solid #fde68a;white-space:nowrap;'>"
        f"<a href='#appendix-penny_base_ignition' style='color:#b45309;text-decoration:none;font-size:11.5px;'>[📖 手册↓]</a></td>"
        f"</tr>"
    )

    return (
        "<div style='margin:16px 0 18px 0;font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif;'>"
        "<div style='font-size:14px;font-weight:700;color:#0f172a;margin-bottom:6px;'>"
        "📋 今日策略运行状态一览（5 大正常股策略族 + 仙股观察区）</div>"
        "<div style='overflow-x:auto;'>"
        "<table style='border-collapse:collapse;width:100%;font-size:12.5px;'>"
        "<thead><tr>"
        "<th style='background:#f1f5f9;color:#334155;padding:6px 10px;border:1px solid #cbd5e1;text-align:left;'>策略族</th>"
        "<th style='background:#f1f5f9;color:#334155;padding:6px 10px;border:1px solid #cbd5e1;text-align:left;'>今日状态</th>"
        "<th style='background:#f1f5f9;color:#334155;padding:6px 10px;border:1px solid #cbd5e1;text-align:left;'>核心逻辑定位</th>"
        "<th style='background:#f1f5f9;color:#334155;padding:6px 10px;border:1px solid #cbd5e1;text-align:left;'>详情</th>"
        "</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody>"
        "</table></div></div>"
    )


def _validate_candidate_for_output(cand: CandidateScore, expected_profile: str) -> None:
    """
    严格校验 Formatter 输出契约：
    - 拒绝缺少 profile_id、evidence 或真实结构止损位的候选；
    - 严禁把 microcap-experimental 候选混入 standard-equity 展示区；
    - Formatter 绝不再凭收盘价猜测止损位！
    """
    if cand.profile_id != expected_profile:
        raise ValueError(
            f"Formatter refused candidate '{cand.symbol}' with profile_id='{cand.profile_id}' "
            f"in '{expected_profile}' section"
        )
    if not cand.evidence:
        raise ValueError(
            f"Formatter refused candidate '{cand.symbol}' missing structured evidence"
        )
    if cand.entry_reference is None or cand.invalidation_level is None or cand.initial_stop is None:
        raise ValueError(
            f"Formatter refused candidate '{cand.symbol}' missing real structural stop levels"
        )


def _format_evidence_summary(cand: CandidateScore, limit: int = 3) -> str:
    parts = []
    for ev in cand.evidence[:limit]:
        detail = f" ({ev.detail})" if ev.detail else ""
        parts.append(f"{ev.name}={ev.value}{detail}")
    return "; ".join(parts)


def _format_coverage_text(report: ScanRunReport) -> str:
    parts: List[str] = []
    if report.common_coverage is not None and report.common_coverage.expected > 0:
        c = report.common_coverage
        parts.append(
            f"Stage A 覆盖 {c.valid}/{c.expected}（数据失败 {c.data_failed}，预算未处理 {c.budget_unprocessed}）"
        )
    if (
        report.standard_result.coverage is not None
        and report.standard_result.coverage.expected > 0
    ):
        sc = report.standard_result.coverage
        parts.append(
            f"正常股 Stage B 覆盖 {sc.valid}/{sc.expected}（数据失败 {sc.data_failed}，预算未处理 {sc.budget_unprocessed}）"
        )
    return "；".join(parts)


def _format_partial_banner_html(report: ScanRunReport) -> str:
    if not report.is_partial and not report.is_failed:
        return ""
    reasons: List[str] = []
    if report.common_status == "failed":
        reasons.append("Common Stage A failed (0 valid symbols)")
    elif report.common_partial:
        reasons.append("Common Stage A incomplete")
    if report.standard_result.partial or report.standard_result.status != "complete":
        reasons.extend(report.standard_result.partial_reasons or ("Standard profile partial",))
    if report.microcap_result and (
        report.microcap_result.partial or report.microcap_result.status != "complete"
    ):
        reasons.extend(report.microcap_result.partial_reasons or ("Microcap profile partial",))
    reason_str = ", ".join(dict.fromkeys(reasons)) or "Budget or provider failure"
    cov_str = _format_coverage_text(report)
    cov_html = f"<div style='margin-top:4px;'>覆盖对账：{html_lib.escape(cov_str)}</div>" if cov_str else ""

    if report.is_failed:
        return (
            "<div style='background-color:#fef2f2;border:2px solid #b91c1c;border-radius:8px;"
            "padding:12px 16px;margin-bottom:18px;font-family:-apple-system,BlinkMacSystemFont,sans-serif;'>"
            "<strong style='color:#991b1b;font-size:14.5px;'>❌ SCAN FAILED (扫描失败 · 未获取有效行情)</strong>"
            f"<div style='color:#7f1d1d;font-size:12.5px;margin-top:4px;'>"
            f"本轮扫描对非空股票池未能产出有效日线数据（原因：{html_lib.escape(reason_str)}）。"
            "<b>本报告并非零候选结果，请排查数据源状态或交易日行情延迟。</b>"
            f"{cov_html}</div></div>"
        )

    return (
        "<div style='background-color:#fef2f2;border:2px solid #dc2626;border-radius:8px;"
        "padding:12px 16px;margin-bottom:18px;font-family:-apple-system,BlinkMacSystemFont,sans-serif;'>"
        "<strong style='color:#991b1b;font-size:14px;'>⚠️ INCOMPLETE / PARTIAL SCAN WARNING (不完整扫描警告)</strong>"
        f"<div style='color:#7f1d1d;font-size:12.5px;margin-top:4px;'>"
        f"本次扫描因请求预算耗尽或数据源批次失败未能覆盖全部股票池（原因：{html_lib.escape(reason_str)}）。"
        "以下结果仅为已采集样本，<b>请勿将其解读为全市场完整 0 命中</b>。"
        f"{cov_html}</div></div>"
    )


def _format_intraday_notice_html(report: ScanRunReport) -> str:
    if report.manifest.mode != "intraday" or report.intraday_triggers_evaluated:
        return ""
    return (
        "<div style='background-color:#eff6ff;border:1px solid #93c5fd;border-left:5px solid #2563eb;"
        "border-radius:6px;padding:10px 14px;margin-bottom:16px;font-size:12.5px;color:#1e3a8a;"
        "font-family:-apple-system,BlinkMacSystemFont,sans-serif;'>"
        "ℹ️ <b>盘中运行提示：</b>当前未接入分钟行情源，本报告仅提供上一已完成交易日（D-1，"
        f"{report.manifest.as_of_session}）的日线候选观察，不包含当日盘中触发确认。"
        "</div>"
    )


def _format_executive_summary_html(report: ScanRunReport) -> str:
    regime = report.market_regime
    ctx = report.market_context
    regime_name = (
        ctx.regime_name
        if (ctx is not None and ctx.regime_name)
        else (getattr(regime, "regime_name", "未知状态") if regime else "未知状态")
    )
    temp = getattr(regime, "temperature", "--") if regime else "--"
    bias_color = getattr(regime, "bias_color", "#64748b") if regime else "#64748b"
    narrative = getattr(regime, "macro_narrative", "") if regime else ""
    confidence = ctx.confidence if ctx else 0.0

    raw_note_html = ""
    if (
        ctx is not None
        and ctx.raw_index_regime_id
        and ctx.raw_index_regime_id != ctx.regime_id
        and ctx.raw_index_regime_name
    ):
        raw_note_html = (
            f" <span style='color:#64748b;font-size:11.5px;'>"
            f"（原始指数状态：{html_lib.escape(ctx.raw_index_regime_name)}，已按市场宽度降级）</span>"
        )

    regime_id = ctx.regime_id if ctx else "unknown"
    if regime_id == "bull_attack":
        gate_note = "多头进攻：5 个正常股策略族全部放行"
    elif regime_id == "overbought_caution":
        gate_note = "偏热警戒：屏蔽 TTM 挤压，放行成长 / 突破 / 回踩 / 背离"
    elif regime_id == "bear_defensive":
        gate_note = "弱势防守：屏蔽进攻与趋势策略，仅放行 MACD 水下底背离"
    elif regime_id == "unknown":
        gate_note = "状态未知：屏蔽追高突破与 TTM 挤压，保留防御性观察"
    else:
        gate_note = "回踩洗盘：屏蔽追高突破与 TTM 挤压，放行成长 / 回踩 / 背离"

    top_picks = report.standard_candidates[:5]
    picks_html_list: List[str] = []
    for cand in top_picks:
        _validate_candidate_for_output(cand, STANDARD_EQUITY_PROFILE)
        labels = [STRATEGY_SHORT_NAMES.get(s, s) for s in cand.matched_strategy_ids]
        if len(cand.matched_families) >= 2:
            badge = (
                f"<span style='background-color:#fee2e2;color:#dc2626;border:1px solid #fca5a5;"
                f"font-size:11px;font-weight:700;padding:2px 7px;border-radius:4px;'>"
                f"🔥 {len(cand.matched_families)}族共振: {' + '.join(labels)}</span>"
            )
        else:
            badge = (
                f"<span style='background-color:#e0f2fe;color:#0369a1;border:1px solid #bae6fd;"
                f"font-size:11px;font-weight:600;padding:2px 7px;border-radius:4px;'>"
                f"🎯 {labels[0]} ({cand.total_score:.1f}分)</span>"
            )
        ev_badge = ""
        if cand.event_status == "unknown":
            ev_badge = (
                " <span style='background-color:#fef3c7;color:#92400e;border:1px solid #fcd34d;"
                "font-size:10.5px;font-weight:600;padding:1px 6px;border-radius:4px;'>"
                "⚠️ 待核验财报</span>"
            )

        picks_html_list.append(
            f"""
        <div style="margin: 5px 0; padding: 7px 12px; background-color: #ffffff; border: 1px solid #e2e8f0; border-radius: 6px; font-size: 12.5px; display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;">
          <div>
            <b style="color: #0f172a; font-size: 13.5px;">{html_lib.escape(cand.symbol)}</b>
            <span style="color: #475569; font-weight: 600; margin-left: 4px;">${cand.entry_reference:.2f}</span>
            <span style="margin-left: 8px;">{badge}{ev_badge}</span>
          </div>
          <div style="color: #64748b; font-size: 12px;">
            <span>失效位: <b style="color: #334155;">${cand.invalidation_level:.2f}</b></span> &nbsp;|&nbsp;
            <span>初始止损: <b style="color: #dc2626;">${cand.initial_stop:.2f}</b></span>
            <span style="color:#64748b;">(风险 ${cand.risk_per_share:.2f}/股)</span>
          </div>
        </div>
        """
        )

    if not picks_html_list:
        if report.is_failed:
            picks_content = (
                "<div style='color:#991b1b;font-weight:700;padding:6px 0;font-size:12.5px;'>"
                "❌ 扫描失败（Scan Failed）：未获取有效标的日线，无法产出候选列表。</div>"
            )
        elif report.is_partial:
            picks_content = (
                "<div style='color:#991b1b;font-weight:600;padding:6px 0;font-size:12.5px;'>"
                "⚠️ 扫描不完整（Partial Scan），当前已采集样本中暂无命中候选。</div>"
            )
        else:
            picks_content = (
                "<div style='color:#64748b;font-style:italic;padding:6px 0;font-size:12.5px;'>"
                "当前交易日按全部数据质量与风控门禁过滤后，正常股股票池无符合条件的候选标的。</div>"
            )
    else:
        picks_content = "".join(picks_html_list)

    narrative_line = (
        f"<div style='margin-bottom:8px;font-size:12.5px;color:#0f172a;line-height:1.5;'>"
        f"🌐 <b>全球跨市场主线：</b><span style='color:#0369a1;'>{html_lib.escape(narrative)}</span></div>"
        if narrative
        else ""
    )

    adj_label = ADJUSTMENT_MODE_LABELS.get(
        report.manifest.adjustment_mode, report.manifest.adjustment_mode
    )

    clean_audit_html = ""
    if not report.is_partial and not report.is_failed:
        cov_parts: List[str] = []
        if (
            report.common_coverage is not None
            and report.common_coverage.expected > 0
            and report.common_coverage.data_failed > 0
        ):
            c = report.common_coverage
            cov_parts.append(f"Stage A {c.valid}/{c.expected}（质量门禁剔除 {c.data_failed} 只）")
        if (
            report.standard_result.coverage is not None
            and report.standard_result.coverage.expected > 0
            and report.standard_result.coverage.data_failed > 0
        ):
            sc = report.standard_result.coverage
            cov_parts.append(f"正常股 Stage B {sc.valid}/{sc.expected}（质量门禁剔除 {sc.data_failed} 只）")
        if cov_parts:
            clean_audit_html = (
                "<div style='margin-top:8px;font-size:11.5px;color:#475569;'>"
                f"📋 <b>覆盖对账：</b>{html_lib.escape('；'.join(cov_parts))}（预算未处理 0，覆盖率达标）</div>"
            )

    return f"""
<div id="top" style="background: linear-gradient(135deg, #f8fafc 0%, #f1f5f9 100%); border: 1px solid #cbd5e1; border-left: 6px solid #2563eb; border-radius: 8px; padding: 14px 18px; margin-bottom: 22px; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;">
  <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px; border-bottom: 1px solid #e2e8f0; padding-bottom: 8px;">
    <span style="font-size: 15px; font-weight: 800; color: #1e3a8a;">⚡ 晨读 30 秒操盘速览</span>
    <span style="font-size: 11.5px; color: #64748b;">交易日：{report.manifest.as_of_session} | 口径：{adj_label}</span>
  </div>
  <div style="margin-bottom: 8px; font-size: 13px; color: #334155;">
    🧭 <b>大势定调：</b><span style="color: {bias_color}; font-weight: 700;">{regime_name}</span>
    （规则置信度 {confidence:.0%}）{raw_note_html} &nbsp;|&nbsp;
    <b>温度：</b>{temp} &nbsp;|&nbsp;
    <b>门禁：</b><span style="color: #047857; font-weight: 600;">{gate_note}</span>
  </div>
  {narrative_line}
  <div style="margin-top: 10px;">
    <div style="font-size: 13px; font-weight: 700; color: #0f172a; margin-bottom: 6px;">🎯 今日核心确定性排名 Top 焦点池（真实结构失效位）：</div>
    {picks_content}
  </div>
  {clean_audit_html}
  <div style="margin-top: 10px; padding: 6px 10px; background-color: #fef2f2; border: 1px solid #fee2e2; border-radius: 4px; font-size: 11.5px; color: #991b1b;">
    ⚠️ <b>研究清单声明：</b>本报告基于已完成日线生成，所有失效位与初始止损由策略依据真实结构位与 ATR 计算；仅供盘后研究与风控参考。
  </div>
</div>
""".strip()


def _format_candidates_table_html(
    candidates: Sequence[CandidateScore],
    expected_profile: str,
    accent_color: str = "#1e40af",
) -> str:
    if not candidates:
        return ""

    headers = [
        "标的",
        "评分",
        "命中策略 / 形态",
        "参考入场",
        "失效位 / 初始止损",
        "风险 / 目标",
        "历史完整度",
        "关键依据",
    ]
    th_cells = [
        f"<th style='background:#f1f5f9;color:#334155;padding:8px 10px;font-size:12px;border:1px solid #cbd5e1;text-align:left;white-space:nowrap;'>{h}</th>"
        for h in headers
    ]

    rows_html = []
    for idx, cand in enumerate(candidates):
        _validate_candidate_for_output(cand, expected_profile)
        bg = "#f8fafc" if idx % 2 == 1 else "#ffffff"
        target_str = f"${cand.target_price:.2f}" if cand.target_price is not None else "--"
        strat_label = STRATEGY_SHORT_NAMES.get(cand.primary_strategy_id, cand.primary_strategy_id)
        setup_label = SETUP_TYPE_LABELS.get(cand.primary_setup_type, cand.primary_setup_type)
        hist_label = "完整" if cand.history_quality == "full" else "部分(次新)"
        stop_basis_cn = html_lib.escape(_format_stop_basis_cn(cand.stop_basis))
        ev_html = _format_evidence_html(cand)

        resonance_html = ""
        if len(cand.matched_strategy_ids) >= 2:
            matched_labels = [STRATEGY_SHORT_NAMES.get(s, s) for s in cand.matched_strategy_ids]
            resonance_html = (
                f"<div style='margin-top:4px;'><span style='background-color:#fee2e2;color:#dc2626;"
                f"border:1px solid #fca5a5;font-size:10.5px;font-weight:700;padding:1px 5px;border-radius:4px;'>"
                f"🔥 共振：{' + '.join(html_lib.escape(x) for x in matched_labels)}</span></div>"
            )

        event_html = ""
        if cand.event_status == "unknown":
            event_html = (
                "<div style='margin-top:4px;'><span style='background-color:#fef3c7;color:#92400e;"
                "border:1px solid #fcd34d;font-size:10.5px;font-weight:600;padding:1px 5px;border-radius:4px;'>"
                "⚠️ 待人工核验财报</span></div>"
            )
        elif cand.event_status == "checked_clear":
            event_html = (
                "<div style='margin-top:4px;'><span style='background-color:#dcfce7;color:#166534;"
                "border:1px solid #86efac;font-size:10.5px;font-weight:600;padding:1px 5px;border-radius:4px;'>"
                "✅ 财报窗已核验</span></div>"
            )

        rows_html.append(
            f"<tr style='background-color:{bg};'>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-weight:700;color:{accent_color};white-space:nowrap;'>{html_lib.escape(cand.symbol)}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-weight:700;color:#b45309;white-space:nowrap;'>{cand.total_score:.1f}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;white-space:nowrap;'><b>{html_lib.escape(strat_label)}</b><br><span style='color:#64748b;font-size:11.5px;'>{html_lib.escape(setup_label)}</span>{resonance_html}{event_html}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-weight:600;white-space:nowrap;'>${cand.entry_reference:.2f}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-size:12px;'>失效: <b>${cand.invalidation_level:.2f}</b><br>止损: <b style='color:#dc2626;'>${cand.initial_stop:.2f}</b><br><span style='color:#64748b;font-size:11px;'>{stop_basis_cn}</span></td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-size:12px;white-space:nowrap;'>风险: ${cand.risk_per_share:.2f}<br>目标: {target_str}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-size:12px;white-space:nowrap;'>{hist_label}</td>"
            f"<td style='padding:8px 10px;border:1px solid #e2e8f0;font-size:11.5px;color:#334155;line-height:1.5;'>{ev_html}</td>"
            f"</tr>"
        )

    return (
        "<div style='overflow-x:auto;margin:8px 0 14px 0;'>"
        "<table style='border-collapse:collapse;width:100%;"
        "font-family:-apple-system,BlinkMacSystemFont,sans-serif;font-size:12.5px;'>"
        f"<thead><tr>{''.join(th_cells)}</tr></thead>"
        f"<tbody>{''.join(rows_html)}</tbody></table></div>"
    )


def format_report_text(
    report: ScanRunReport,
    ai_advice: Optional[Any] = None,
) -> str:
    lines: List[str] = [
        "=" * 70,
        f"Run Manifest: id={report.manifest.run_id} | commit={report.manifest.commit_sha} | "
        f"mode={report.manifest.mode} | as_of_session={report.manifest.as_of_session} | "
        f"adj={report.manifest.adjustment_mode} | status={report.run_status}",
        "=" * 70,
    ]

    if report.manifest.mode == "intraday" and not report.intraday_triggers_evaluated:
        lines.append(
            "ℹ️ 盘中运行提示：当前未接入分钟行情源，本报告仅提供上一已完成交易日（D-1）的日线候选观察。"
        )
        lines.append("")

    if report.is_failed:
        lines.append("❌ [SCAN FAILED] 本轮扫描未能获取有效标的日线，请勿按零候选解读！")
        cov_str = _format_coverage_text(report)
        if cov_str:
            lines.append(f"   覆盖对账: {cov_str}")
        if report.standard_result.partial_reasons:
            lines.append(f"   Standard reasons: {', '.join(report.standard_result.partial_reasons)}")
        lines.append("")
    elif report.is_partial:
        lines.append("⚠️ [INCOMPLETE / PARTIAL SCAN] 本次扫描不完整，请勿按完整全市场 0 命中解读！")
        cov_str = _format_coverage_text(report)
        if cov_str:
            lines.append(f"   覆盖对账: {cov_str}")
        if report.standard_result.partial_reasons:
            lines.append(f"   Standard partial reasons: {', '.join(report.standard_result.partial_reasons)}")
        if report.microcap_result and report.microcap_result.partial_reasons:
            lines.append(f"   Microcap partial reasons: {', '.join(report.microcap_result.partial_reasons)}")
        lines.append("")

    if report.market_regime is not None:
        lines.append(report.market_regime.to_text())
        if (
            report.market_context is not None
            and report.market_context.raw_index_regime_id
            and report.market_context.raw_index_regime_id != report.market_context.regime_id
        ):
            lines.append(
                f"   Effective Regime: {report.market_context.regime_id} ({report.market_context.regime_name}) "
                f"| Raw Index Regime: {report.market_context.raw_index_regime_id} ({report.market_context.raw_index_regime_name})"
            )
        lines.append("")

    if ai_advice is not None and hasattr(ai_advice, "to_text"):
        txt = ai_advice.to_text()
        if txt and txt.strip():
            lines.append(txt)
            lines.append("")

    lines.append("【Standard Equity Profile 确定性排名候选】")
    lines.append("-" * 70)
    if not report.standard_candidates:
        if report.is_failed:
            lines.append("❌ 扫描失败（Scan Failed）：未获取有效标的日线，无法产出候选列表。")
        elif report.is_partial:
            lines.append("⚠️ 扫描不完整（Partial），已采集样本无命中候选。")
        else:
            lines.append("当前交易日无符合 Standard Equity 策略与风控门禁的标的。")
    else:
        for idx, cand in enumerate(report.standard_candidates, start=1):
            _validate_candidate_for_output(cand, STANDARD_EQUITY_PROFILE)
            ev_tag = (
                f" | Event={cand.event_status}"
                if cand.event_status != "not_required"
                else ""
            )
            lines.append(
                f"{idx:2d}. {cand.symbol:6s} | Score={cand.total_score:5.1f} | "
                f"{cand.primary_strategy_id}({cand.primary_setup_type}) | "
                f"Entry=${cand.entry_reference:.2f} | Inval=${cand.invalidation_level:.2f} | "
                f"Stop=${cand.initial_stop:.2f} ({cand.stop_basis}) | Hist={cand.history_quality}{ev_tag}"
            )
            lines.append(f"    Evidence: {_format_evidence_summary(cand)}")

    # 独立展示实验性 Microcap 附录（绝不混入 Standard）
    if report.microcap_result is not None:
        lines.append("")
        lines.append("=" * 70)
        lines.append("【⚠️ Microcap Experimental Appendix（独立隔离实验区，默认关闭）】")
        lines.append("-" * 70)
        if not report.microcap_candidates:
            lines.append("实验分支无通过 Fail-Closed 风险校验且满足策略的标的。")
        else:
            for idx, cand in enumerate(report.microcap_candidates, start=1):
                _validate_candidate_for_output(cand, MICROCAP_EXPERIMENTAL_PROFILE)
                lines.append(
                    f"{idx:2d}. {cand.symbol:6s} | Score={cand.total_score:5.1f} | "
                    f"Entry=${cand.entry_reference:.3f} | Inval=${cand.invalidation_level:.3f} | "
                    f"Stop=${cand.initial_stop:.3f} ({cand.stop_basis})"
                )

    lines.append("")
    lines.append(report.metrics.to_github_summary(str(report.manifest.as_of_session)))
    return "\n".join(lines)


def format_report_html(
    report: ScanRunReport,
    ai_advice: Optional[Any] = None,
) -> str:
    parts: List[str] = [
        "<style>"
        "table { border-collapse: collapse; width: 100%; }"
        "</style>",
        f"<h2>美股盘后候选扫描与风控内参 - {report.manifest.as_of_session}</h2>",
    ]

    partial_banner = _format_partial_banner_html(report)
    if partial_banner:
        parts.append(partial_banner)

    intraday_notice = _format_intraday_notice_html(report)
    if intraday_notice:
        parts.append(intraday_notice)

    parts.append(_format_executive_summary_html(report))

    if report.market_regime is not None:
        parts.append(report.market_regime.to_html())

    if ai_advice is not None and hasattr(ai_advice, "to_html"):
        adv_html = ai_advice.to_html()
        if adv_html and adv_html.strip():
            parts.append(adv_html)

    # 今日策略运行状态一览（一眼看清哪些放行命中、哪些被大盘门禁关闭）
    status_overview = _format_strategy_status_overview_html(report)
    if status_overview:
        parts.append(status_overview)

    # 正常股主候选表（按策略族与综合排名清晰分区）
    parts.append(
        "<h3 style='color:#0f172a;margin-top:20px;border-bottom:2px solid #2563eb;padding-bottom:6px;'>"
        "📈 正常股确定性排序候选池（Top N）</h3>"
    )
    if not report.standard_candidates:
        if report.is_failed:
            parts.append(
                "<p style='color:#991b1b;font-weight:700;font-size:13px;'>"
                "❌ 本次扫描失败（Scan Failed）：未获取有效标的日线，无法产出候选列表。</p>"
            )
        elif report.is_partial:
            parts.append(
                "<p style='color:#991b1b;font-weight:600;font-size:13px;'>"
                "⚠️ 本次扫描不完整（Partial Scan），当前已采集样本中暂无命中候选。</p>"
            )
        else:
            parts.append(
                "<p style='color:#64748b;font-style:italic;font-size:13px;'>"
                "当前交易日无通过全部活跃策略与大盘风控门禁的正常股候选标的。</p>"
            )
    else:
        parts.append(_format_candidates_table_html(report.standard_candidates, STANDARD_EQUITY_PROFILE))

    # 独立 Microcap Experimental 附录（仙股观察区，与正常股严格隔离）
    if report.microcap_result is not None:
        if report.microcap_advisory_mode:
            mc_desc = (
                "本区为微盘仙股纯技术形态观察清单（$0.20~$5.00，成交额 ≥ $20 万），"
                "<b>未接入实时买卖价差、增发稀释与停牌风控数据</b>，严禁与正常股混排或重仓操作，介入前请务必人工核查盘口与公告。"
            )
            mc_empty_msg = "本轮仙股观察区暂无满足低位窄箱放量起爆条件的标的。"
        else:
            mc_desc = "仅包含通过 Fail-Closed 风险审查的微盘实验标的，严禁与正常股混排或共用风控参数。"
            mc_empty_msg = "本轮无通过 Fail-Closed 风险校验且满足实验条件的微盘标的。"

        parts.append(
            "<div style='margin-top:28px;padding:14px 16px;background-color:#fffbeb;"
            "border:1px solid #f59e0b;border-left:6px solid #d97706;border-radius:8px;'>"
            "<h3 style='color:#92400e;margin:0 0 8px 0;'>⚠️ 仙股观察区（Microcap Experimental Appendix · 独立隔离）</h3>"
            f"<p style='color:#78350f;font-size:12px;margin:0 0 10px 0;'>{mc_desc}</p>"
        )
        if report.microcap_candidates:
            parts.append(
                _format_candidates_table_html(
                    report.microcap_candidates,
                    MICROCAP_EXPERIMENTAL_PROFILE,
                    accent_color="#92400e",
                )
            )
        else:
            parts.append(
                f"<p style='color:#92400e;font-style:italic;font-size:12.5px;margin:0;'>{mc_empty_msg}</p>"
            )
        parts.append("</div>")

    # 底部附录：策略规则字典
    if report.strategy_metadata:
        parts.append(format_all_playbooks_appendix_html(list(report.strategy_metadata.keys())))

    return "\n".join(parts)
