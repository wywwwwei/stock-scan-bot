from typing import Dict, List, Tuple

from scanner.models.setup import FundamentalSnapshot


def evaluate_midcap_growth_fundamentals(
    fund: FundamentalSnapshot,
    *,
    min_market_cap: float = 2_000_000_000.0,
    max_market_cap: float = 15_000_000_000.0,
    min_rev_growth: float = 0.15,
    min_eps_growth: float = 0.15,
    min_roe: float = 0.12,
    min_op_margin: float = 0.05,
) -> Tuple[bool, List[str], Dict[str, object]]:
    """
    中市值超级成长共同业绩与预期改善门禁：
    1. 市值严格位于 [min_market_cap, max_market_cap)；
    2. 营收增速 >= 15%；
    3. 盈利/预期改善三项支柱满足至少 2 项：
       - 盈利增速：EPS 增速 >= 15% 或 季度盈利增速 >= 15%
       - 预期改善：forward_eps > trailing_eps（市场一致预期盈利扩张）
       - 盈利质量：ROE >= 12% 且 FCF > 0 且 营业利润率达标（高增速 >= 30% 时放宽为 >= 0%）
    清晰区分字段缺失 (MISSING_FUNDAMENTAL_FIELD:*) 与已知未达标。
    """
    if fund.market_cap is None:
        return False, ["MISSING_FUNDAMENTAL_FIELD:market_cap"], {}
    if fund.market_cap < min_market_cap:
        return False, ["MARKET_CAP_BELOW_MIDCAP"], {}
    if fund.market_cap >= max_market_cap:
        return False, ["MARKET_CAP_ABOVE_MIDCAP"], {}

    if fund.rev_growth is None:
        return False, ["MISSING_FUNDAMENTAL_FIELD:rev_growth"], {}
    if fund.rev_growth < min_rev_growth:
        return False, ["LOW_REV_GROWTH"], {}

    # 支柱 1：盈利增速
    eps_known = (fund.eps_growth is not None) or (fund.earnings_quarterly_growth is not None)
    eps_pillar = (
        (fund.eps_growth is not None and fund.eps_growth >= min_eps_growth)
        or (
            fund.earnings_quarterly_growth is not None
            and fund.earnings_quarterly_growth >= min_eps_growth
        )
    )

    # 支柱 2：盈利预期改善 (forward_eps > trailing_eps)
    fwd_known = (fund.forward_eps is not None) and (fund.trailing_eps is not None)
    fwd_pillar = fwd_known and (float(fund.forward_eps) > float(fund.trailing_eps))  # type: ignore[arg-type]

    # 支柱 3：盈利质量 (ROE + FCF + 营业利润率)
    op_floor = 0.0 if fund.rev_growth >= 0.30 else min_op_margin
    qual_known = (fund.roe is not None) and (fund.fcf is not None) and (fund.op_margin is not None)
    qual_pillar = (
        qual_known
        and float(fund.roe) >= min_roe  # type: ignore[arg-type]
        and float(fund.fcf) > 0.0  # type: ignore[arg-type]
        and float(fund.op_margin) >= op_floor  # type: ignore[arg-type]
    )

    pillars_passed: List[str] = []
    if eps_pillar:
        pillars_passed.append("eps_growth")
    if fwd_pillar:
        pillars_passed.append("forward_eps_up")
    if qual_pillar:
        pillars_passed.append("quality_profit")

    missing_pillars: List[str] = []
    if not eps_known:
        missing_pillars.append("eps_growth")
    if not fwd_known:
        missing_pillars.append("forward_eps")
    if not qual_known:
        missing_pillars.append("quality_profit")

    if len(pillars_passed) < 2:
        # 若潜在通过数（已通过 + 缺失）>= 2，说明是字段缺失阻断而非已知业绩双败
        if len(pillars_passed) + len(missing_pillars) >= 2 and missing_pillars:
            return False, [f"MISSING_FUNDAMENTAL_FIELD:{','.join(missing_pillars)}"], {}
        return False, ["INSUFFICIENT_EARNINGS_IMPROVEMENT_PILLARS"], {}

    return True, [], {
        "pillars_passed": tuple(pillars_passed),
        "rev_growth": fund.rev_growth,
        "eps_best": max(
            fund.eps_growth if fund.eps_growth is not None else -999.0,
            fund.earnings_quarterly_growth if fund.earnings_quarterly_growth is not None else -999.0,
        ),
        "roe": fund.roe,
        "op_margin": fund.op_margin,
        "market_cap": fund.market_cap,
    }
