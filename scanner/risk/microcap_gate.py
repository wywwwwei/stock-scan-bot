from typing import Dict, List, Mapping, Tuple

from scanner.models.decision import StrategyDecision
from scanner.models.profile import MICROCAP_EXPERIMENTAL_PROFILE
from scanner.models.setup import MicrocapRiskSnapshot


class MicrocapEligibilityGate:
    """
    microcap-experimental 专属强制风险门禁：
    - Fail Closed：缺少 spread、float、增发、反向拆股、停牌、事件任意字段即拒绝；
    - 拒绝停牌、近期增发/反向拆股、价差过宽或临近高危事件的标的；
    - 严禁与 standard-equity 共用阈值。
    """

    def __init__(
        self,
        max_spread_pct: float = 3.0,
        min_free_float: float = 500_000.0,
        advisory_mode: bool = False,
    ) -> None:
        self.max_spread_pct = max_spread_pct
        self.min_free_float = min_free_float
        self.advisory_mode = advisory_mode

    def evaluate_symbol(
        self,
        symbol: str,
        risk: MicrocapRiskSnapshot | None,
    ) -> Tuple[bool, Tuple[str, ...]]:
        if risk is None:
            if self.advisory_mode:
                return True, ()
            return False, ("FAIL_CLOSED:MISSING_RISK_SNAPSHOT",)

        if not risk.data_complete and not self.advisory_mode:
            return False, (
                f"FAIL_CLOSED:MISSING_FIELDS:{','.join(risk.missing_fields)}",
            )

        reasons: List[str] = []
        if risk.is_halted:
            reasons.append("HALTED")
        if risk.has_recent_dilution:
            reasons.append("RECENT_DILUTION")
        if risk.has_recent_reverse_split:
            reasons.append("RECENT_REVERSE_SPLIT")
        if risk.upcoming_event:
            reasons.append("UPCOMING_HIGH_RISK_EVENT")
        if risk.bid_ask_spread_pct is not None and risk.bid_ask_spread_pct > self.max_spread_pct:
            reasons.append(f"WIDE_SPREAD:{risk.bid_ask_spread_pct:.2f}%>{self.max_spread_pct:.2f}%")
        if risk.free_float is not None and risk.free_float < self.min_free_float:
            reasons.append(f"TINY_FLOAT:{risk.free_float:.0f}<{self.min_free_float:.0f}")

        if reasons:
            return False, tuple(reasons)
        return True, ()

    def filter_eligible_symbols(
        self,
        symbols: List[str],
        risk_snapshots: Mapping[str, MicrocapRiskSnapshot],
    ) -> Tuple[List[str], Dict[str, Tuple[str, ...]]]:
        eligible: List[str] = []
        rejected: Dict[str, Tuple[str, ...]] = {}
        for sym in symbols:
            ok, reasons = self.evaluate_symbol(sym, risk_snapshots.get(sym))
            if ok:
                eligible.append(sym)
            else:
                rejected[sym] = reasons
        return eligible, rejected

    def filter_decisions(
        self,
        decisions: List[StrategyDecision],
        risk_snapshots: Mapping[str, MicrocapRiskSnapshot],
    ) -> Tuple[List[StrategyDecision], List[StrategyDecision]]:
        passed: List[StrategyDecision] = []
        rejected: List[StrategyDecision] = []
        for d in decisions:
            if d.profile_id != MICROCAP_EXPERIMENTAL_PROFILE:
                raise ValueError(
                    f"MicrocapEligibilityGate refused decision with profile_id={d.profile_id}"
                )
            if not d.matched:
                continue
            ok, reasons = self.evaluate_symbol(d.symbol, risk_snapshots.get(d.symbol))
            if ok:
                passed.append(d)
            else:
                rejected.append(
                    StrategyDecision(
                        **{
                            **d.__dict__,
                            "matched": False,
                            "rejection_reasons": d.rejection_reasons + reasons,
                        }
                    )
                )
        return passed, rejected
