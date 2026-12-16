from datetime import datetime
from typing import Dict, List, Mapping, Optional, Tuple

from scanner.models.decision import StrategyDecision
from scanner.models.profile import MICROCAP_EXPERIMENTAL_PROFILE
from scanner.models.setup import MicrocapRiskSnapshot


class MicrocapEligibilityGate:
    """
    microcap-experimental 专属强制风险门禁：
    - Fail Closed：缺少 spread、float、增发、反向拆股、停牌、事件任意字段，或数值非法（NaN/inf/越界），
      或 observed_at 缺失/过期/晚于当前观测时间，严格模式一律拒绝；
    - 拒绝停牌、近期增发/反向拆股、价差过宽或临近高危事件的标的；
    - 清晰区分数据不可用/非法 (FAIL_CLOSED:*) 与已核验业务拒绝原因；
    - 严禁与 standard-equity 共用阈值。
    """

    def __init__(
        self,
        max_spread_pct: float = 3.0,
        min_free_float: float = 500_000.0,
        advisory_mode: bool = False,
        max_snapshot_age_hours: float = 24.0,
    ) -> None:
        self.max_spread_pct = max_spread_pct
        self.min_free_float = min_free_float
        self.advisory_mode = advisory_mode
        self.max_snapshot_age_hours = max_snapshot_age_hours

    def evaluate_symbol(
        self,
        symbol: str,
        risk: MicrocapRiskSnapshot | None,
        *,
        reference_time: Optional[datetime] = None,
    ) -> Tuple[bool, Tuple[str, ...]]:
        if risk is None:
            if self.advisory_mode:
                return True, ()
            return False, ("FAIL_CLOSED:MISSING_RISK_SNAPSHOT",)

        if not self.advisory_mode:
            fail_closed_reasons: List[str] = []
            if risk.missing_fields:
                fail_closed_reasons.append(
                    f"FAIL_CLOSED:MISSING_FIELDS:{','.join(risk.missing_fields)}"
                )
            if risk.invalid_fields:
                fail_closed_reasons.append(
                    f"FAIL_CLOSED:INVALID_FIELDS:{','.join(risk.invalid_fields)}"
                )
            fresh_err = risk.freshness_error(
                reference_time=reference_time,
                max_age_hours=self.max_snapshot_age_hours,
            )
            if fresh_err is not None:
                fail_closed_reasons.append(f"FAIL_CLOSED:{fresh_err}")
            if fail_closed_reasons:
                return False, tuple(fail_closed_reasons)

        # 业务风控校验（仅对有效且未触发 Fail Closed 的已核验字段判定）
        invalid_set = set(risk.invalid_fields)
        reasons: List[str] = []
        if risk.is_halted is True:
            reasons.append("HALTED")
        if risk.has_recent_dilution is True:
            reasons.append("RECENT_DILUTION")
        if risk.has_recent_reverse_split is True:
            reasons.append("RECENT_REVERSE_SPLIT")
        if risk.upcoming_event is True:
            reasons.append("UPCOMING_HIGH_RISK_EVENT")
        if (
            risk.bid_ask_spread_pct is not None
            and "bid_ask_spread_pct" not in invalid_set
            and float(risk.bid_ask_spread_pct) > self.max_spread_pct
        ):
            reasons.append(
                f"WIDE_SPREAD:{float(risk.bid_ask_spread_pct):.2f}%>{self.max_spread_pct:.2f}%"
            )
        if (
            risk.free_float is not None
            and "free_float" not in invalid_set
            and float(risk.free_float) < self.min_free_float
        ):
            reasons.append(
                f"TINY_FLOAT:{float(risk.free_float):.0f}<{self.min_free_float:.0f}"
            )

        if reasons:
            return False, tuple(reasons)
        return True, ()

    def filter_eligible_symbols(
        self,
        symbols: List[str],
        risk_snapshots: Mapping[str, MicrocapRiskSnapshot],
        *,
        reference_time: Optional[datetime] = None,
    ) -> Tuple[List[str], Dict[str, Tuple[str, ...]]]:
        eligible: List[str] = []
        rejected: Dict[str, Tuple[str, ...]] = {}
        for sym in symbols:
            ok, reasons = self.evaluate_symbol(
                sym,
                risk_snapshots.get(sym),
                reference_time=reference_time,
            )
            if ok:
                eligible.append(sym)
            else:
                rejected[sym] = reasons
        return eligible, rejected

    def filter_decisions(
        self,
        decisions: List[StrategyDecision],
        risk_snapshots: Mapping[str, MicrocapRiskSnapshot],
        *,
        reference_time: Optional[datetime] = None,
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
            ok, reasons = self.evaluate_symbol(
                d.symbol,
                risk_snapshots.get(d.symbol),
                reference_time=reference_time,
            )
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
