from dataclasses import dataclass, field
from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from scanner.models.decision import Evidence, StrategyDecision
from scanner.models.profile import ProfileId


@dataclass(frozen=True)
class CandidateScore:
    """
    跨策略去重、确定性排序后的最终候选对象 (M18 / A09 / A14)。
    同一股票在同一 Profile 内最多出现一次，保留全部命中的策略原因与真实结构止损位。
    """

    profile_id: ProfileId
    symbol: str
    as_of_session: date
    total_score: float
    primary_strategy_id: str
    primary_family: str
    primary_setup_type: str
    matched_strategy_ids: Tuple[str, ...]
    matched_families: Tuple[str, ...]
    matched_decisions: Tuple[StrategyDecision, ...]
    entry_reference: float
    invalidation_level: float
    initial_stop: float
    target_price: Optional[float]
    risk_per_share: float
    stop_basis: str
    history_quality: str
    trigger_status: str
    evidence: Tuple[Evidence, ...] = field(default_factory=tuple)
    reasons: Tuple[str, ...] = field(default_factory=tuple)
    sector: str = "Unknown"


class CandidateRanker:
    """
    Profile 隔离的确定性聚合与排序器 (B10 / M18 / A09 / A14)：
    - 严格拒绝其他 Profile 的 Decision (A14)；
    - 同一股票多策略命中合并为单一 CandidateScore（仅对独立正交策略族给予有限多族确认加分，不重复占用 Top N 名额）；
    - 固定排序键 (-round(total_score, 6), symbol)，彻底消除多线程完成顺序导致的不稳定性 (A09)；
    - 支持按策略族配额 (max_per_family) 与行业上限 (max_per_sector) 截取 Top N。
    """

    def __init__(
        self,
        profile_id: ProfileId,
        max_per_family: int = 5,
        max_per_sector: Optional[int] = 4,
        top_n: int = 15,
    ) -> None:
        self.profile_id: ProfileId = profile_id
        self.max_per_family = max_per_family
        self.max_per_sector = max_per_sector
        self.top_n = top_n

    def rank(
        self,
        decisions: Sequence[StrategyDecision],
        sectors_by_symbol: Optional[Mapping[str, str]] = None,
    ) -> Tuple[CandidateScore, ...]:
        grouped: Dict[str, List[StrategyDecision]] = {}

        for d in decisions:
            if d.profile_id != self.profile_id:
                raise ValueError(
                    f"CandidateRanker[{self.profile_id}] refused decision for "
                    f"'{d.symbol}' with profile_id='{d.profile_id}' (A14)"
                )
            if not d.matched:
                continue
            if (
                d.entry_reference is None
                or d.invalidation_level is None
                or d.initial_stop is None
                or not d.evidence
            ):
                raise ValueError(
                    f"CandidateRanker refused untraceable decision for '{d.symbol}' ({d.strategy_id}) (A12)"
                )
            grouped.setdefault(d.symbol, []).append(d)

        candidates: List[CandidateScore] = []
        for sym in sorted(grouped.keys()):
            # 按确定性键排内部决策，确保 primary_decision 绝不依赖线程完成顺序 (A09)
            sym_decisions = sorted(
                grouped[sym],
                key=lambda x: (-round(x.total_score, 6), x.strategy_id, x.family),
            )
            primary = sym_decisions[0]

            # 统计独立策略族数量（同一族不重复加分）
            unique_families = tuple(dict.fromkeys(d.family for d in sym_decisions))
            unique_strats = tuple(dict.fromkeys(d.strategy_id for d in sym_decisions))
            orthogonal_bonus = min(10.0, max(0, len(unique_families) - 1) * 5.0)
            combined_score = round(min(100.0, primary.total_score + orthogonal_bonus), 2)

            reasons = tuple(
                f"{d.strategy_id}({d.setup_type or d.family}, score={d.total_score:.1f})"
                for d in sym_decisions
            )

            all_evidence: List[Evidence] = []
            for d in sym_decisions:
                all_evidence.extend(d.evidence)

            sector = (sectors_by_symbol.get(sym, "Unknown") if sectors_by_symbol else "Unknown") or "Unknown"

            candidates.append(
                CandidateScore(
                    profile_id=self.profile_id,
                    symbol=sym,
                    as_of_session=primary.as_of_session,
                    total_score=combined_score,
                    primary_strategy_id=primary.strategy_id,
                    primary_family=primary.family,
                    primary_setup_type=primary.setup_type,
                    matched_strategy_ids=unique_strats,
                    matched_families=unique_families,
                    matched_decisions=tuple(sym_decisions),
                    entry_reference=primary.entry_reference,
                    invalidation_level=primary.invalidation_level,
                    initial_stop=primary.initial_stop,
                    target_price=primary.target_price,
                    risk_per_share=primary.risk_per_share or round(max(0.01, primary.entry_reference - primary.initial_stop), 2),
                    stop_basis=primary.stop_basis,
                    history_quality=primary.history_quality,
                    trigger_status=primary.trigger_status,
                    evidence=tuple(all_evidence),
                    reasons=reasons,
                    sector=sector,
                )
            )

        # 全局确定性排序：score DESC, symbol ASC (A09 / B10)
        candidates.sort(key=lambda c: (-round(c.total_score, 6), c.symbol))

        # 应用策略族配额与行业集中度上限
        selected: List[CandidateScore] = []
        family_counts: Dict[str, int] = {}
        sector_counts: Dict[str, int] = {}

        for cand in candidates:
            if len(selected) >= self.top_n:
                break
            fam_cnt = family_counts.get(cand.primary_family, 0)
            if fam_cnt >= self.max_per_family:
                continue
            if (
                self.max_per_sector is not None
                and cand.sector != "Unknown"
                and sector_counts.get(cand.sector, 0) >= self.max_per_sector
            ):
                continue

            selected.append(cand)
            family_counts[cand.primary_family] = fam_cnt + 1
            if cand.sector != "Unknown":
                sector_counts[cand.sector] = sector_counts.get(cand.sector, 0) + 1

        return tuple(selected)
