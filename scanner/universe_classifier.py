from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple

from scanner.data_contract import MarketDataSnapshot, ReadOnlyBarView
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)
from scanner.profiles.microcap_experimental import MicrocapExperimentalProfile
from scanner.profiles.standard_equity import StandardEquityProfile


@dataclass(frozen=True)
class ClassificationResult:
    """
    互斥的 Profile 分流结果 (A13 / A14 / M07)：
    每只股票最多只进入一个 Profile（standard_symbols / microcap_symbols / rejected）。
    """

    standard_symbols: Tuple[str, ...]
    microcap_symbols: Tuple[str, ...]
    rejected: Mapping[str, str]  # symbol -> reason
    rejection_counts: Mapping[str, int] = field(default_factory=dict)

    def profile_for(self, symbol: str) -> Optional[ProfileId]:
        if symbol in self.standard_symbols:
            return STANDARD_EQUITY_PROFILE
        if symbol in self.microcap_symbols:
            return MICROCAP_EXPERIMENTAL_PROFILE
        return None


class UniverseClassifier:
    """
    在共同 DataQualityGate 校验后，将通过质量门禁的股票互斥分流到：
    - standard-equity（默认启用）
    - microcap-experimental（默认关闭，仅显式启用时生效）
    - rejected（带明确拒绝原因）

    严禁未通过 DataQualityGate 的原始行情直接进入分类 (A13)。
    """

    def __init__(
        self,
        standard_profile: Optional[StandardEquityProfile] = None,
        microcap_profile: Optional[MicrocapExperimentalProfile] = None,
    ) -> None:
        self.standard_profile = standard_profile or StandardEquityProfile()
        self.microcap_profile = microcap_profile or MicrocapExperimentalProfile()

    def classify(
        self,
        snapshot: MarketDataSnapshot,
        require_validated_snapshot: bool = True,
    ) -> ClassificationResult:
        if require_validated_snapshot and not isinstance(snapshot, MarketDataSnapshot):
            raise TypeError(
                "UniverseClassifier requires a DataQualityGate-validated MarketDataSnapshot (A13)"
            )

        standard: List[str] = []
        microcap: List[str] = []
        rejected: Dict[str, str] = {}
        rejection_counts: Dict[str, int] = {}

        # 先记录在 DataQualityGate 阶段被拦截的股票
        for err in snapshot.errors:
            if err.symbol not in snapshot.bars and err.symbol not in rejected:
                reason = f"DATA_QUALITY:{err.code}"
                rejected[err.symbol] = reason
                rejection_counts[reason] = rejection_counts.get(reason, 0) + 1

        # 确定性按 symbol 顺序分类，确保互斥
        for symbol in sorted(snapshot.bars.keys()):
            bar_view: ReadOnlyBarView = snapshot.bars[symbol]
            if bar_view.as_of_session != snapshot.as_of_session:
                reason = "DATA_QUALITY:SESSION_MISMATCH"
                rejected[symbol] = reason
                rejection_counts[reason] = rejection_counts.get(reason, 0) + 1
                continue
            if bar_view.adjustment_mode != snapshot.adjustment_mode:
                reason = "DATA_QUALITY:ADJUSTMENT_MISMATCH"
                rejected[symbol] = reason
                rejection_counts[reason] = rejection_counts.get(reason, 0) + 1
                continue

            std_ok, std_reason = self.standard_profile.matches(bar_view)
            if std_ok:
                standard.append(symbol)
                continue

            mc_ok, mc_reason = self.microcap_profile.matches(bar_view)
            if mc_ok:
                microcap.append(symbol)
                continue

            final_reason = std_reason or mc_reason or "UNCLASSIFIED"
            rejected[symbol] = final_reason
            rejection_counts[final_reason] = rejection_counts.get(final_reason, 0) + 1

        return ClassificationResult(
            standard_symbols=tuple(standard),
            microcap_symbols=tuple(microcap),
            rejected=rejected,
            rejection_counts=rejection_counts,
        )
