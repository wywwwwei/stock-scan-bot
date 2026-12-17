from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple

from scanner.data_contract import MarketDataSnapshot, ReadOnlyBarView
from scanner.models.profile import (
    LARGE_CAP_VALUE_PROFILE,
    MICROCAP_EXPERIMENTAL_PROFILE,
    MICROCAP_FLAG_PROFILE,
    MIDCAP_GROWTH_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)
from scanner.profiles.large_cap_value import LargeCapValueProfile
from scanner.profiles.microcap_experimental import MicrocapExperimentalProfile
from scanner.profiles.microcap_flag import MicrocapFlagProfile
from scanner.profiles.midcap_growth import MidcapGrowthProfile
from scanner.profiles.standard_equity import StandardEquityProfile


@dataclass(frozen=True)
class ClassificationResult:
    """
    互斥的 Profile 分流结果：
    每只股票最多只进入一个 Profile，刻意落入区间外无人区的标的归入 rejected。
    """

    standard_symbols: Tuple[str, ...]
    microcap_symbols: Tuple[str, ...]
    rejected: Mapping[str, str]  # symbol -> reason
    rejection_counts: Mapping[str, int] = field(default_factory=dict)
    large_cap_symbols: Tuple[str, ...] = field(default_factory=tuple)
    midcap_symbols: Tuple[str, ...] = field(default_factory=tuple)
    microcap_flag_symbols: Tuple[str, ...] = field(default_factory=tuple)

    def profile_for(self, symbol: str) -> Optional[ProfileId]:
        if symbol in self.large_cap_symbols:
            return LARGE_CAP_VALUE_PROFILE
        if symbol in self.midcap_symbols:
            return MIDCAP_GROWTH_PROFILE
        if symbol in self.microcap_flag_symbols:
            return MICROCAP_FLAG_PROFILE
        if symbol in self.standard_symbols:
            return STANDARD_EQUITY_PROFILE
        if symbol in self.microcap_symbols:
            return MICROCAP_EXPERIMENTAL_PROFILE
        return None


class ThreeTierUniverseClassifier:
    """
    三套主 Profile 互斥分流器（在共同 DataQualityGate 校验后执行）：
    1. large-cap-value (>= $20B, Close >= $10, DV >= $20M)
    2. midcap-growth ($2B ~ $15B, Close >= $5, DV >= $10M)
    3. microcap-flag ($50M ~ $300M, Close $0.20 ~ $5.00, DV >= $200K)
    刻意留白 <$50M、$300M~$2B、$15B~$20B 无人区（归入 rejected 并标明原因）。
    """

    def __init__(
        self,
        large_cap_profile: Optional[LargeCapValueProfile] = None,
        midcap_profile: Optional[MidcapGrowthProfile] = None,
        microcap_flag_profile: Optional[MicrocapFlagProfile] = None,
    ) -> None:
        self.large_cap_profile = large_cap_profile or LargeCapValueProfile()
        self.midcap_profile = midcap_profile or MidcapGrowthProfile()
        self.microcap_flag_profile = microcap_flag_profile or MicrocapFlagProfile()

    def classify(
        self,
        snapshot: MarketDataSnapshot,
        *,
        universe_metadata: Optional[Mapping[str, Mapping[str, str]]] = None,
        require_validated_snapshot: bool = True,
    ) -> ClassificationResult:
        if require_validated_snapshot and not isinstance(snapshot, MarketDataSnapshot):
            raise TypeError(
                "ThreeTierUniverseClassifier requires a DataQualityGate-validated MarketDataSnapshot"
            )

        large_syms: List[str] = []
        mid_syms: List[str] = []
        micro_syms: List[str] = []
        rejected: Dict[str, str] = {}
        rejection_counts: Dict[str, int] = {}

        def _rej(sym: str, reason: str) -> None:
            rejected[sym] = reason
            rejection_counts[reason] = rejection_counts.get(reason, 0) + 1

        for err in snapshot.errors:
            if err.symbol not in snapshot.bars and err.symbol not in rejected:
                _rej(err.symbol, f"DATA_QUALITY:{err.code}")

        meta_map = universe_metadata or {}
        for symbol in sorted(snapshot.bars.keys()):
            bar_view: ReadOnlyBarView = snapshot.bars[symbol]
            if bar_view.as_of_session != snapshot.as_of_session:
                _rej(symbol, "DATA_QUALITY:SESSION_MISMATCH")
                continue
            if bar_view.adjustment_mode != snapshot.adjustment_mode:
                _rej(symbol, "DATA_QUALITY:ADJUSTMENT_MISMATCH")
                continue

            sym_meta = meta_map.get(symbol)
            lc_ok, lc_reason = self.large_cap_profile.matches(bar_view, sym_meta)
            if lc_ok:
                large_syms.append(symbol)
                continue

            mc_ok, mc_reason = self.midcap_profile.matches(bar_view, sym_meta)
            if mc_ok:
                mid_syms.append(symbol)
                continue

            mf_ok, mf_reason = self.microcap_flag_profile.matches(bar_view, sym_meta)
            if mf_ok:
                micro_syms.append(symbol)
                continue

            # 明确标注无人区或门槛未达标
            if sym_meta and sym_meta.get("market_cap"):
                _rej(symbol, "DEAD_ZONE_OR_OUTSIDE_PROFILE_BANDS")
            else:
                _rej(symbol, lc_reason or mc_reason or mf_reason or "UNCLASSIFIED")

        return ClassificationResult(
            standard_symbols=tuple(large_syms + mid_syms),
            microcap_symbols=tuple(micro_syms),
            rejected=rejected,
            rejection_counts=rejection_counts,
            large_cap_symbols=tuple(large_syms),
            midcap_symbols=tuple(mid_syms),
            microcap_flag_symbols=tuple(micro_syms),
        )


class UniverseClassifier:
    """
    在共同 DataQualityGate 校验后，将通过质量门禁的股票互斥分流到：
    - standard-equity（默认启用）
    - microcap-experimental（默认关闭，仅显式启用时生效）
    - rejected（带明确拒绝原因）

    严禁未通过 DataQualityGate 的原始行情直接进入分类。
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
                "UniverseClassifier requires a DataQualityGate-validated MarketDataSnapshot"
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
