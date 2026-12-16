from dataclasses import dataclass, field
from typing import Iterable, Set, Tuple

from scanner.fields import FieldKey
from scanner.models.decision import StrategyManifest
from scanner.models.profile import (
    MICROCAP_EXPERIMENTAL_PROFILE,
    ProfileId,
    STANDARD_EQUITY_PROFILE,
)


LONG_HISTORY_FEATURES: frozenset[str] = frozenset(
    {
        FieldKey.MA200.value,
        FieldKey.RS_120D.value,
        FieldKey.RS_250D.value,
    }
)


def canonical_strategy_window_bars(manifest: StrategyManifest) -> int:
    """
    为每个策略固定独立的消费 K 线窗口长度（含预热缓冲），
    确保同策略在不同组合并跑、或长历史阶段超时时拿到的窗口与特征完全一致。
    """
    if manifest.profile_id == STANDARD_EQUITY_PROFILE:
        if manifest.preferred_history_days <= 65 and not manifest.required_features.intersection(
            LONG_HISTORY_FEATURES
        ):
            return 65
        return min(265, manifest.preferred_history_days + 15)
    if manifest.preferred_history_days <= 35:
        return 35
    return min(75, manifest.preferred_history_days + 5)


@dataclass(frozen=True)
class ProfileRequestPlan:
    """
    单个 Profile 的分阶段取数计划：
    - 若活跃策略未声明长周期特征（如 MA200 或 > 65 日历史），stage_c_days 为 None，不触发 260 日请求；
    - standard-equity: 60d (Stage B) -> 260d (Stage C, 仅长期候选) -> fundamentals (Stage D, 仅 Growth 候选)；
    - microcap-experimental: 前置风险数据补齐 (Fail Closed) -> 30d/70d (仅风控通过者)，绝不请求 260d/MA200/Growth。
    """

    profile_id: ProfileId
    stage_b_days: int
    stage_c_days: int | None
    stage_b_features: frozenset[str]
    stage_c_features: frozenset[str]
    needs_fundamentals: bool
    needs_microcap_risk: bool
    short_strategy_ids: Tuple[str, ...]
    long_strategy_ids: Tuple[str, ...]
    fundamental_strategy_ids: Tuple[str, ...]


class RequestPlanner:
    """
    根据启用的 Profile 与活跃策略清单，编译声明式分阶段请求计划。
    """

    def compile_profile_plan(
        self,
        profile_id: ProfileId,
        manifests: Iterable[StrategyManifest],
        *,
        standard_stage_b_days: int = 65,
        standard_stage_c_days: int = 265,
        microcap_stage_b_days: int = 35,
        microcap_stage_c_days: int = 75,
    ) -> ProfileRequestPlan:
        manifest_list = list(manifests)
        for m in manifest_list:
            if m.profile_id != profile_id:
                raise ValueError(
                    f"RequestPlanner[{profile_id}] refused manifest '{m.strategy_id}' "
                    f"with profile_id={m.profile_id}"
                )

        if not manifest_list:
            return ProfileRequestPlan(
                profile_id=profile_id,
                stage_b_days=0,
                stage_c_days=None,
                stage_b_features=frozenset(),
                stage_c_features=frozenset(),
                needs_fundamentals=False,
                needs_microcap_risk=False,
                short_strategy_ids=(),
                long_strategy_ids=(),
                fundamental_strategy_ids=(),
            )

        all_features: Set[str] = set()
        short_ids = []
        long_ids = []
        fund_ids = []
        needs_fundamentals = False
        needs_microcap_risk = False

        base_b_days = (
            standard_stage_b_days
            if profile_id == STANDARD_EQUITY_PROFILE
            else microcap_stage_b_days
        )
        max_c_days = (
            standard_stage_c_days
            if profile_id == STANDARD_EQUITY_PROFILE
            else microcap_stage_c_days
        )

        max_preferred = 0
        requires_long_tier = False

        for m in manifest_list:
            all_features.update(m.required_features)
            max_preferred = max(max_preferred, m.preferred_history_days)
            if "fundamentals" in m.required_datasets:
                needs_fundamentals = True
                fund_ids.append(m.strategy_id)
            if "microcap_risk" in m.required_datasets:
                needs_microcap_risk = True

            # 需要 > base_b_days 或声明了 MA200 等长周期特征的策略归入 Stage C
            if m.preferred_history_days > base_b_days or bool(
                m.required_features.intersection(LONG_HISTORY_FEATURES)
            ):
                requires_long_tier = True
                long_ids.append(m.strategy_id)
            else:
                short_ids.append(m.strategy_id)

        # Stage B 基础门禁与短周期策略所需特征（剥离 MA200 等超长窗口特征，但保留 ADV50/VOL_RATIO_50 供突破前置门禁）
        stage_b_features = frozenset(
            f for f in all_features if f not in LONG_HISTORY_FEATURES
        ) | frozenset(
            {
                FieldKey.CLOSE.value,
                FieldKey.OPEN.value,
                FieldKey.HIGH.value,
                FieldKey.LOW.value,
                FieldKey.VOLUME.value,
                FieldKey.DOLLAR_VOLUME.value,
                FieldKey.MA20.value,
                FieldKey.MA50.value,
                FieldKey.ATR14.value,
                FieldKey.AVG_DOLLAR_VOL_20.value,
                FieldKey.AVG_DOLLAR_VOL_50.value,
                FieldKey.VOL_RATIO_50.value,
            }
        )

        # 仙股实验分支不触发 260 日请求或 MA200 / Growth 基本面
        if profile_id == MICROCAP_EXPERIMENTAL_PROFILE:
            needs_fundamentals = False
            fund_ids = []
            stage_b_features = frozenset(
                f
                for f in stage_b_features
                if f not in LONG_HISTORY_FEATURES
                and f
                not in (
                    FieldKey.MA50.value,
                    FieldKey.AVG_DOLLAR_VOL_50.value,
                    FieldKey.VOL_RATIO_50.value,
                )
            )

        stage_b_days = min(base_b_days, max(max_preferred + 10, 35))
        stage_c_days = (
            min(max_c_days, max_preferred + 15) if requires_long_tier else None
        )

        return ProfileRequestPlan(
            profile_id=profile_id,
            stage_b_days=stage_b_days,
            stage_c_days=stage_c_days,
            stage_b_features=stage_b_features,
            stage_c_features=frozenset(all_features),
            needs_fundamentals=needs_fundamentals,
            needs_microcap_risk=needs_microcap_risk,
            short_strategy_ids=tuple(short_ids),
            long_strategy_ids=tuple(long_ids),
            fundamental_strategy_ids=tuple(fund_ids),
        )
