from datetime import date
import threading
from typing import Dict, List, Mapping, Optional, Tuple

from scanner.data_contract import AdjustmentMode, DataError, ReadOnlyBarView
from scanner.models.profile import ProfileId
from scanner.models.setup import EventSnapshot, FundamentalSnapshot, MicrocapRiskSnapshot


RequestKey = Tuple[str, str, int, str, str, date]
# (profile_id_or_common, symbol, days, interval, adjustment_mode, as_of_session)


class RunDataContext:
    """
    单次 Workflow Run 内的无持久化共享数据上下文：
    - 严禁跨 Workflow Run 写文件持久化；
    - 按 (profile_id, symbol, period_days, interval, adjustment_mode, as_of_session) 去重；
    - 同一 Profile 内长周期视图（如 260d）覆盖/复用于短周期（如 60d）查询；
    - 禁止跨 Profile 复用不兼容的特征与风险数据；
    - 对外仅暴露 ReadOnlyBarView，防止策略修改共享行情。
    """

    def __init__(
        self,
        as_of_session: date,
        adjustment_mode: AdjustmentMode,
        interval: str = "1d",
    ) -> None:
        self.as_of_session = as_of_session
        self.adjustment_mode = adjustment_mode
        self.interval = interval
        self._lock = threading.Lock()

        self.universe_metadata: Dict[str, Dict[str, str]] = {}
        self.last_completed_bars: Dict[str, ReadOnlyBarView] = {}

        # profile_id -> symbol -> (days, ReadOnlyBarView)
        self._histories: Dict[str, Dict[str, Tuple[int, ReadOnlyBarView]]] = {}
        # 已见请求 key 集合（用于统计单轮复用与去重）
        self._seen_keys: set[RequestKey] = set()
        # profile_id -> dataset -> reuse_count
        self._reuse_counts: Dict[str, Dict[str, int]] = {}

        self.fundamentals: Dict[str, FundamentalSnapshot] = {}
        self.events: Dict[str, EventSnapshot] = {}
        self.microcap_risk: Dict[str, MicrocapRiskSnapshot] = {}
        self.request_failures: List[DataError] = []

    def _record_reuse(self, profile_id: str, dataset: str) -> None:
        prof_map = self._reuse_counts.setdefault(profile_id, {})
        prof_map[dataset] = prof_map.get(dataset, 0) + 1

    def put_stage_a_bars(self, bars: Mapping[str, ReadOnlyBarView]) -> None:
        with self._lock:
            for sym, view in bars.items():
                self.last_completed_bars[sym] = view
                key: RequestKey = (
                    "common",
                    sym,
                    5,
                    self.interval,
                    self.adjustment_mode,
                    self.as_of_session,
                )
                self._seen_keys.add(key)

    def get_stage_a_bar(self, symbol: str) -> Optional[ReadOnlyBarView]:
        with self._lock:
            view = self.last_completed_bars.get(symbol)
            if view is not None:
                self._record_reuse("common", "stage_a_5d")
            return view

    def put_history(
        self,
        profile_id: ProfileId,
        symbol: str,
        days: int,
        view: ReadOnlyBarView,
    ) -> None:
        with self._lock:
            prof_hist = self._histories.setdefault(profile_id, {})
            existing = prof_hist.get(symbol)
            # 保留同一 Profile 内历史更长的视图（例如 260d 覆盖 60d）
            if existing is None or len(view) >= len(existing[1]) or days >= existing[0]:
                prof_hist[symbol] = (days, view)
            key: RequestKey = (
                profile_id,
                symbol,
                days,
                self.interval,
                self.adjustment_mode,
                self.as_of_session,
            )
            self._seen_keys.add(key)

    def get_history(
        self,
        profile_id: ProfileId,
        symbol: str,
        min_days: int,
    ) -> Optional[ReadOnlyBarView]:
        """
        在同一 Profile 内查找满足至少 min_days 的已有历史视图，实现单轮复用，绝不跨 Profile 串用。
        """
        with self._lock:
            prof_hist = self._histories.get(profile_id, {})
            entry = prof_hist.get(symbol)
            if entry is not None:
                stored_days, view = entry
                if stored_days >= min_days or len(view) >= min_days:
                    self._record_reuse(profile_id, f"history_{min_days}d")
                    return view
            return None

    def symbols_needing_history(
        self,
        profile_id: ProfileId,
        symbols: List[str],
        days: int,
    ) -> List[str]:
        """返回在当前 Profile 下尚未具备 >= days 历史的股票列表（实现同轮去重）。"""
        missing: List[str] = []
        with self._lock:
            prof_hist = self._histories.get(profile_id, {})
            for sym in symbols:
                entry = prof_hist.get(sym)
                if entry is not None and (entry[0] >= days or len(entry[1]) >= days):
                    self._record_reuse(profile_id, f"history_{days}d")
                else:
                    missing.append(sym)
        return missing

    def put_fundamental(self, snapshot: FundamentalSnapshot) -> None:
        with self._lock:
            self.fundamentals[snapshot.symbol] = snapshot

    def get_fundamental(
        self,
        symbol: str,
        profile_id: str = "standard-equity",
    ) -> Optional[FundamentalSnapshot]:
        with self._lock:
            snap = self.fundamentals.get(symbol)
            if snap is not None:
                self._record_reuse(profile_id, "fundamentals")
            return snap

    def put_event(self, snapshot: EventSnapshot) -> None:
        with self._lock:
            self.events[snapshot.symbol] = snapshot

    def get_event(
        self,
        symbol: str,
        profile_id: str = "standard-equity",
    ) -> Optional[EventSnapshot]:
        with self._lock:
            snap = self.events.get(symbol)
            if snap is not None:
                self._record_reuse(profile_id, "events")
            return snap

    def put_microcap_risk(self, snapshot: MicrocapRiskSnapshot) -> None:
        with self._lock:
            self.microcap_risk[snapshot.symbol] = snapshot

    def get_microcap_risk(
        self,
        symbol: str,
        profile_id: str = "microcap-experimental",
    ) -> Optional[MicrocapRiskSnapshot]:
        with self._lock:
            snap = self.microcap_risk.get(symbol)
            if snap is not None:
                self._record_reuse(profile_id, "microcap_risk")
            return snap

    def record_errors(self, errors: List[DataError]) -> None:
        with self._lock:
            self.request_failures.extend(errors)

    def reuse_summary(self) -> Dict[str, Dict[str, int]]:
        with self._lock:
            return {p: dict(d) for p, d in self._reuse_counts.items()}
