from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterator, Literal, Mapping, Optional, Tuple
import numpy as np
import pandas as pd


AdjustmentMode = Literal["raw", "auto_adjusted"]
SnapshotStatus = Literal["complete", "partial", "failed"]


@dataclass(frozen=True)
class DataError:
    """
    结构化数据异常记录，确保故障可解释而非静默跳过。
    """

    symbol: str
    stage: str
    code: str
    message: str
    bar_date: Optional[date] = None
    field: Optional[str] = None


@dataclass(frozen=True)
class StageCoverage:
    """
    单阶段数据覆盖对账：expected == valid + data_failed + budget_unprocessed。
    """

    stage: str
    expected: int
    valid: int
    data_failed: int
    budget_unprocessed: int
    business_rejected: int = 0
    passed: int = 0

    @property
    def reconciled(self) -> bool:
        return self.expected == (self.valid + self.data_failed + self.budget_unprocessed)

    @property
    def coverage_ratio(self) -> float:
        if self.expected <= 0:
            return 1.0
        return self.valid / self.expected

    def resolve_status(
        self,
        min_complete_coverage_ratio: float = 0.98,
        min_valid_coverage_ratio: float = 0.20,
    ) -> SnapshotStatus:
        """
        区分彻底失败、预算/覆盖缺口告警与全市场极少量脏数据清洗：
        - 预期非空但 0 有效，或大样本（expected >= 10）有效覆盖率低于 min_valid_coverage_ratio（默认 20%）-> failed；
        - 任意预算/时限未处理（budget_unprocessed > 0）-> partial；
        - 有效覆盖率低于 min_complete_coverage_ratio（默认 98%）-> partial；
        - 0 预算未处理且覆盖率达标（仅极少量退市/停牌坏数据被质量门禁剔除）-> complete（仍完整记录 data_failed 供对账）。
        """
        if self.expected > 0 and self.valid == 0:
            return "failed"
        if self.expected >= 10 and self.coverage_ratio < min_valid_coverage_ratio:
            return "failed"
        if self.budget_unprocessed > 0:
            return "partial"
        if self.expected > 0 and self.coverage_ratio < min_complete_coverage_ratio:
            return "partial"
        return "complete"

    @property
    def status(self) -> SnapshotStatus:
        return self.resolve_status()


class ReadOnlyBarView:
    """
    不可变行情视图，用于向策略层传递只读 K 线数据。
    禁止策略就地修改共享 DataFrame 或底层 NumPy 缓冲区。
    """

    __slots__ = ("_df", "_symbol", "_as_of_session", "_adjustment_mode", "_interval")

    def __init__(
        self,
        df: pd.DataFrame,
        symbol: str = "",
        as_of_session: Optional[date] = None,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        interval: str = "1d",
    ) -> None:
        copied = df.copy(deep=True)
        # 将底层数值数组设为只读，防止通过 .values / .to_numpy() 修改
        for col in copied.columns:
            arr = copied[col].to_numpy(copy=False)
            if isinstance(arr, np.ndarray) and arr.flags.writeable:
                try:
                    arr.setflags(write=False)
                except ValueError:
                    pass
        object.__setattr__(self, "_df", copied)
        object.__setattr__(self, "_symbol", symbol)
        object.__setattr__(self, "_as_of_session", as_of_session)
        object.__setattr__(self, "_adjustment_mode", adjustment_mode)
        object.__setattr__(self, "_interval", interval)

    def __setattr__(self, name: str, value: Any) -> None:
        raise TypeError("ReadOnlyBarView is immutable and cannot be modified")

    def __setitem__(self, key: Any, value: Any) -> None:
        raise TypeError("ReadOnlyBarView is immutable; cannot assign columns or values")

    def __delitem__(self, key: Any) -> None:
        raise TypeError("ReadOnlyBarView is immutable; cannot delete columns")

    def __len__(self) -> int:
        return len(self._df)

    @property
    def empty(self) -> bool:
        return self._df.empty

    @property
    def columns(self) -> Tuple[str, ...]:
        return tuple(str(c) for c in self._df.columns)

    @property
    def index(self) -> pd.Index:
        return self._df.index

    @property
    def symbol(self) -> str:
        return self._symbol

    @property
    def as_of_session(self) -> Optional[date]:
        return self._as_of_session

    @property
    def adjustment_mode(self) -> AdjustmentMode:
        return self._adjustment_mode

    @property
    def interval(self) -> str:
        return self._interval

    def __contains__(self, col: object) -> bool:
        return col in self._df.columns

    def __getitem__(self, key: Any) -> Any:
        result = self._df[key]
        if isinstance(result, pd.DataFrame):
            return ReadOnlyBarView(
                result,
                symbol=self._symbol,
                as_of_session=self._as_of_session,
                adjustment_mode=self._adjustment_mode,
                interval=self._interval,
            )
        # 返回只读 Series（底层 array 已设为 write=False）
        arr = result.to_numpy(copy=True)
        arr.setflags(write=False)
        return pd.Series(arr, index=result.index, name=result.name, copy=False)

    def to_numpy(self, col: str, dtype: Any = float) -> np.ndarray:
        arr = self._df[col].to_numpy(dtype=dtype, copy=True)
        arr.setflags(write=False)
        return arr

    def tail(self, n: int) -> "ReadOnlyBarView":
        return ReadOnlyBarView(
            self._df.tail(n),
            symbol=self._symbol,
            as_of_session=self._as_of_session,
            adjustment_mode=self._adjustment_mode,
            interval=self._interval,
        )

    def slice_rows(self, start: Optional[int], stop: Optional[int]) -> "ReadOnlyBarView":
        return ReadOnlyBarView(
            self._df.iloc[start:stop],
            symbol=self._symbol,
            as_of_session=self._as_of_session,
            adjustment_mode=self._adjustment_mode,
            interval=self._interval,
        )

    def row(self, idx: int) -> Mapping[str, Any]:
        """返回指定行（支持负索引）的只读字典副本。"""
        row_series = self._df.iloc[idx]
        return dict(row_series.items())

    def last_row(self) -> Mapping[str, Any]:
        return self.row(-1)

    def session_dates(self) -> Tuple[date, ...]:
        dates = []
        for ts in self._df.index:
            if hasattr(ts, "date"):
                dates.append(ts.date())
            else:
                dates.append(pd.Timestamp(ts).date())
        return tuple(dates)

    def to_dataframe_copy(self) -> pd.DataFrame:
        """显式深拷贝为独立可写 DataFrame（绝不影响共享视图）。"""
        return self._df.copy(deep=True)

    def __iter__(self) -> Iterator[str]:
        return iter(self.columns)


@dataclass(frozen=True)
class MarketDataSnapshot:
    """
    经过 DataQualityGate 校验的标准化行情快照。
    所有通过校验的标的共享同一个 as_of_session 与 adjustment_mode。
    """

    provider: str
    interval: str
    as_of_session: date
    adjustment_mode: AdjustmentMode
    timezone: str
    partial: bool
    bars: Mapping[str, ReadOnlyBarView] = field(default_factory=dict)
    errors: Tuple[DataError, ...] = field(default_factory=tuple)
    stale_symbols: Tuple[str, ...] = field(default_factory=tuple)
    status: SnapshotStatus = "complete"
    coverage: Optional[StageCoverage] = None
