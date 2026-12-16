from datetime import date
from typing import Dict, List, Optional, Tuple
import pandas as pd

from scanner.data_contract import AdjustmentMode, DataError, MarketDataSnapshot
from scanner.data_quality import DataQualityGate
from scanner.datasource import YahooFinanceDataSource
from scanner.fields import FieldKey
from scanner.session_calendar import CompletedSessionResolver
from utils.request_stat import RequestStats


class YahooBatchPrefilterDataSource:
    """
    Common Stage A 5日已完成日线批量抓取器：
    - 与主数据源共用完全一致的 adjustment_mode；
    - 通过 DataQualityGate 强制对齐到同一个 as_of_session（禁止盘中未完成日线）；
    - 保留完整 5d 校验快照供 RunDataContext 与 UniverseClassifier 复用，不再用后即弃。
    """

    def __init__(
        self,
        batch_size: int = 80,
        timeout_sec: float = 20.0,
        sleep_sec: float = 0.0,
        adjustment_mode: AdjustmentMode = "auto_adjusted",
        datasource: Optional[YahooFinanceDataSource] = None,
    ) -> None:
        self.batch_size = batch_size
        self.timeout_sec = timeout_sec
        self.sleep_sec = sleep_sec
        self.adjustment_mode: AdjustmentMode = adjustment_mode
        self._datasource = datasource or YahooFinanceDataSource(
            max_calls_per_sec=4,
            adjustment_mode=adjustment_mode,
        )
        self.stats: RequestStats = self._datasource.stats

    def fetch_stage_a_snapshot(
        self,
        symbols: List[str],
        as_of_session: Optional[date] = None,
        quality_gate: Optional[DataQualityGate] = None,
        run_deadline: Optional[float] = None,
    ) -> MarketDataSnapshot:
        """
        拉取全市场最近 5 日行情，经过 DataQualityGate 校验并输出不可变 MarketDataSnapshot。
        对单批内遗漏的标的在预算内补取，未补回则显式纳入覆盖缺口。
        """
        if as_of_session is None:
            as_of_session = CompletedSessionResolver().resolve().as_of_session

        gate = quality_gate or DataQualityGate()
        print(
            f"[INFO] Common Stage A (5d, adj={self.adjustment_mode}, as_of={as_of_session}): "
            f"{len(symbols)} symbols (batch_size={self.batch_size})"
        )

        raw_dfs, req_errors, partial = self._datasource.fetch_histories_governed(
            symbols,
            days=5,
            batch_size=self.batch_size,
            timeout_sec=self.timeout_sec,
            stage="stage_a_5d",
            allow_fallback=True,
            run_deadline=run_deadline,
        )

        return gate.validate_batch(
            raw_bars=raw_dfs,
            expected_symbols=symbols,
            as_of_session=as_of_session,
            expected_adjustment_mode=self.adjustment_mode,
            provider=self._datasource.provider_name,
            interval="1d",
            stage="stage_a_5d",
            partial=partial,
            upstream_errors=req_errors,
        )

    def fetch_last_completed_bars(
        self,
        symbols: List[str],
        as_of_session: Optional[date] = None,
    ) -> Dict[str, pd.Series]:
        """向后兼容封装：返回按 as_of_session 校验对齐的最新已完成交易日 Bar。"""
        snapshot = self.fetch_stage_a_snapshot(symbols, as_of_session=as_of_session)
        results: Dict[str, pd.Series] = {}
        for sym, view in snapshot.bars.items():
            last = view.last_row()
            results[sym] = pd.Series(
                {
                    FieldKey.CLOSE.value: float(last["Close"]),
                    FieldKey.VOLUME.value: float(last["Volume"]),
                }
            )
        return results
