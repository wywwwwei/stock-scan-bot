from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Tuple
import pandas as pd

from scanner.data_contract import (
    AdjustmentMode,
    DataError,
    MarketDataSnapshot,
    ReadOnlyBarView,
)
from scanner.session_calendar import trim_to_completed_session


REQUIRED_OHLCV_COLUMNS: Tuple[str, ...] = ("Open", "High", "Low", "Close", "Volume")


class DataQualityGate:
    """
    所有行情进入 Profile 分流和 Feature/Strategy 之前的强制数据质量门禁 (A01 / A02 / A03 / A13)。

    核心职责：
    1. 校验 adjustment_mode 与 RunManifest 完全一致，拒绝混用 raw / auto_adjusted；
    2. 按 as_of_session 裁剪未完成/未来 K 线（如美东 15:59 的 D 日未收盘柱）；
    3. 校验所有通过股票的最后一根 K 线严格对齐 as_of_session，否则标记为 STALE_SESSION 并拒绝；
    4. 校验必需 OHLCV 字段、非空、非 NaN、价格 > 0、High >= Low、Volume >= 0；
    5. 输出不可变的 MarketDataSnapshot（内含 ReadOnlyBarView）。
    """

    def __init__(
        self,
        required_columns: Sequence[str] = REQUIRED_OHLCV_COLUMNS,
        require_exact_session: bool = True,
    ) -> None:
        self.required_columns = tuple(required_columns)
        self.require_exact_session = require_exact_session

    def validate_single(
        self,
        symbol: str,
        df: Optional[pd.DataFrame],
        as_of_session: date,
        expected_adjustment_mode: AdjustmentMode,
        stage: str = "stage_a",
        interval: str = "1d",
    ) -> Tuple[Optional[ReadOnlyBarView], Optional[DataError]]:
        if df is None or df.empty:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="EMPTY_DATA",
                message="Empty or missing price dataframe",
            )

        # 1. 复权口径一致性校验 (A02)
        actual_adj = df.attrs.get("adjustment_mode")
        if actual_adj is not None and actual_adj != expected_adjustment_mode:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="ADJUSTMENT_MISMATCH",
                message=(
                    f"Expected adjustment_mode={expected_adjustment_mode}, "
                    f"got {actual_adj}"
                ),
            )

        # 2. 必需列检查
        missing_cols = [c for c in self.required_columns if c not in df.columns]
        if missing_cols:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="MISSING_COLUMNS",
                message=f"Missing required columns: {missing_cols}",
            )

        # 3. 裁剪未完成/未来 K 线 (A03)
        trimmed, last_date = trim_to_completed_session(df, as_of_session)
        if trimmed.empty or last_date is None:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NO_COMPLETED_BARS",
                message=f"No bars on or before as_of_session={as_of_session}",
            )

        # 4. 清除 Close 为 NaN 或 <= 0 的历史脏行（但不自动填补）
        clean = trimmed.dropna(subset=["Close"]).copy()
        clean = clean[clean["Close"] > 0]
        if clean.empty:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="INVALID_CLOSE",
                message="All rows had NaN or non-positive Close",
            )

        # 重新检查最后一行日期是否严格对齐 as_of_session (A01)
        clean, clean_last_date = trim_to_completed_session(clean, as_of_session)
        if clean.empty or clean_last_date is None:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NO_COMPLETED_BARS",
                message=f"No valid completed bars <= {as_of_session}",
            )

        if self.require_exact_session and clean_last_date != as_of_session:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="STALE_SESSION",
                message=(
                    f"Last completed bar date {clean_last_date} != "
                    f"as_of_session {as_of_session}"
                ),
            )

        # 5. 校验最新一根 K 线所有关键字段不能为 NaN 或非法值（禁止静默填补）
        last_bar = clean.iloc[-1]
        for col in self.required_columns:
            val = last_bar[col]
            if pd.isna(val):
                return None, DataError(
                    symbol=symbol,
                    stage=stage,
                    code="NAN_LATEST_BAR",
                    message=f"Latest bar has NaN in column {col}",
                )

        if float(last_bar["Open"]) <= 0 or float(last_bar["High"]) <= 0 or float(last_bar["Low"]) <= 0:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NON_POSITIVE_OHLC",
                message="Latest bar has non-positive OHLC price",
            )

        if float(last_bar["High"]) < float(last_bar["Low"]):
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="INVALID_HIGH_LOW",
                message="Latest bar High < Low",
            )

        if float(last_bar["Volume"]) < 0:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NEGATIVE_VOLUME",
                message="Latest bar Volume < 0",
            )

        # 6. 排序索引去重
        if not clean.index.is_monotonic_increasing:
            clean = clean.sort_index()
        if clean.index.duplicated().any():
            clean = clean[~clean.index.duplicated(keep="last")]

        clean.attrs = {
            "provider": df.attrs.get("provider", "yfinance"),
            "adjustment_mode": expected_adjustment_mode,
            "interval": interval,
            "as_of_session": as_of_session,
            "timezone": df.attrs.get("timezone", "America/New_York"),
        }

        view = ReadOnlyBarView(
            clean,
            symbol=symbol,
            as_of_session=as_of_session,
            adjustment_mode=expected_adjustment_mode,
            interval=interval,
        )
        return view, None

    def validate_batch(
        self,
        raw_bars: Mapping[str, pd.DataFrame],
        expected_symbols: Optional[Sequence[str]],
        as_of_session: date,
        expected_adjustment_mode: AdjustmentMode,
        provider: str = "yfinance",
        interval: str = "1d",
        timezone: str = "America/New_York",
        stage: str = "stage_a",
        partial: bool = False,
        upstream_errors: Sequence[DataError] = (),
    ) -> MarketDataSnapshot:
        validated: Dict[str, ReadOnlyBarView] = {}
        errors: List[DataError] = list(upstream_errors)
        stale_symbols: List[str] = []

        symbols_to_check = (
            list(expected_symbols) if expected_symbols is not None else list(raw_bars.keys())
        )

        for sym in symbols_to_check:
            df = raw_bars.get(sym)
            view, err = self.validate_single(
                symbol=sym,
                df=df,
                as_of_session=as_of_session,
                expected_adjustment_mode=expected_adjustment_mode,
                stage=stage,
                interval=interval,
            )
            if err is not None:
                errors.append(err)
                if err.code in ("STALE_SESSION", "NO_COMPLETED_BARS"):
                    stale_symbols.append(sym)
            elif view is not None:
                validated[sym] = view

        return MarketDataSnapshot(
            provider=provider,
            interval=interval,
            as_of_session=as_of_session,
            adjustment_mode=expected_adjustment_mode,
            timezone=timezone,
            partial=partial,
            bars=validated,
            errors=tuple(errors),
            stale_symbols=tuple(stale_symbols),
        )
