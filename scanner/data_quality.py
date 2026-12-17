from datetime import date
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple
import numpy as np
import pandas as pd

from scanner.data_contract import (
    AdjustmentMode,
    DataError,
    MarketDataSnapshot,
    ReadOnlyBarView,
    SnapshotStatus,
    StageCoverage,
)
from scanner.session_calendar import (
    CompletedSessionResolver,
    normalize_bar_date,
    trim_to_completed_session,
)


REQUIRED_OHLCV_COLUMNS: Tuple[str, ...] = ("Open", "High", "Low", "Close", "Volume")
BUDGET_OR_DEADLINE_ERROR_CODES: frozenset[str] = frozenset(
    {
        "BATCH_BUDGET_EXHAUSTED",
        "FALLBACK_BUDGET_EXHAUSTED",
        "STAGE_DEADLINE_EXCEEDED",
        "RUN_DEADLINE_EXCEEDED",
    }
)


def summarize_data_errors(
    errors: Sequence[DataError],
    sample_limit: int = 5,
) -> Tuple[Dict[str, int], str]:
    """
    汇总 DataError 错误码分布与样本明细，便于日志与 Run Summary 一眼定位数据源质量问题。
    """
    counts: Dict[str, int] = {}
    samples: Dict[str, List[str]] = {}
    for err in errors:
        code = err.code or "UNKNOWN"
        counts[code] = counts.get(code, 0) + 1
        bucket = samples.setdefault(code, [])
        if len(bucket) < sample_limit and err.symbol not in bucket:
            bucket.append(err.symbol)
    parts = [
        f"{code}={cnt}(样本:{','.join(samples.get(code, []))})"
        for code, cnt in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
    ]
    return counts, " | ".join(parts)


class DataQualityGate:
    """
    所有行情进入 Profile 分流和 Feature/Strategy 之前的强制数据质量门禁。

    核心职责：
    1. 校验 adjustment_mode 与 RunManifest 完全一致，拒绝混用 raw / auto_adjusted；
    2. 按 as_of_session 裁剪未完成/未来 K 线（如美东 15:59 的 D 日未收盘柱）；
    3. 逐根校验被消费窗口内的全部 OHLCV：有限值、正价格、Low <= min(Open, Close) <= max(Open, Close) <= High、
       非负成交量、交易日唯一且有序，不插值、不静默跳过坏行；
    4. 按 XNAS 交易日历检查内部交易日缺口（排除正常周末/节假日及已声明停牌日）；
    5. 聚合时精确对账 expected == valid + data_failed + budget_unprocessed，明确区分 complete / partial / failed。
    """

    def __init__(
        self,
        required_columns: Sequence[str] = REQUIRED_OHLCV_COLUMNS,
        require_exact_session: bool = True,
        check_session_gaps: bool = True,
        min_complete_coverage_ratio: float = 0.98,
        min_valid_coverage_ratio: float = 0.20,
    ) -> None:
        self.required_columns = tuple(required_columns)
        self.require_exact_session = require_exact_session
        self.check_session_gaps = check_session_gaps
        self.min_complete_coverage_ratio = min_complete_coverage_ratio
        self.min_valid_coverage_ratio = min_valid_coverage_ratio
        self._calendar = CompletedSessionResolver()

    def validate_single(
        self,
        symbol: str,
        df: Optional[pd.DataFrame],
        as_of_session: date,
        expected_adjustment_mode: AdjustmentMode,
        stage: str = "stage_a",
        interval: str = "1d",
        known_halted_dates: Optional[Set[date]] = None,
    ) -> Tuple[Optional[ReadOnlyBarView], Optional[DataError]]:
        if df is None or df.empty:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="EMPTY_DATA",
                message="Empty or missing price dataframe",
            )

        # 1. 复权口径一致性校验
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
                field="adjustment_mode",
            )

        # 2. 必需列检查
        missing_cols = [c for c in self.required_columns if c not in df.columns]
        if missing_cols:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="MISSING_COLUMNS",
                message=f"Missing required columns: {missing_cols}",
                field=",".join(missing_cols),
            )

        # 3. 裁剪未完成/未来 K 线
        trimmed, _ = trim_to_completed_session(df, as_of_session)
        if trimmed.empty:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NO_COMPLETED_BARS",
                message=f"No bars on or before as_of_session={as_of_session}",
            )

        # 4. 交易日唯一性与顺序校验：相同日期若值冲突立即拒绝，完全重复行再去重
        work = trimmed.copy()
        bar_dates = [normalize_bar_date(idx) for idx in work.index]
        seen_by_date: Dict[date, int] = {}
        keep_positions: List[int] = []
        for pos, d in enumerate(bar_dates):
            if d in seen_by_date:
                prev_pos = seen_by_date[d]
                prev_vals = work.iloc[prev_pos][list(self.required_columns)]
                curr_vals = work.iloc[pos][list(self.required_columns)]
                same = True
                for col in self.required_columns:
                    v1, v2 = prev_vals[col], curr_vals[col]
                    if pd.isna(v1) and pd.isna(v2):
                        continue
                    if pd.isna(v1) or pd.isna(v2) or float(v1) != float(v2):
                        same = False
                        break
                if not same:
                    return None, DataError(
                        symbol=symbol,
                        stage=stage,
                        code="DUPLICATE_SESSION_CONFLICT",
                        message=f"Conflicting duplicate rows on session {d}",
                        bar_date=d,
                    )
                continue
            seen_by_date[d] = pos
            keep_positions.append(pos)

        if len(keep_positions) != len(work):
            work = work.iloc[keep_positions].copy()
            bar_dates = [bar_dates[p] for p in keep_positions]

        # 按标准化交易日升序排列
        order = sorted(range(len(bar_dates)), key=lambda i: bar_dates[i])
        if order != list(range(len(bar_dates))):
            work = work.iloc[order].copy()
            bar_dates = [bar_dates[i] for i in order]

        # 5. 逐根校验被消费的全部 OHLCV 字段（禁止静默丢弃损坏的历史行）
        try:
            opens = work["Open"].to_numpy(dtype=float)
            highs = work["High"].to_numpy(dtype=float)
            lows = work["Low"].to_numpy(dtype=float)
            closes = work["Close"].to_numpy(dtype=float)
            vols = work["Volume"].to_numpy(dtype=float)
        except Exception as exc:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NON_NUMERIC_OHLCV",
                message=f"Failed to convert OHLCV to float: {exc}",
            )

        for col_name, arr in (
            ("Open", opens),
            ("High", highs),
            ("Low", lows),
            ("Close", closes),
            ("Volume", vols),
        ):
            bad_mask = ~np.isfinite(arr)
            if bad_mask.any():
                bad_idx = int(np.argmax(bad_mask))
                bad_date = bar_dates[bad_idx]
                is_latest = bad_idx == len(bar_dates) - 1
                code = "NAN_LATEST_BAR" if (is_latest and np.isnan(arr[bad_idx])) else "NON_FINITE_OHLCV"
                return None, DataError(
                    symbol=symbol,
                    stage=stage,
                    code=code,
                    message=f"Non-finite value in {col_name} on {bad_date}",
                    bar_date=bad_date,
                    field=col_name,
                )

        for col_name, arr in (("Open", opens), ("High", highs), ("Low", lows), ("Close", closes)):
            non_pos = arr <= 0.0
            if non_pos.any():
                bad_idx = int(np.argmax(non_pos))
                bad_date = bar_dates[bad_idx]
                return None, DataError(
                    symbol=symbol,
                    stage=stage,
                    code="NON_POSITIVE_OHLC",
                    message=f"Non-positive {col_name}={arr[bad_idx]} on {bad_date}",
                    bar_date=bad_date,
                    field=col_name,
                )

        neg_vol = vols < 0.0
        if neg_vol.any():
            bad_idx = int(np.argmax(neg_vol))
            bad_date = bar_dates[bad_idx]
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="NEGATIVE_VOLUME",
                message=f"Negative Volume={vols[bad_idx]} on {bad_date}",
                bar_date=bad_date,
                field="Volume",
            )

        min_oc = np.minimum(opens, closes)
        max_oc = np.maximum(opens, closes)
        # 容忍 1e-8 浮点舍入误差（如复权乘法后的极小精度偏差）
        eps = 1e-8
        bad_envelope = (lows > min_oc + eps) | (highs < max_oc - eps) | (highs < lows - eps)
        if bad_envelope.any():
            bad_idx = int(np.argmax(bad_envelope))
            bad_date = bar_dates[bad_idx]
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="INVALID_OHLC_ENVELOPE",
                message=(
                    f"OHLC envelope violation on {bad_date}: "
                    f"O={opens[bad_idx]}, H={highs[bad_idx]}, L={lows[bad_idx]}, C={closes[bad_idx]}"
                ),
                bar_date=bad_date,
                field="OHLC",
            )

        # 6. 校验最后交易日是否严格对齐 as_of_session
        clean_last_date = bar_dates[-1]
        if self.require_exact_session and clean_last_date != as_of_session:
            return None, DataError(
                symbol=symbol,
                stage=stage,
                code="STALE_SESSION",
                message=(
                    f"Last completed bar date {clean_last_date} != "
                    f"as_of_session {as_of_session}"
                ),
                bar_date=clean_last_date,
            )

        # 7. 按 XNAS 交易日历校验窗口内部缺口（排除正常休市日与显式标记停牌日）
        if self.check_session_gaps and len(bar_dates) >= 2:
            halted: Set[date] = set(known_halted_dates or ())
            attr_halted = df.attrs.get("halted_dates")
            if attr_halted:
                for hd in attr_halted:
                    halted.add(normalize_bar_date(hd))
            expected_sessions = self._calendar.expected_trading_sessions(bar_dates[0], bar_dates[-1])
            present_set = set(bar_dates)
            missing_sessions = [
                d for d in expected_sessions if d not in present_set and d not in halted
            ]
            if missing_sessions:
                first_missing = missing_sessions[0]
                return None, DataError(
                    symbol=symbol,
                    stage=stage,
                    code="INTERNAL_SESSION_GAP",
                    message=(
                        f"Missing {len(missing_sessions)} expected trading session(s) "
                        f"inside [{bar_dates[0]}, {bar_dates[-1]}], first missing={first_missing}"
                    ),
                    bar_date=first_missing,
                )

        work.attrs = {
            "provider": df.attrs.get("provider", "yfinance"),
            "adjustment_mode": expected_adjustment_mode,
            "interval": interval,
            "as_of_session": as_of_session,
            "timezone": df.attrs.get("timezone", "America/New_York"),
        }

        view = ReadOnlyBarView(
            work,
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
        halted_dates_by_symbol: Optional[Mapping[str, Sequence[date]]] = None,
    ) -> MarketDataSnapshot:
        validated: Dict[str, ReadOnlyBarView] = {}
        errors: List[DataError] = list(upstream_errors)
        stale_symbols: List[str] = []

        upstream_by_sym: Dict[str, List[DataError]] = {}
        for err in upstream_errors:
            upstream_by_sym.setdefault(err.symbol, []).append(err)

        symbols_to_check = (
            list(dict.fromkeys(expected_symbols))
            if expected_symbols is not None
            else list(dict.fromkeys(raw_bars.keys()))
        )

        budget_unprocessed_count = 0
        data_failed_count = 0

        for sym in symbols_to_check:
            df = raw_bars.get(sym)
            if df is None and sym in upstream_by_sym:
                # 已有上游错误时，直接归类预算未处理 vs 数据失败，避免重复产生 EMPTY_DATA 噪音
                sym_errs = upstream_by_sym[sym]
                if any(e.code in BUDGET_OR_DEADLINE_ERROR_CODES for e in sym_errs):
                    budget_unprocessed_count += 1
                else:
                    data_failed_count += 1
                continue

            view, err = self.validate_single(
                symbol=sym,
                df=df,
                as_of_session=as_of_session,
                expected_adjustment_mode=expected_adjustment_mode,
                stage=stage,
                interval=interval,
                known_halted_dates=(
                    halted_dates_by_symbol.get(sym) if halted_dates_by_symbol else None
                ),
            )
            if err is not None:
                errors.append(err)
                data_failed_count += 1
                if err.code in ("STALE_SESSION", "NO_COMPLETED_BARS"):
                    stale_symbols.append(sym)
            elif view is not None:
                validated[sym] = view

        expected_count = len(symbols_to_check)
        valid_count = len(validated)
        coverage = StageCoverage(
            stage=stage,
            expected=expected_count,
            valid=valid_count,
            data_failed=data_failed_count,
            budget_unprocessed=budget_unprocessed_count,
        )

        coverage_status = coverage.resolve_status(
            min_complete_coverage_ratio=self.min_complete_coverage_ratio,
            min_valid_coverage_ratio=self.min_valid_coverage_ratio,
        )
        if coverage_status == "failed":
            status: SnapshotStatus = "failed"
            effective_partial = True
        elif partial or coverage_status == "partial":
            status = "partial"
            effective_partial = True
        else:
            status = "complete"
            effective_partial = False

        return MarketDataSnapshot(
            provider=provider,
            interval=interval,
            as_of_session=as_of_session,
            adjustment_mode=expected_adjustment_mode,
            timezone=timezone,
            partial=effective_partial,
            bars=validated,
            errors=tuple(errors),
            stale_symbols=tuple(stale_symbols),
            status=status,
            coverage=coverage,
        )
