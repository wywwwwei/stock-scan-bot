from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from typing import Literal, Optional, Set, Tuple
from zoneinfo import ZoneInfo

import pandas as pd

ET_TZ = ZoneInfo("America/New_York")
UTC_TZ = ZoneInfo("UTC")


def _easter_sunday(year: int) -> date:
    """Anonymous Gregorian algorithm (Meeus/Jones/Butcher) for Easter Sunday."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _observed_fixed_holiday(d: date) -> date:
    """NYSE/Nasdaq weekend observance rule: Saturday -> Friday, Sunday -> Monday."""
    if d.weekday() == 5:  # Saturday
        return d - timedelta(days=1)
    if d.weekday() == 6:  # Sunday
        return d + timedelta(days=1)
    return d


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (n - 1) * 7)


def _last_weekday(year: int, month: int, weekday: int) -> date:
    next_month = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last = next_month - timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - timedelta(days=offset)


@lru_cache(maxsize=64)
def xnas_holidays_for_year(year: int) -> Set[date]:
    """
    计算指定年份 Nasdaq (XNAS) 官方休市日集合。
    """
    holidays: Set[date] = set()

    # 1. New Year's Day (if Jan 1 is Sat, observed Dec 31 of previous year — handled per year)
    nyd = date(year, 1, 1)
    if nyd.weekday() == 6:
        holidays.add(date(year, 1, 2))
    elif nyd.weekday() < 5:
        holidays.add(nyd)

    # Next year's New Year's Day observed on Dec 31 of current year if Jan 1 is Saturday
    next_nyd = date(year + 1, 1, 1)
    if next_nyd.weekday() == 5:
        holidays.add(date(year, 12, 31))

    # 2. Martin Luther King Jr. Day: 3rd Monday in January
    holidays.add(_nth_weekday(year, 1, 0, 3))

    # 3. Presidents' Day: 3rd Monday in February
    holidays.add(_nth_weekday(year, 2, 0, 3))

    # 4. Good Friday: Friday before Easter Sunday
    holidays.add(_easter_sunday(year) - timedelta(days=2))

    # 5. Memorial Day: last Monday in May
    holidays.add(_last_weekday(year, 5, 0))

    # 6. Juneteenth National Independence Day (observed since 2022)
    if year >= 2022:
        holidays.add(_observed_fixed_holiday(date(year, 6, 19)))

    # 7. Independence Day: July 4
    holidays.add(_observed_fixed_holiday(date(year, 7, 4)))

    # 8. Labor Day: 1st Monday in September
    holidays.add(_nth_weekday(year, 9, 0, 1))

    # 9. Thanksgiving Day: 4th Thursday in November
    holidays.add(_nth_weekday(year, 11, 3, 4))

    # 10. Christmas Day: December 25
    holidays.add(_observed_fixed_holiday(date(year, 12, 25)))

    return holidays


@lru_cache(maxsize=64)
def xnas_early_closes_for_year(year: int) -> Set[date]:
    """
    计算指定年份 Nasdaq (XNAS) 提前收盘日（美东 13:00 收盘）：
    - 独立日前一日 (July 3，若为工作日且非休市日)
    - 感恩节次日 (Black Friday)
    - 圣诞前夜 (Dec 24，若为工作日且非休市日)
    """
    holidays = xnas_holidays_for_year(year)
    early: Set[date] = set()

    jul3 = date(year, 7, 3)
    if jul3.weekday() < 5 and jul3 not in holidays:
        early.add(jul3)

    thanksgiving = _nth_weekday(year, 11, 3, 4)
    black_friday = thanksgiving + timedelta(days=1)
    if black_friday.weekday() < 5 and black_friday not in holidays:
        early.add(black_friday)

    dec24 = date(year, 12, 24)
    if dec24.weekday() < 5 and dec24 not in holidays:
        early.add(dec24)

    return early


@dataclass(frozen=True)
class SessionResolution:
    observed_at_et: datetime
    as_of_session: date
    mode: Literal["eod", "intraday"]
    is_trading_day: bool
    is_market_open: bool
    session_close_et: Optional[time]


class CompletedSessionResolver:
    """
    基于 XNAS (Nasdaq) 交易日历与美东时间，确定最近已完成交易日。

    语义保证：
    - 常规交易时段：美东 09:30 ~ 16:00（提前收盘日 09:30 ~ 13:00）；
    - 美东收盘前（如 15:59）或盘前运行时，最近已完成交易日严格为 D-1，绝不使用未收盘的 D 日 bar；
    - 周末与官方节假日自动回退至前一个已完成交易日。
    """

    def __init__(
        self,
        regular_open: time = time(9, 30),
        regular_close: time = time(16, 0),
        early_close: time = time(13, 0),
        settlement_buffer_minutes: int = 0,
    ) -> None:
        self.regular_open = regular_open
        self.regular_close = regular_close
        self.early_close = early_close
        self.settlement_buffer_minutes = settlement_buffer_minutes

    def is_trading_day(self, d: date) -> bool:
        if d.weekday() >= 5:
            return False
        return d not in xnas_holidays_for_year(d.year)

    def close_time_for_day(self, d: date) -> Optional[time]:
        if not self.is_trading_day(d):
            return None
        if d in xnas_early_closes_for_year(d.year):
            return self.early_close
        return self.regular_close

    def previous_trading_day(self, d: date) -> date:
        cur = d - timedelta(days=1)
        while not self.is_trading_day(cur):
            cur -= timedelta(days=1)
        return cur

    def next_trading_day(self, d: date) -> date:
        cur = d + timedelta(days=1)
        while not self.is_trading_day(cur):
            cur += timedelta(days=1)
        return cur

    def expected_trading_sessions(self, start: date, end: date) -> Tuple[date, ...]:
        """返回 [start, end] 闭区间内的全部 XNAS 官方交易日。"""
        if start > end:
            return ()
        out = []
        cur = start
        while cur <= end:
            if self.is_trading_day(cur):
                out.append(cur)
            cur += timedelta(days=1)
        return tuple(out)

    def trading_days_between(self, start: date, end: date) -> int:
        """
        返回严格在 start 之后、截至 end 的 XNAS 交易日数（含 end，若 end 为交易日）。
        若 end < start 返回负数，若 end == start 返回 0。
        """
        if end == start:
            return 0
        if end > start:
            cur = start + timedelta(days=1)
            cnt = 0
            while cur <= end:
                if self.is_trading_day(cur):
                    cnt += 1
                cur += timedelta(days=1)
            return cnt
        return -self.trading_days_between(end, start)

    def resolve(
        self,
        observed_at: Optional[datetime] = None,
        requested_mode: Optional[Literal["eod", "intraday"]] = None,
    ) -> SessionResolution:
        if observed_at is None:
            observed_at = datetime.now(tz=UTC_TZ)
        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=UTC_TZ)

        et_dt = observed_at.astimezone(ET_TZ)
        today_d = et_dt.date()
        is_tday = self.is_trading_day(today_d)
        close_t = self.close_time_for_day(today_d)

        if not is_tday or close_t is None:
            as_of = self.previous_trading_day(today_d)
            mode: Literal["eod", "intraday"] = requested_mode or "eod"
            return SessionResolution(
                observed_at_et=et_dt,
                as_of_session=as_of,
                mode=mode,
                is_trading_day=False,
                is_market_open=False,
                session_close_et=None,
            )

        open_dt = datetime.combine(today_d, self.regular_open, tzinfo=ET_TZ)
        close_dt = datetime.combine(today_d, close_t, tzinfo=ET_TZ) + timedelta(
            minutes=self.settlement_buffer_minutes
        )

        is_open = open_dt <= et_dt < close_dt
        if et_dt < close_dt:
            # 盘前或盘中（含 15:59 ET）：D 日尚未完成，严格使用 D-1
            as_of = self.previous_trading_day(today_d)
            inferred_mode: Literal["eod", "intraday"] = "intraday" if is_open else "eod"
        else:
            # 已过收盘（含缓冲）：D 日为已完成交易日
            as_of = today_d
            inferred_mode = "eod"

        final_mode: Literal["eod", "intraday"] = requested_mode or inferred_mode
        # 若显式要求 intraday 且当前在盘中，日线 setup 仍然严格截至 D-1
        if final_mode == "intraday" and et_dt < close_dt:
            as_of = self.previous_trading_day(today_d)

        return SessionResolution(
            observed_at_et=et_dt,
            as_of_session=as_of,
            mode=final_mode,
            is_trading_day=True,
            is_market_open=is_open,
            session_close_et=close_t,
        )


def normalize_bar_date(ts: object) -> date:
    """将任意时间戳索引（tz-aware 或 naive）标准化为交易日 date。"""
    t = pd.Timestamp(ts)
    if t.tzinfo is not None:
        # Yahoo 日线索引有时是美东午夜，有时是 UTC 午夜，转换到美东若原已是午夜注意不回退一天
        # 若原时区就是 US/Eastern 或 America/New_York，直接取 date
        tz_str = str(t.tzinfo)
        if "New_York" in tz_str or "Eastern" in tz_str or "EDT" in tz_str or "EST" in tz_str:
            return t.date()
        # UTC 00:00:00 表示纯日期索引，直接取 date；其他带小时的 UTC 时间转美东
        if t.hour == 0 and t.minute == 0 and t.second == 0:
            return t.date()
        return t.tz_convert(ET_TZ).date()
    return t.date()


def trim_to_completed_session(
    df: pd.DataFrame,
    as_of_session: date,
) -> Tuple[pd.DataFrame, Optional[date]]:
    """
    剔除所有交易日 > as_of_session 的未完成/未来 K 线，并返回裁剪后的 DataFrame 与最后一条记录的日期。
    """
    if df is None or df.empty:
        return pd.DataFrame(), None

    bar_dates = [normalize_bar_date(idx) for idx in df.index]
    mask = [d <= as_of_session for d in bar_dates]
    trimmed = df.loc[mask].copy()
    if trimmed.empty:
        return pd.DataFrame(), None

    last_date = normalize_bar_date(trimmed.index[-1])
    return trimmed, last_date
