from typing import Callable, Dict, Iterable, List
import pandas as pd
import numpy as np

from scanner.fields import FieldKey

# ========= Indicator 数据结构 =========


class Indicator:
    """
    指标族（Indicator Family）

    一次计算可能生成多个 DataFrame 列
    """

    def __init__(
        self,
        name: str,
        output_columns: Iterable[FieldKey],
        func: Callable[[pd.DataFrame], pd.DataFrame],
    ):
        self.name = name
        self.output_columns = list(output_columns)
        self.func = func


# 全局指标注册表
INDICATORS: Dict[str, Indicator] = {}


def register_indicator(
    name: str,
    output_columns: Iterable[FieldKey],
) -> Callable[[Callable[[pd.DataFrame], pd.DataFrame]], Callable]:
    """
    注册一个指标族
    """

    def wrapper(func: Callable[[pd.DataFrame], pd.DataFrame]):
        if name in INDICATORS:
            raise RuntimeError(f"重复注册指标: {name}")

        INDICATORS[name] = Indicator(
            name=name,
            output_columns=output_columns,
            func=func,
        )
        return func

    return wrapper


# ========= 纯计算辅助函数 =========


def compute_wilder_rsi(close: pd.Series, period: int = 14) -> pd.Series:
    """
    计算 Wilder's RSI（修复 B06 / M04 边界缺陷）：
    - avg_gain > 0 且 avg_loss == 0 -> 100.0
    - avg_gain == 0 且 avg_loss > 0 -> 0.0
    - avg_gain == 0 且 avg_loss == 0 -> 50.0
    - 原始价格为 NaN 或首根无法求差分的点保持 NaN，绝不盲目 fillna(50.0)。
    """
    if close is None or close.empty:
        return pd.Series(dtype=float)

    close_f = close.astype(float)
    delta = close_f.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)

    # Wilder 平滑 (alpha = 1/period)，min_periods=1 保留初始 NaN（第 0 根 delta 为 NaN）
    avg_gain = gain.ewm(alpha=1.0 / period, adjust=False, min_periods=1).mean()
    avg_loss = loss.ewm(alpha=1.0 / period, adjust=False, min_periods=1).mean()

    rsi = pd.Series(np.nan, index=close_f.index, dtype=float)

    valid_mask = close_f.notna() & delta.notna() & avg_gain.notna() & avg_loss.notna()
    both_pos = valid_mask & (avg_gain > 0.0) & (avg_loss > 0.0)
    only_gain = valid_mask & (avg_gain > 0.0) & (avg_loss == 0.0)
    only_loss = valid_mask & (avg_gain == 0.0) & (avg_loss > 0.0)
    flat = valid_mask & (avg_gain == 0.0) & (avg_loss == 0.0)

    rs = avg_gain.loc[both_pos] / avg_loss.loc[both_pos]
    rsi.loc[both_pos] = 100.0 - (100.0 / (1.0 + rs))
    rsi.loc[only_gain] = 100.0
    rsi.loc[only_loss] = 0.0
    rsi.loc[flat] = 50.0

    # 原始 Close 为 NaN 的位置明确为 NaN
    rsi.loc[close_f.isna()] = np.nan
    return rsi


def compute_true_range(df: pd.DataFrame) -> pd.Series:
    close = df[FieldKey.CLOSE.value].astype(float)
    high = df[FieldKey.HIGH.value].astype(float)
    low = df[FieldKey.LOW.value].astype(float)
    prev_close = close.shift(1)
    tr1 = high - low
    tr2 = (high - prev_close).abs()
    tr3 = (low - prev_close).abs()
    return pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)


# ========= 指标计算 =========


@register_indicator(
    name="DollarVolume",
    output_columns=[FieldKey.DOLLAR_VOLUME],
)
def calc_dollar_volume(df: pd.DataFrame) -> pd.DataFrame:
    if (
        FieldKey.CLOSE.value not in df.columns
        or FieldKey.VOLUME.value not in df.columns
    ):
        raise RuntimeError("计算 DollarVolume 需要字段 Close 和 Volume")

    df[FieldKey.DOLLAR_VOLUME.value] = (
        df[FieldKey.CLOSE.value].astype(float) * df[FieldKey.VOLUME.value].astype(float)
    )
    return df


@register_indicator(
    name="MA5",
    output_columns=[FieldKey.MA5],
)
def calc_ma5(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MA5 需要字段 Close")
    df[FieldKey.MA5.value] = df[FieldKey.CLOSE.value].astype(float).rolling(5).mean()
    return df


@register_indicator(
    name="MA10",
    output_columns=[FieldKey.MA10],
)
def calc_ma10(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MA10 需要字段 Close")
    df[FieldKey.MA10.value] = df[FieldKey.CLOSE.value].astype(float).rolling(10).mean()
    return df


@register_indicator(
    name="MA20",
    output_columns=[FieldKey.MA20],
)
def calc_ma20(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MA20 需要字段 Close")
    df[FieldKey.MA20.value] = df[FieldKey.CLOSE.value].astype(float).rolling(20).mean()
    return df


@register_indicator(
    name="MA50",
    output_columns=[FieldKey.MA50],
)
def calc_ma50(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MA50 需要字段 Close")
    df[FieldKey.MA50.value] = df[FieldKey.CLOSE.value].astype(float).rolling(50).mean()
    return df


@register_indicator(
    name="MA200",
    output_columns=[FieldKey.MA200],
)
def calc_ma200(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MA200 需要字段 Close")
    df[FieldKey.MA200.value] = df[FieldKey.CLOSE.value].astype(float).rolling(200).mean()
    return df


@register_indicator(
    name="ATR",
    output_columns=[FieldKey.ATR14, FieldKey.ATR20],
)
def calc_atr(df: pd.DataFrame) -> pd.DataFrame:
    for req in [FieldKey.CLOSE, FieldKey.HIGH, FieldKey.LOW]:
        if req.value not in df.columns:
            raise RuntimeError(f"计算 ATR 需要字段 {req.value}")

    tr = compute_true_range(df)
    df[FieldKey.ATR14.value] = tr.ewm(alpha=1.0 / 14.0, adjust=False, min_periods=14).mean()
    df[FieldKey.ATR20.value] = tr.rolling(20).mean()
    return df


@register_indicator(
    name="MACD",
    output_columns=[
        FieldKey.MACD_DIF,
        FieldKey.MACD_DEA,
        FieldKey.MACD_HISTOGRAM,
    ],
)
def calc_macd(df: pd.DataFrame) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 MACD 需要字段 Close")

    close = df[FieldKey.CLOSE.value].astype(float)
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()

    df[FieldKey.MACD_DIF.value] = ema12 - ema26
    df[FieldKey.MACD_DEA.value] = (
        df[FieldKey.MACD_DIF.value].ewm(span=9, adjust=False).mean()
    )
    df[FieldKey.MACD_HISTOGRAM.value] = (
        df[FieldKey.MACD_DIF.value] - df[FieldKey.MACD_DEA.value]
    )
    return df


@register_indicator(
    name="Squeeze",
    output_columns=[
        FieldKey.BB_UPPER,
        FieldKey.BB_LOWER,
        FieldKey.KC_UPPER,
        FieldKey.KC_LOWER,
        FieldKey.SQUEEZE_ON,
        FieldKey.SQUEEZE_MOMENTUM,
        FieldKey.SQUEEZE_MOMENTUM_SLOPE,
    ],
)
def calc_squeeze(df: pd.DataFrame) -> pd.DataFrame:
    """
    TTM 波动率挤压指标 (Bollinger Bands vs Keltner Channels) + 动量方向与加速度 (Section 3.2)。
    """
    for req in [FieldKey.CLOSE, FieldKey.HIGH, FieldKey.LOW]:
        if req.value not in df.columns:
            raise RuntimeError(f"计算 Squeeze 需要字段 {req.value}")

    close = df[FieldKey.CLOSE.value].astype(float)
    high = df[FieldKey.HIGH.value].astype(float)
    low = df[FieldKey.LOW.value].astype(float)

    tr = compute_true_range(df)
    atr20 = tr.rolling(20).mean()

    # 布林带 (20, 2.0)
    sma20 = close.rolling(20).mean()
    std20 = close.rolling(20).std()
    bb_upper = sma20 + 2.0 * std20
    bb_lower = sma20 - 2.0 * std20

    # 肯特纳通道 (20 EMA, 1.5 ATR)
    ema20 = close.ewm(span=20, adjust=False).mean()
    kc_upper = ema20 + 1.5 * atr20
    kc_lower = ema20 - 1.5 * atr20

    # Squeeze 状态 (布林带收缩进肯特纳通道内部)
    squeeze_on = (bb_upper < kc_upper) & (bb_lower > kc_lower)

    # TTM Squeeze Momentum: Close 偏离 Donchian(20) 中轨与 SMA20 平均值的平滑动量
    hh20 = high.rolling(20).max()
    ll20 = low.rolling(20).min()
    midline = (((hh20 + ll20) / 2.0) + sma20) / 2.0
    raw_mom = close - midline
    # 用 5 周期线性加权/EMA 近似 TTM 动量柱并计算其斜率（加速度）
    momentum = raw_mom.ewm(span=5, adjust=False).mean()
    momentum_slope = momentum.diff()

    df[FieldKey.BB_UPPER.value] = bb_upper
    df[FieldKey.BB_LOWER.value] = bb_lower
    df[FieldKey.KC_UPPER.value] = kc_upper
    df[FieldKey.KC_LOWER.value] = kc_lower
    df[FieldKey.SQUEEZE_ON.value] = squeeze_on
    df[FieldKey.SQUEEZE_MOMENTUM.value] = momentum
    df[FieldKey.SQUEEZE_MOMENTUM_SLOPE.value] = momentum_slope

    return df


@register_indicator(
    name="RSI",
    output_columns=[FieldKey.RSI14],
)
def calc_rsi(df: pd.DataFrame, period: int = 14) -> pd.DataFrame:
    if FieldKey.CLOSE.value not in df.columns:
        raise RuntimeError("计算 RSI 需要字段 Close")

    df[FieldKey.RSI14.value] = compute_wilder_rsi(df[FieldKey.CLOSE.value], period=period)
    return df


@register_indicator(
    name="VolumeFeatures",
    output_columns=[
        FieldKey.AVG_DOLLAR_VOL_20,
        FieldKey.AVG_DOLLAR_VOL_50,
        FieldKey.VOL_RATIO_20,
        FieldKey.VOL_RATIO_50,
    ],
)
def calc_volume_features(df: pd.DataFrame) -> pd.DataFrame:
    from scanner.features.volume_features import compute_volume_features

    return compute_volume_features(df)


# ========= preprocess 主入口 =========


def preprocess_data(
    df: pd.DataFrame,
    required_fields: List[FieldKey],
) -> pd.DataFrame:
    """
    根据声明的 required_fields，仅计算被需求的指标族 (A06)。
    """
    if df is None or df.empty:
        raise RuntimeError("历史数据为空，无法计算指标")

    required_set = set(required_fields)

    for indicator in INDICATORS.values():
        if not required_set.intersection(indicator.output_columns):
            continue

        if all(field.value in df.columns for field in indicator.output_columns):
            continue

        try:
            df = indicator.func(df)
        except Exception as e:
            raise RuntimeError(f"指标 {indicator.name} 计算失败: {e}") from e

    missing = [field.value for field in required_set if field.value not in df.columns]
    if missing:
        raise RuntimeError(f"指标计算后仍缺失字段: {missing}")

    return df
