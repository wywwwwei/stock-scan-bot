import numpy as np
import pandas as pd

from scanner.fields import FieldKey


def compute_volume_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    标准化量能特征（M12：将独立 VolumeSurgeStrategy 降级为可复用量能特征，
    供 Breakout / TrendContinuation / VolatilityExpansion 评分使用）。

    注意：均量基线使用 shift(1) 严格避免把当日放量计入历史均值中。
    """
    if FieldKey.DOLLAR_VOLUME.value not in df.columns:
        if FieldKey.CLOSE.value not in df.columns or FieldKey.VOLUME.value not in df.columns:
            raise RuntimeError("计算 VolumeFeatures 需要 Close 与 Volume 字段")
        df[FieldKey.DOLLAR_VOLUME.value] = (
            df[FieldKey.CLOSE.value].astype(float) * df[FieldKey.VOLUME.value].astype(float)
        )

    dv = df[FieldKey.DOLLAR_VOLUME.value].astype(float)
    prev_dv = dv.shift(1)

    avg_20 = prev_dv.rolling(20, min_periods=10).mean()
    avg_50 = prev_dv.rolling(50, min_periods=20).mean()

    df[FieldKey.AVG_DOLLAR_VOL_20.value] = avg_20
    df[FieldKey.AVG_DOLLAR_VOL_50.value] = avg_50
    df[FieldKey.VOL_RATIO_20.value] = np.where(avg_20 > 0, dv / avg_20, np.nan)
    df[FieldKey.VOL_RATIO_50.value] = np.where(avg_50 > 0, dv / avg_50, np.nan)
    return df


def volume_expansion_score(vol_ratio: float, cap_ratio: float = 4.0) -> float:
    """
    将量比映射为 0 ~ 25 分的标准化量能扩张特征得分，供策略统一打分使用。
    """
    if vol_ratio is None or np.isnan(vol_ratio) or vol_ratio <= 1.0:
        return 0.0
    clamped = min(float(vol_ratio), cap_ratio)
    return round(((clamped - 1.0) / (cap_ratio - 1.0)) * 25.0, 2)
