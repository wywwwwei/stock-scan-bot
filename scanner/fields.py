from enum import Enum


class FieldKey(str, Enum):
    """
    DataFrame 中可能存在 / 最终需要存在的字段语义

    - Enum 成员名：语义层（全大写，下划线）
    - value：DataFrame 实际列名
    """

    # ========= 原始行情字段（datasource 一定会提供） =========

    SYMBOL = "Symbol"  # 股票代码
    OPEN = "Open"  # 开盘价
    HIGH = "High"  # 最高价
    LOW = "Low"  # 最低价
    CLOSE = "Close"  # 收盘价
    VOLUME = "Volume"  # 成交量（股数）

    # ========= 派生字段（需要 preprocess / indicator 计算） =========

    DOLLAR_VOLUME = "Dollar_Volume"  # 成交额 = Close * Volume

    MA5 = "MA5"  # 5 日均线
    MA10 = "MA10"  # 10 日均线
    MA20 = "MA20"  # 20 日均线
    MA50 = "MA50"  # 50 日均线
    MA200 = "MA200"  # 200 日均线

    MACD_DIF = "MACD_DIF"  # MACD 快线（DIF）
    MACD_DEA = "MACD_DEA"  # MACD 慢线（DEA）
    MACD_HISTOGRAM = "MACD_Histogram"  # MACD 柱状图

    # ========= 波动率与风险标准化字段 =========
    ATR14 = "ATR14"  # 14 周期平均真实波幅 (Wilder ATR)
    ATR20 = "ATR20"  # 20 周期平均真实波幅

    # ========= 波动率挤压字段（TTM Squeeze） =========
    BB_UPPER = "BB_Upper"  # 布林带上轨
    BB_LOWER = "BB_Lower"  # 布林带下轨
    KC_UPPER = "KC_Upper"  # 肯特纳通道上轨
    KC_LOWER = "KC_Lower"  # 肯特纳通道下轨
    SQUEEZE_ON = "Squeeze_On"  # 是否处于挤压状态 (布林带在肯特纳通道内)
    SQUEEZE_MOMENTUM = "Squeeze_Momentum"  # TTM Squeeze 动量值
    SQUEEZE_MOMENTUM_SLOPE = "Squeeze_Momentum_Slope"  # TTM Squeeze 动量加速度/斜率

    # ========= 动量震荡字段 =========
    RSI14 = "RSI14"  # 14 周期相对强弱指标 (Wilder RSI)

    # ========= 量能标准化特征 (M12 替代独立 VolumeSurge) =========
    VOL_RATIO_20 = "Vol_Ratio_20"  # 当日成交额 / 20日均成交额
    VOL_RATIO_50 = "Vol_Ratio_50"  # 当日成交额 / 50日均成交额
    AVG_DOLLAR_VOL_20 = "Avg_Dollar_Vol_20"  # 20日均成交额
    AVG_DOLLAR_VOL_50 = "Avg_Dollar_Vol_50"  # 50日均成交额

    # ========= 相对强度字段 (RS vs Benchmark) =========
    RS_60D = "RS_60D"  # 60日相对基准超额收益
    RS_120D = "RS_120D"  # 120日相对基准超额收益
    RS_250D = "RS_250D"  # 250日相对基准超额收益
    REL_STRENGTH_SCORE = "Rel_Strength_Score"  # 综合相对强度得分
