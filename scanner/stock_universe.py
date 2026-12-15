from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple
import io
import pandas as pd
import requests

from scanner.config.scan import INCLUDE_ETFS
from scanner.fields import FieldKey


NASDAQ_LIST_URL = "https://www.nasdaqtrader.com/dynamic/symdir/nasdaqlisted.txt"

# 仅根据官方 Security Name 明确语义过滤非普通股衍生品（不再使用 5 字母后缀猜测规则，修复 B03 / M03）
NON_COMMON_SECURITY_NAME_PATTERNS: Tuple[Tuple[str, str], ...] = (
    ("WARRANT", r"\bwarrants?\b"),
    ("RIGHT", r"\brights?\b"),
    ("UNIT", r"\bunits?\b"),
    ("PREFERRED", r"\bpreferred\b"),
    ("DEBENTURE", r"\bdebentures?\b"),
    ("NOTE", r"\bnotes?\b"),
    ("BOND", r"\bbonds?\b"),
    ("DEBT_MATURITY", r"\bdue \d{4}\b"),
    ("DEBT_COUPON", r"%\s*(?:subordinated|convertible|senior)"),
)


@dataclass(frozen=True)
class UniverseCleanReport:
    """
    结构化股票池清洗报告：包含保留标的、证券元数据、按原因分组的过滤计数与样本 (M03)。
    """

    initial_count: int
    symbols: Tuple[str, ...]
    metadata: Mapping[str, Dict[str, str]]
    drop_counts: Mapping[str, int] = field(default_factory=dict)
    drop_samples: Mapping[str, Tuple[str, ...]] = field(default_factory=dict)


def clean_nasdaq_symbols_detailed(
    df: pd.DataFrame,
    include_etfs: Optional[bool] = None,
    sample_limit: int = 5,
) -> UniverseCleanReport:
    """
    使用 Nasdaq 官方字段与 Security Name 清洗股票列表 (M03 / B03)：
    1. 剔除空代码与末尾元数据行 (File Creation Time)；
    2. 剔除测试代码 (Test Issue == 'Y')；
    3. 剔除 NextShares (NextShares == 'Y')；
    4. 按配置剔除 ETF (ETF == 'Y')；
    5. 依据 Security Name 明确语义剔除权证、认股权、Unit、优先股、债券与票据；
    6. 保留所有合法 1~5 字母普通股（包括 GOOGL、BATRK、FWONK 等），绝不按 5 字母末尾字符猜测删除。
    """
    if include_etfs is None:
        include_etfs = INCLUDE_ETFS

    if df is None or df.empty or "Symbol" not in df.columns:
        return UniverseCleanReport(initial_count=0, symbols=(), metadata={})

    initial_count = len(df)
    drop_counts: Dict[str, int] = {}
    drop_samples_list: Dict[str, List[str]] = {}
    kept_symbols: List[str] = []
    metadata: Dict[str, Dict[str, str]] = {}

    def _record_drop(reason: str, sym: str) -> None:
        drop_counts[reason] = drop_counts.get(reason, 0) + 1
        samples = drop_samples_list.setdefault(reason, [])
        if len(samples) < sample_limit:
            samples.append(sym or "<EMPTY>")

    import re

    compiled_patterns = [
        (reason, re.compile(pattern, re.IGNORECASE))
        for reason, pattern in NON_COMMON_SECURITY_NAME_PATTERNS
    ]

    for _, row in df.iterrows():
        raw_sym = row.get("Symbol")
        if pd.isna(raw_sym):
            _record_drop("EMPTY_SYMBOL", "")
            continue
        sym = str(raw_sym).strip()
        if not sym:
            _record_drop("EMPTY_SYMBOL", "")
            continue
        if "file creation time" in sym.lower():
            _record_drop("METADATA_ROW", sym)
            continue

        # 仅保留字母组成的代码（排除包含特殊符号的非法测试/临时代码），允许 1~5 位合法代码
        if not sym.isalpha():
            _record_drop("NON_ALPHA_SYMBOL", sym)
            continue

        # 官方字段：Test Issue
        test_issue = str(row.get("Test Issue", "N")).strip().upper()
        if test_issue == "Y":
            _record_drop("TEST_ISSUE", sym)
            continue

        # 官方字段：NextShares
        next_shares = str(row.get("NextShares", "N")).strip().upper()
        if next_shares == "Y":
            _record_drop("NEXTSHARES", sym)
            continue

        # 官方字段：ETF
        etf_flag = str(row.get("ETF", "N")).strip().upper()
        if not include_etfs and etf_flag == "Y":
            _record_drop("ETF", sym)
            continue

        # 官方字段：Security Name 明确分类
        sec_name = "" if pd.isna(row.get("Security Name")) else str(row.get("Security Name")).strip()
        matched_drop = None
        if sec_name:
            for reason, regex in compiled_patterns:
                if regex.search(sec_name):
                    matched_drop = f"SECURITY_NAME:{reason}"
                    break
        if matched_drop:
            _record_drop(matched_drop, sym)
            continue

        sym_upper = sym.upper()
        if sym_upper not in metadata:
            kept_symbols.append(sym_upper)
            metadata[sym_upper] = {
                "symbol": sym_upper,
                "security_name": sec_name,
                "market_category": str(row.get("Market Category", "")).strip(),
                "financial_status": str(row.get("Financial Status", "")).strip(),
                "etf": etf_flag,
            }

    drop_samples = {k: tuple(v) for k, v in drop_samples_list.items()}
    total_dropped = sum(drop_counts.values())
    target_type = "普通正股" if not include_etfs else "有效标的(含ETF)"
    print(
        f"[INFO] NASDAQ 标的清洗完成: 原始 {initial_count} 只，"
        f"剔除 {total_dropped} 只，保留{target_type} {len(kept_symbols)} 只"
    )
    if drop_counts:
        summary_parts = [
            f"{k}={v}(样本:{','.join(drop_samples.get(k, ()))})"
            for k, v in sorted(drop_counts.items())
        ]
        print(f"[INFO] 标的过滤明细: {' | '.join(summary_parts)}")

    return UniverseCleanReport(
        initial_count=initial_count,
        symbols=tuple(kept_symbols),
        metadata=metadata,
        drop_counts=drop_counts,
        drop_samples=drop_samples,
    )


def clean_nasdaq_symbols(
    df: pd.DataFrame,
    include_etfs: Optional[bool] = None,
) -> List[str]:
    """向后兼容封装：返回清洗后的股票代码列表。"""
    return list(clean_nasdaq_symbols_detailed(df, include_etfs=include_etfs).symbols)


def fetch_nasdaq_universe_report(include_etfs: Optional[bool] = None) -> UniverseCleanReport:
    """
    从 NASDAQ 官方下载 nasdaqlisted.txt 并返回结构化清洗报告。
    """
    try:
        print("[INFO] 下载 NASDAQ 股票列表...")
        response = requests.get(NASDAQ_LIST_URL, timeout=15)
        response.raise_for_status()

        df = pd.read_csv(io.StringIO(response.text), sep="|")
        if "Symbol" not in df.columns:
            print("[ERROR] NASDAQ 文件中不存在 Symbol 列")
            return UniverseCleanReport(initial_count=0, symbols=(), metadata={})

        return clean_nasdaq_symbols_detailed(df, include_etfs=include_etfs)

    except requests.exceptions.RequestException as e:
        print(f"[ERROR] 下载 NASDAQ 股票列表失败: {e}")
        return UniverseCleanReport(initial_count=0, symbols=(), metadata={})
    except pd.errors.EmptyDataError:
        print("[ERROR] NASDAQ 股票文件为空或格式错误")
        return UniverseCleanReport(initial_count=0, symbols=(), metadata={})
    except Exception as e:
        print(f"[ERROR] 解析 NASDAQ 股票列表异常: {e}")
        return UniverseCleanReport(initial_count=0, symbols=(), metadata={})


def get_nasdaq_symbols(include_etfs: Optional[bool] = None) -> List[str]:
    return list(fetch_nasdaq_universe_report(include_etfs=include_etfs).symbols)


def passes_basic_prefilter(
    bar: pd.Series,
    min_dollar_volume: float,
    min_close_price: float,
) -> bool:
    """
    基础流动性 / 价格预过滤（单日级别，显式拦截 NaN 与非正价格）。
    """
    if bar is None or bar.empty:
        return False

    if FieldKey.CLOSE.value not in bar or FieldKey.VOLUME.value not in bar:
        return False

    close = bar[FieldKey.CLOSE.value]
    volume = bar[FieldKey.VOLUME.value]

    if pd.isna(close) or pd.isna(volume) or close <= 0 or volume < 0:
        return False

    if close < min_close_price:
        return False

    if close * volume < min_dollar_volume:
        return False

    return True
