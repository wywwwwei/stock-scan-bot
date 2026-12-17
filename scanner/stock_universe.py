from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Optional, Tuple
import io
import pandas as pd
import requests

from scanner.config.scan import INCLUDE_ETFS
from scanner.fields import FieldKey


NASDAQ_LIST_URL = "https://www.nasdaqtrader.com/dynamic/symdir/nasdaqlisted.txt"
NASDAQ_SCREENER_URL = (
    "https://api.nasdaq.com/api/screener/stocks"
    "?tableonly=true&limit=10000&exchange={exchange}&download=true"
)

# 仅根据官方 Security Name 明确语义过滤非普通股衍生品（保留合法 1~5 字母普通股）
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

SCREENER_NON_COMMON_PATTERNS: Tuple[Tuple[str, str], ...] = (
    *NON_COMMON_SECURITY_NAME_PATTERNS,
    ("ETF_OR_FUND", r"\b(?:etf|fund|trust)\b"),
    ("SPAC", r"\bacquisition corp\b"),
)


@dataclass(frozen=True)
class UniverseCleanReport:
    """
    结构化股票池清洗报告：包含保留标的、证券元数据、按原因分组的过滤计数与样本。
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
    使用 Nasdaq 官方字段与 Security Name 清洗股票列表：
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


def _parse_numeric_str(val: object) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if pd.notna(val) else None
    cleaned = str(val).replace("$", "").replace(",", "").strip()
    if not cleaned or cleaned.upper() in ("N/A", "NA", "NONE", "--"):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def clean_screener_rows(
    rows: List[Mapping[str, object]],
    *,
    profile_configs: Optional[Tuple[object, ...]] = None,
    sample_limit: int = 5,
) -> UniverseCleanReport:
    """
    清洗 NASDAQ/NYSE Screener 批量元数据（含 marketCap、sector、exchange、ipoyear）。
    当传入 profile_configs 时，在 Stage 0 即剔除明确落入所有 Profile 之外“无人区”的标的，
    大幅降低 Stage A/B 的无效行情下载量。
    """
    import re

    compiled = [
        (reason, re.compile(pattern, re.IGNORECASE))
        for reason, pattern in SCREENER_NON_COMMON_PATTERNS
    ]

    initial_count = len(rows)
    drop_counts: Dict[str, int] = {}
    drop_samples_list: Dict[str, List[str]] = {}
    kept_symbols: List[str] = []
    metadata: Dict[str, Dict[str, str]] = {}

    def _drop(reason: str, sym: str) -> None:
        drop_counts[reason] = drop_counts.get(reason, 0) + 1
        samples = drop_samples_list.setdefault(reason, [])
        if len(samples) < sample_limit:
            samples.append(sym or "<EMPTY>")

    enabled_cfgs = [c for c in (profile_configs or ()) if getattr(c, "enabled", True)]

    for item in rows:
        raw_sym = str(item.get("symbol") or "").strip().upper()
        if not raw_sym:
            _drop("EMPTY_SYMBOL", "")
            continue
        if not raw_sym.isalpha() or len(raw_sym) > 5:
            _drop("NON_ALPHA_OR_LONG_SYMBOL", raw_sym)
            continue

        sec_name = str(item.get("name") or "").strip()
        matched_drop = None
        if sec_name:
            for reason, regex in compiled:
                if regex.search(sec_name):
                    matched_drop = f"SECURITY_NAME:{reason}"
                    break
        if matched_drop:
            _drop(matched_drop, raw_sym)
            continue

        mcap = _parse_numeric_str(item.get("marketCap") or item.get("market_cap"))
        last_price = _parse_numeric_str(item.get("lastsale") or item.get("last_price"))
        vol = _parse_numeric_str(item.get("volume"))
        exch = str(item.get("exchange") or "nasdaq").strip().lower()
        sector = str(item.get("sector") or "Unknown").strip() or "Unknown"
        industry = str(item.get("industry") or "Unknown").strip() or "Unknown"
        ipo_year = str(item.get("ipoyear") or "").strip()

        if mcap is None or mcap <= 0:
            _drop("MISSING_MARKET_CAP", raw_sym)
            continue

        # Stage 0 按已启用 Profile 的市值与交易所区间预裁剪无人区
        if enabled_cfgs:
            in_any_band = False
            for cfg in enabled_cfgs:
                cfg_ex = tuple(e.lower() for e in getattr(cfg, "exchanges", ("nasdaq", "nyse")))
                if exch not in cfg_ex:
                    continue
                min_mc = getattr(cfg, "min_market_cap", None)
                max_mc = getattr(cfg, "max_market_cap", None)
                if min_mc is not None and mcap < min_mc:
                    continue
                if max_mc is not None and mcap >= max_mc:
                    continue
                # 若具备现价信息，放宽 25% 容差做温和预筛（最终仍以 Stage A 复权收盘价为准）
                min_px = getattr(cfg, "min_close_price", 0.0)
                max_px = getattr(cfg, "max_close_price", None)
                if last_price is not None and last_price > 0:
                    if last_price < min_px * 0.75:
                        continue
                    if max_px is not None and last_price > max_px * 1.25:
                        continue
                in_any_band = True
                break
            if not in_any_band:
                _drop("DEAD_ZONE_MARKET_CAP_OR_EXCHANGE", raw_sym)
                continue

        if raw_sym not in metadata:
            kept_symbols.append(raw_sym)
            metadata[raw_sym] = {
                "symbol": raw_sym,
                "security_name": sec_name,
                "exchange": exch,
                "market_cap": str(mcap),
                "sector": sector,
                "industry": industry,
                "ipoyear": ipo_year,
                "last_price": "" if last_price is None else str(last_price),
                "volume": "" if vol is None else str(vol),
            }

    drop_samples = {k: tuple(v) for k, v in drop_samples_list.items()}
    total_dropped = sum(drop_counts.values())
    print(
        f"[INFO] 美股 Screener 清洗完成: 原始 {initial_count} 只，"
        f"剔除 {total_dropped} 只（含无人区预裁剪），保留有效候选池 {len(kept_symbols)} 只"
    )
    if drop_counts:
        summary_parts = [
            f"{k}={v}(样本:{','.join(drop_samples.get(k, ()))})"
            for k, v in sorted(drop_counts.items())
        ]
        print(f"[INFO] Screener 过滤明细: {' | '.join(summary_parts)}")

    return UniverseCleanReport(
        initial_count=initial_count,
        symbols=tuple(kept_symbols),
        metadata=metadata,
        drop_counts=drop_counts,
        drop_samples=drop_samples,
    )


def fetch_us_screener_universe_report(
    exchanges: Tuple[str, ...] = ("nasdaq", "nyse"),
    profile_configs: Optional[Tuple[object, ...]] = None,
    fallback_to_nasdaq_listed: bool = True,
) -> UniverseCleanReport:
    """
    通过 NASDAQ 官方 Screener 接口一次拉取 NASDAQ + NYSE 股票市值与行业元数据；
    若网络异常或上游限流，自动平滑回退到 nasdaqlisted.txt（由 Stage D 基本面兜底核验市值）。
    """
    headers = {"User-Agent": "Mozilla/5.0"}
    all_rows: List[Dict[str, object]] = []
    failed_exchanges: List[str] = []

    for ex in exchanges:
        url = NASDAQ_SCREENER_URL.format(exchange=ex.lower())
        try:
            print(f"[INFO] 下载 {ex.upper()} Screener 市值与行业元数据...")
            resp = requests.get(url, headers=headers, timeout=20)
            resp.raise_for_status()
            payload = resp.json()
            data = payload.get("data") or {}
            rows = data.get("rows") or (data.get("table") or {}).get("rows") or []
            for item in rows:
                if isinstance(item, dict):
                    copied = dict(item)
                    copied["exchange"] = ex.lower()
                    all_rows.append(copied)
        except Exception as e:
            print(f"[WARN] 下载 {ex.upper()} Screener 失败: {e}")
            failed_exchanges.append(ex.lower())

    if all_rows:
        return clean_screener_rows(all_rows, profile_configs=profile_configs)

    if fallback_to_nasdaq_listed:
        print("[WARN] Screener 全部不可用，自动回退到 nasdaqlisted.txt（Stage D 将执行市值硬核验）")
        return fetch_nasdaq_universe_report()

    return UniverseCleanReport(initial_count=0, symbols=(), metadata={})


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
