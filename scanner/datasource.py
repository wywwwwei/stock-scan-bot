from typing import List, Dict
import yfinance as yf
import pandas as pd
import time

from utils.rate_limiter import RateLimiter
from utils.request_stat import RequestStats


def _patch_yfinance_crumb() -> None:
    """
    修复 yfinance 官方库在抓取 crumb 时的缺陷：
    1. 默认 User-Agent (Chrome 39) 过于陈旧，极易被 Yahoo 边缘节点 429 拦截；
    2. 原逻辑在遇到 429 时会将 "Edge: Too Many Requests" 文本误存为 crumb，
       导致后续所有请求拼接 ?crumb=Edge... 全面报错 429 / JSONDecodeError；
    3. 修复方案：优先通过 fc.yahoo.com 注入有效 Cookie，并通过 query2 节点获取合法 crumb，
       校验状态码与内容，杜绝无效 429 文本注入。
    """
    try:
        import yfinance.data as yfd

        original_get_crumb = yfd.YfData._get_crumb_basic

        def safe_get_cookie_and_crumb_basic(self, proxy=None, timeout=30):
            if self._crumb is not None and not str(self._crumb).startswith(("Edge:", "Too Many", "<")):
                return self._cookie, self._crumb

            headers = {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
                )
            }
            self.user_agent_headers = headers

            try:
                self._session.get("https://fc.yahoo.com", headers=headers, timeout=timeout, proxies=proxy)
                r2 = self._session.get(
                    "https://query2.finance.yahoo.com/v1/test/getcrumb",
                    headers=headers,
                    timeout=timeout,
                    proxies=proxy,
                )
                if r2.status_code == 200 and r2.text and not r2.text.startswith(("Edge:", "Too Many", "<")):
                    self._crumb = r2.text.strip()
                    self._cookie = list(self._session.cookies)[0] if self._session.cookies else None
                    return self._cookie, self._crumb
            except Exception:
                pass

            return original_get_crumb(self, proxy, timeout)

        yfd.YfData._get_cookie_and_crumb_basic = safe_get_cookie_and_crumb_basic
    except Exception as e:
        print(f"[WARN] yfinance crumb 增强补丁应用失败: {e}")


# 初始化加载补丁
_patch_yfinance_crumb()


class YahooFinanceDataSource:
    """
    yfinance 数据访问层
    - 内置 RateLimiter
    - 支持单股拉取 history() 与受控批量拉取 history_batch()
    - 所有网络请求必须经过这里
    """

    def __init__(self, max_calls_per_sec: int):
        # 平滑限流：每 (1/max_calls_per_sec) 秒放行 1 次请求
        self._limiter = RateLimiter(1, 1.0 / max_calls_per_sec)
        self.stats = RequestStats()

    def history(self, ticker: str, days: int) -> pd.DataFrame:
        """
        拉取单只股票最近 N 天历史行情

        :param ticker: 股票代码
        :param days: 最近天数
        :return: 历史行情 DataFrame（可能为空）
        """
        if days <= 0:
            print(f"[WARN] {ticker} 请求天数非法: {days}")
            return pd.DataFrame()

        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False
        try:
            self._limiter.acquire()
            t1 = time.perf_counter()

            df = yf.Ticker(ticker).history(period=f"{days}d")
            t2 = time.perf_counter()

            if df is None or df.empty:
                print(f"[WARN] {ticker} 历史数据为空")
                return pd.DataFrame()

            if "Close" in df.columns:
                df = df.dropna(subset=["Close"])
                df = df[df["Close"] > 0]

            if df.empty:
                print(f"[WARN] {ticker} 剔除无效 NaN 数据后历史数据为空")
                return pd.DataFrame()

            success = True
            return df

        except Exception as e:
            print(f"[ERROR] yfinance 请求失败 {ticker}: {e}")
            return pd.DataFrame()

        finally:
            t_end = time.perf_counter()

            wait_time = t1 - t0
            request_time = t2 - t1
            total_time = t_end - t0

            self.stats.record(
                success,
                wait_time,
                request_time,
                total_time,
            )

    def history_batch(
        self,
        tickers: List[str],
        days: int,
        timeout_sec: float = 30.0,
    ) -> Dict[str, pd.DataFrame]:
        """
        批量拉取多只股票最近 N 天历史行情（采用 yf.download 批量接口）

        :param tickers: 股票代码列表
        :param days: 最近天数
        :param timeout_sec: HTTP 请求超时时间（秒）
        :return: { ticker: DataFrame } 字典
        """
        if not tickers or days <= 0:
            return {}

        results: Dict[str, pd.DataFrame] = {}
        t0 = time.perf_counter()
        t1 = t0
        t2 = t0
        success = False

        try:
            self._limiter.acquire()
            t1 = time.perf_counter()

            df = yf.download(
                tickers=" ".join(tickers),
                period=f"{days}d",
                interval="1d",
                group_by="ticker",
                auto_adjust=False,
                threads=False,
                progress=False,
                timeout=timeout_sec,
            )
            t2 = time.perf_counter()

            if df is not None and not df.empty:
                # 1. 多股票场景：columns 为 MultiIndex (ticker, field)
                if df.columns.nlevels == 2:
                    level_0_tickers = set(df.columns.get_level_values(0))
                    for ticker in tickers:
                        if ticker in level_0_tickers:
                            sub_df = df[ticker]
                            if "Close" in sub_df.columns:
                                sub_df = sub_df.dropna(subset=["Close"])
                                sub_df = sub_df[sub_df["Close"] > 0]
                            else:
                                sub_df = sub_df.dropna(how="all")
                            if not sub_df.empty:
                                results[ticker] = sub_df
                # 2. 单股票场景：columns 可能为单层 Index
                elif df.columns.nlevels == 1 and len(tickers) == 1:
                    ticker = tickers[0]
                    sub_df = df
                    if "Close" in sub_df.columns:
                        sub_df = sub_df.dropna(subset=["Close"])
                        sub_df = sub_df[sub_df["Close"] > 0]
                    else:
                        sub_df = sub_df.dropna(how="all")
                    if not sub_df.empty:
                        results[ticker] = sub_df

            success = bool(results)

        except Exception as e:
            print(f"[ERROR] yfinance 批量拉取异常 ({len(tickers)} 只股票): {e}")

        finally:
            t_end = time.perf_counter()
            self.stats.record(
                success=success,
                wait_time=t1 - t0,
                request_time=t2 - t1,
                total_time=t_end - t0,
            )

        return results

