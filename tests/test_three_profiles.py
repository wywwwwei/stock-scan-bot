from dataclasses import replace
from datetime import date, datetime, timezone
import unittest
from typing import Dict, List, Optional, Sequence, Tuple
import numpy as np
import pandas as pd

from scanner.ai_advisor import format_context_for_ai
from scanner.config.universe_profiles import (
    LARGE_CAP_VALUE_CONFIG,
    MICROCAP_FLAG_CONFIG,
    MIDCAP_GROWTH_CONFIG,
)
from scanner.data_contract import DataError, ReadOnlyBarView
from scanner.data_quality import DataQualityGate
from scanner.feature_registry import FeatureRegistry
from scanner.formatter import format_report_html, format_report_text
from scanner.market_regime import IndexSnapshot, MarketRegimeResult
from scanner.models.decision import StrategyDecision
from scanner.models.market_context import MarketContext
from scanner.models.profile import (
    LARGE_CAP_VALUE_PROFILE,
    MICROCAP_FLAG_PROFILE,
    MIDCAP_GROWTH_PROFILE,
)
from scanner.models.run_manifest import RequestBudget
from scanner.models.setup import (
    DailyStrategyContext,
    EventSnapshot,
    FundamentalSnapshot,
    MicrocapRiskSnapshot,
)
from scanner.orchestrator import ScanOrchestrator
from scanner.profiles.large_cap_value import LargeCapValueProfile
from scanner.profiles.microcap_flag import MicrocapFlagProfile
from scanner.profiles.midcap_growth import MidcapGrowthProfile
from scanner.risk.risk_gate import StandardRiskGate
from scanner.stock_universe import UniverseCleanReport, clean_screener_rows
from scanner.universe_classifier import ThreeTierUniverseClassifier
from strategy.large_cap.deep_value_zone import LargeCapDeepValueStrategy
from strategy.large_cap.macd_value_divergence import LargeCapMacdDivergenceStrategy
from strategy.microcap.post_surge_flag import MicrocapPostSurgeFlagStrategy
from strategy.midcap.rs_stage2_breakout import MidcapRsStage2BreakoutStrategy
from strategy.midcap.vcp_breakout import MidcapVcpBreakoutStrategy
from tests.fixtures.market_data.generators import FixtureDataSource


AS_OF = date(2026, 12, 16)


def _make_ohlcv_df(
    *,
    n: int,
    end_date: date,
    closes: Optional[np.ndarray] = None,
    opens: Optional[np.ndarray] = None,
    highs: Optional[np.ndarray] = None,
    lows: Optional[np.ndarray] = None,
    volumes: Optional[np.ndarray] = None,
    start_price: float = 100.0,
    volume: float = 400_000.0,
) -> pd.DataFrame:
    idx = pd.bdate_range(end=pd.Timestamp(end_date), periods=n)
    c = np.full(n, start_price, dtype=float) if closes is None else np.asarray(closes, dtype=float)
    o = c * 0.998 if opens is None else np.asarray(opens, dtype=float)
    h = np.maximum(o, c) * 1.008 if highs is None else np.asarray(highs, dtype=float)
    l = np.minimum(o, c) * 0.992 if lows is None else np.asarray(lows, dtype=float)
    v = np.full(n, volume, dtype=float) if volumes is None else np.asarray(volumes, dtype=float)
    return pd.DataFrame(
        {"Open": o, "High": h, "Low": l, "Close": c, "Volume": v},
        index=idx,
    )


class _StubFundamentalsProvider:
    def __init__(self, data: Dict[str, FundamentalSnapshot]) -> None:
        self._data = dict(data)
        self.requests_used = 0
        self.auth_blocked = False

    def fetch_batch(
        self,
        symbols: Sequence[str],
        *,
        as_of_session: date,
        require_point_in_time: bool = False,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, FundamentalSnapshot], List[DataError], bool]:
        out: Dict[str, FundamentalSnapshot] = {}
        for sym in symbols:
            self.requests_used += 1
            if sym in self._data:
                out[sym] = self._data[sym]
        return out, [], False


class _StubEventProvider:
    def __init__(self, data: Dict[str, EventSnapshot]) -> None:
        self._data = dict(data)
        self.requests_used = 0

    def fetch_batch(
        self,
        symbols: Sequence[str],
        *,
        as_of_session: date,
        require_point_in_time: bool = False,
        existing_fundamentals: Optional[Dict[str, FundamentalSnapshot]] = None,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, EventSnapshot], List[DataError], bool]:
        out: Dict[str, EventSnapshot] = {}
        for sym in symbols:
            self.requests_used += 1
            if sym in self._data:
                out[sym] = self._data[sym]
        return out, [], False


class _StubMicrocapRiskProvider:
    def __init__(self, data: Dict[str, MicrocapRiskSnapshot]) -> None:
        self._data = dict(data)
        self.requests_used = 0

    def fetch_risk_snapshots(
        self,
        symbols: Sequence[str],
        *,
        deadline: Optional[float] = None,
    ) -> Tuple[Dict[str, MicrocapRiskSnapshot], List[DataError], bool]:
        out: Dict[str, MicrocapRiskSnapshot] = {}
        for sym in symbols:
            self.requests_used += 1
            if sym in self._data:
                out[sym] = self._data[sym]
        return out, [], False


def _enrich_view(
    df: pd.DataFrame,
    symbol: str,
    profile_id: str,
    required_features: frozenset[str],
    market_context: Optional[MarketContext] = None,
) -> Tuple[ReadOnlyBarView, Dict[str, object]]:
    raw = ReadOnlyBarView(
        df,
        symbol=symbol,
        as_of_session=AS_OF,
        adjustment_mode="auto_adjusted",
    )
    reg = FeatureRegistry(profile_id)  # type: ignore[arg-type]
    return reg.compute_for_symbol(raw, set(required_features), market_context=market_context)


def _make_large_cap_deep_value_df(n: int = 260) -> pd.DataFrame:
    """构造满足 LargeCapDeepValueStrategy 的 260 日形态：前高 ~130，近月深跌至 ~95（< MA200, RSI<=32），尾日阳线站上 MA5。"""
    closes = np.linspace(110.0, 130.0, n - 30).tolist()
    closes.extend(np.linspace(129.0, 95.0, 29).tolist())
    closes.append(98.5)
    closes_arr = np.asarray(closes, dtype=float)
    opens = closes_arr * 0.998
    opens[-1] = 95.8
    highs = np.maximum(opens, closes_arr) * 1.01
    lows = np.minimum(opens, closes_arr) * 0.99
    vols = np.full(n, 500_000.0)
    vols[-1] = 750_000.0
    return _make_ohlcv_df(
        n=n,
        end_date=AS_OF,
        closes=closes_arr,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=vols,
    )


def _make_large_cap_macd_div_df(n: int = 260) -> pd.DataFrame:
    """构造满足 LargeCapMacdDivergenceStrategy 的水下 MACD 严格底背离形态（L1/L2 位于近 35 日内）。"""
    closes = np.linspace(125.0, 145.0, n - 30).tolist()
    # 第一浪急跌形成更深水下 DIF 谷底 L1（位于近 30 日内）
    closes.extend(np.linspace(143.0, 112.0, 12).tolist())
    # 反弹使 DIF 翻上 DEA 形成波峰，但仍保持水下
    closes.extend(np.linspace(114.0, 125.0, 9).tolist())
    # 第二浪再探新低使 DIF 重新跌破 DEA（hist < 0）但 DIF 明显高于 L1，最后一日收阳金叉
    closes.extend([122.0, 118.0, 114.0, 111.0, 109.5, 108.8, 110.0, 111.2, 115.8])
    closes_arr = np.asarray(closes, dtype=float)
    opens = closes_arr * 0.999
    opens[-1] = 112.0
    highs = np.maximum(opens, closes_arr) * 1.008
    lows = np.minimum(opens, closes_arr) * 0.992
    vols = np.full(n, 450_000.0)
    return _make_ohlcv_df(
        n=n,
        end_date=AS_OF,
        closes=closes_arr,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=vols,
    )


def _make_midcap_vcp_df(n: int = 260) -> pd.DataFrame:
    """构造满足 MidcapVcpBreakoutStrategy & MidcapRsStage2BreakoutStrategy 的 Stage 2 + VCP 放量突破形态。"""
    base_up = np.linspace(30.0, 80.0, n - 31).tolist()
    wide_consol = [
        82.0, 86.0, 81.0, 74.0, 73.0, 76.0, 80.0, 84.0, 85.0, 82.0,
        78.0, 76.0, 79.0, 82.0, 83.0, 81.0, 79.0, 81.0, 82.0, 81.5,
    ]
    tight_consol = [81.0, 81.8, 81.4, 82.0, 81.6, 82.1, 81.9, 82.2, 82.0, 82.3]
    closes = np.asarray(base_up + wide_consol + tight_consol + [86.5], dtype=float)
    opens = closes * 0.996
    opens[-1] = 82.8
    highs = np.maximum(opens, closes) * 1.006
    lows = np.minimum(opens, closes) * 0.994
    highs[-28] = 88.5
    lows[-26] = 71.0
    vols = np.full(n, 300_000.0)
    vols[-1] = 650_000.0
    return _make_ohlcv_df(
        n=n,
        end_date=AS_OF,
        closes=closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=vols,
    )


def _make_microcap_flag_df(n: int = 35) -> pd.DataFrame:
    """构造满足 MicrocapPostSurgeFlagStrategy 的形态：前 5 日 +40% 脉冲暴涨，随后 3 日缩量强势横盘，尾日温和收阳。"""
    closes = np.full(n, 1.50, dtype=float)
    opens = np.full(n, 1.49, dtype=float)
    highs = np.full(n, 1.54, dtype=float)
    lows = np.full(n, 1.46, dtype=float)
    vols = np.full(n, 200_000.0, dtype=float)

    surge_idx = n - 5
    opens[surge_idx] = 1.52
    closes[surge_idx] = 2.10
    highs[surge_idx] = 2.18
    lows[surge_idx] = 1.50
    vols[surge_idx] = 1_800_000.0

    for k, (o, c, h, l, v) in zip(
        (n - 4, n - 3, n - 2),
        [
            (2.08, 2.04, 2.12, 2.00, 420_000.0),
            (2.04, 2.02, 2.07, 1.98, 340_000.0),
            (2.02, 2.05, 2.08, 2.00, 300_000.0),
        ],
    ):
        opens[k], closes[k], highs[k], lows[k], vols[k] = o, c, h, l, v

    opens[-1] = 2.06
    closes[-1] = 2.13
    highs[-1] = 2.16
    lows[-1] = 2.04
    vols[-1] = 480_000.0

    return _make_ohlcv_df(
        n=n,
        end_date=AS_OF,
        closes=closes,
        opens=opens,
        highs=highs,
        lows=lows,
        volumes=vols,
    )


def _make_regime_result(regime_id: str) -> MarketRegimeResult:
    name_map = {
        "bull_attack": "顺风多头进攻期",
        "overbought_caution": "偏热警戒期",
        "pullback_accumulation": "回踩洗盘期",
        "bear_defensive": "弱势防守期",
    }
    qqq = IndexSnapshot(
        symbol="QQQ",
        close=500.0,
        change_1d_pct=0.5,
        change_5d_pct=1.8,
        ma20=492.0,
        ma50=480.0,
        dist_ma20_pct=1.6,
        dist_ma50_pct=4.1,
        rsi14=58.0,
        is_above_ma20=True,
        is_above_ma50=True,
        return_60d=0.04,
        return_120d=0.07,
        return_250d=0.12,
        as_of_date=AS_OF,
    )
    spy = IndexSnapshot(
        symbol="SPY",
        close=600.0,
        change_1d_pct=0.4,
        change_5d_pct=1.5,
        ma20=592.0,
        ma50=580.0,
        dist_ma20_pct=1.3,
        dist_ma50_pct=3.4,
        rsi14=57.0,
        is_above_ma20=True,
        is_above_ma50=True,
        return_60d=0.04,
        return_120d=0.07,
        return_250d=0.11,
        as_of_date=AS_OF,
    )
    return MarketRegimeResult(
        regime_id=regime_id,  # type: ignore[arg-type]
        regime_name=name_map[regime_id],
        regime_badge="TEST",
        temperature="70°C" if regime_id == "bull_attack" else "35°C",
        bias_color="#16a34a" if regime_id == "bull_attack" else "#dc2626",
        tactical_guidance="test",
        confidence=0.9,
        as_of_session=AS_OF,
        qqq=qqq,
        spy=spy,
    )


class TestThreeProfileArchitecture(unittest.TestCase):
    def test_screener_cleaning_enforces_three_bands_and_dead_zones(self) -> None:
        """Stage 0 清洗必须精准保留三个市值带，并剔除 <$50M、$300M~$2B (如 $1B IRMD)、$15B~$20B 留白区及衍生品。"""
        rows = [
            {"symbol": "MSFT", "name": "Microsoft Corporation Common Stock", "marketCap": "3100000000000", "lastsale": "$420.00", "sector": "Technology", "exchange": "NASDAQ"},
            {"symbol": "JPM", "name": "JPMorgan Chase & Co. Common Stock", "marketCap": "650000000000", "lastsale": "$230.00", "sector": "Finance", "exchange": "NYSE"},
            {"symbol": "TRAN", "name": "Transition Corp Common Stock", "marketCap": "17500000000", "lastsale": "$80.00", "sector": "Industrials", "exchange": "NASDAQ"},
            {"symbol": "MIDG", "name": "Midcap Growth Inc. Common Stock", "marketCap": "6500000000", "lastsale": "$75.00", "sector": "Technology", "exchange": "NYSE"},
            {"symbol": "IRMD", "name": "iRadimed Corporation Common Stock", "marketCap": "1000000000", "lastsale": "$85.00", "sector": "Health Care", "exchange": "NASDAQ"},
            {"symbol": "MCFG", "name": "Micro Flag Tech Common Stock", "marketCap": "120000000", "lastsale": "$2.10", "sector": "Technology", "exchange": "NASDAQ"},
            {"symbol": "NYMC", "name": "NYSE Micro Corp Common Stock", "marketCap": "120000000", "lastsale": "$2.10", "sector": "Energy", "exchange": "NYSE"},
            {"symbol": "SHLL", "name": "Shell Micro Inc Common Stock", "marketCap": "15000000", "lastsale": "$0.80", "sector": "Technology", "exchange": "NASDAQ"},
            {"symbol": "ACMEW", "name": "Acme Corp Warrant", "marketCap": "5000000000", "lastsale": "$12.00", "sector": "Finance", "exchange": "NASDAQ"},
        ]
        mc_enabled_cfg = replace(MICROCAP_FLAG_CONFIG, enabled=True)
        report = clean_screener_rows(
            rows,
            profile_configs=(LARGE_CAP_VALUE_CONFIG, MIDCAP_GROWTH_CONFIG, mc_enabled_cfg),
        )
        self.assertEqual(set(report.symbols), {"MSFT", "JPM", "MIDG", "MCFG"})
        self.assertNotIn("IRMD", report.symbols)
        self.assertNotIn("TRAN", report.symbols)
        self.assertNotIn("SHLL", report.symbols)
        self.assertNotIn("NYMC", report.symbols)
        self.assertNotIn("ACMEW", report.symbols)
        self.assertEqual(report.metadata["MSFT"]["exchange"], "nasdaq")
        self.assertEqual(report.metadata["MIDG"]["sector"], "Technology")

    def test_three_tier_classifier_is_mutually_exclusive(self) -> None:
        """ThreeTierUniverseClassifier 必须按市值+价格+成交额严格互斥分流，留白区与低流动性标的归入 rejected。"""
        gate = DataQualityGate()
        raw = {
            "LARGE": _make_ohlcv_df(n=5, end_date=AS_OF, start_price=120.0, volume=500_000.0),
            "MID": _make_ohlcv_df(n=5, end_date=AS_OF, start_price=50.0, volume=400_000.0),
            "MICRO": _make_ohlcv_df(n=5, end_date=AS_OF, start_price=2.0, volume=200_000.0),
            "IRMD": _make_ohlcv_df(n=5, end_date=AS_OF, start_price=80.0, volume=300_000.0),
            "ILLIQ": _make_ohlcv_df(n=5, end_date=AS_OF, start_price=8.0, volume=5_000.0),
        }
        snap = gate.validate_batch(
            raw_bars=raw,
            expected_symbols=list(raw.keys()),
            as_of_session=AS_OF,
            expected_adjustment_mode="auto_adjusted",
            provider="test",
            stage="stage_a",
        )
        meta = {
            "LARGE": {"market_cap": "50000000000", "exchange": "NASDAQ"},
            "MID": {"market_cap": "5000000000", "exchange": "NYSE"},
            "MICRO": {"market_cap": "120000000", "exchange": "NASDAQ"},
            "IRMD": {"market_cap": "1000000000", "exchange": "NASDAQ"},
            "ILLIQ": {"exchange": "NASDAQ"},
        }
        mc_enabled_cfg = replace(MICROCAP_FLAG_CONFIG, enabled=True)
        clf = ThreeTierUniverseClassifier(
            large_cap_profile=LargeCapValueProfile(LARGE_CAP_VALUE_CONFIG),
            midcap_profile=MidcapGrowthProfile(MIDCAP_GROWTH_CONFIG),
            microcap_flag_profile=MicrocapFlagProfile(mc_enabled_cfg),
        )
        res = clf.classify(snap, universe_metadata=meta)
        self.assertEqual(res.large_cap_symbols, ("LARGE",))
        self.assertEqual(res.midcap_symbols, ("MID",))
        self.assertEqual(res.microcap_flag_symbols, ("MICRO",))
        self.assertIn("IRMD", res.rejected)
        self.assertIn("ILLIQ", res.rejected)

    def test_large_cap_deep_value_hits_quality_stock_and_rejects_value_trap(self) -> None:
        strat = LargeCapDeepValueStrategy()
        df = _make_large_cap_deep_value_df(260)
        view, feats = _enrich_view(df, "BIGV", LARGE_CAP_VALUE_PROFILE, strat.manifest.required_features)

        good_fund = FundamentalSnapshot(
            symbol="BIGV",
            market_cap=85_000_000_000.0,
            rev_growth=0.08,
            roe=0.22,
            op_margin=0.24,
            fcf=8_000_000_000.0,
            sector="Technology",
        )
        dec_ok = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=LARGE_CAP_VALUE_PROFILE,
                symbol="BIGV",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                fundamentals=good_fund,
            )
        )
        self.assertTrue(dec_ok.matched, dec_ok.rejection_reasons)
        self.assertEqual(dec_ok.setup_type, "deep_value_ma200_reclaim")
        self.assertIsNotNone(dec_ok.initial_stop)
        self.assertLessEqual(dec_ok.initial_stop, dec_ok.invalidation_level)

        trap_fund = FundamentalSnapshot(
            symbol="BIGV",
            market_cap=85_000_000_000.0,
            rev_growth=-0.02,
            roe=0.15,
            op_margin=0.12,
            fcf=-500_000_000.0,
        )
        dec_trap = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=LARGE_CAP_VALUE_PROFILE,
                symbol="BIGV",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                fundamentals=trap_fund,
            )
        )
        self.assertFalse(dec_trap.matched)
        self.assertIn("NON_POSITIVE_FCF", dec_trap.rejection_reasons)

        small_fund = FundamentalSnapshot(
            symbol="BIGV",
            market_cap=1_000_000_000.0,
            rev_growth=0.10,
            roe=0.20,
            op_margin=0.20,
            fcf=100_000_000.0,
        )
        dec_small = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=LARGE_CAP_VALUE_PROFILE,
                symbol="BIGV",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                fundamentals=small_fund,
            )
        )
        self.assertFalse(dec_small.matched)
        self.assertIn("MARKET_CAP_BELOW_LARGE_CAP", dec_small.rejection_reasons)

    def test_large_cap_macd_divergence_hits_and_validates_quality(self) -> None:
        strat = LargeCapMacdDivergenceStrategy()
        df = _make_large_cap_macd_div_df(260)
        view, feats = _enrich_view(df, "BLUEM", LARGE_CAP_VALUE_PROFILE, strat.manifest.required_features)
        good_fund = FundamentalSnapshot(
            symbol="BLUEM",
            market_cap=120_000_000_000.0,
            rev_growth=0.06,
            roe=0.18,
            op_margin=0.19,
            fcf=12_000_000_000.0,
        )
        dec = strat.evaluate_setup(
            DailyStrategyContext(
                profile_id=LARGE_CAP_VALUE_PROFILE,
                symbol="BLUEM",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                fundamentals=good_fund,
            )
        )
        self.assertTrue(dec.matched, dec.rejection_reasons)
        self.assertEqual(dec.setup_type, "large_cap_macd_div")
        self.assertLessEqual(dec.initial_stop, dec.invalidation_level)

    def test_midcap_vcp_and_rs_strategies_and_earnings_pillars(self) -> None:
        vcp = MidcapVcpBreakoutStrategy()
        rs_s2 = MidcapRsStage2BreakoutStrategy()
        df = _make_midcap_vcp_df(260)
        mctx = _make_regime_result("bull_attack").to_market_context()
        view, feats = _enrich_view(
            df,
            "SUPERM",
            MIDCAP_GROWTH_PROFILE,
            vcp.manifest.required_features | rs_s2.manifest.required_features,
            market_context=mctx,
        )

        strong_fund = FundamentalSnapshot(
            symbol="SUPERM",
            market_cap=6_500_000_000.0,
            rev_growth=0.28,
            eps_growth=0.35,
            forward_eps=4.20,
            trailing_eps=3.10,
            roe=0.18,
            op_margin=0.14,
            fcf=250_000_000.0,
            sector="Technology",
        )
        for strat in (vcp, rs_s2):
            dec = strat.evaluate_setup(
                DailyStrategyContext(
                    profile_id=MIDCAP_GROWTH_PROFILE,
                    symbol="SUPERM",
                    as_of_session=AS_OF,
                    bars=view,
                    features=feats,
                    market_context=mctx,
                    fundamentals=strong_fund,
                )
            )
            self.assertTrue(dec.matched, f"{strat.manifest.strategy_id} failed: {dec.rejection_reasons}")
            self.assertLessEqual(dec.initial_stop, dec.invalidation_level)

        missing_fund = FundamentalSnapshot(
            symbol="SUPERM",
            market_cap=6_500_000_000.0,
            rev_growth=0.25,
            eps_growth=None,
            forward_eps=None,
            trailing_eps=None,
        )
        dec_miss = vcp.evaluate_setup(
            DailyStrategyContext(
                profile_id=MIDCAP_GROWTH_PROFILE,
                symbol="SUPERM",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                market_context=mctx,
                fundamentals=missing_fund,
            )
        )
        self.assertFalse(dec_miss.matched)
        self.assertTrue(any(r.startswith("MISSING_FUNDAMENTAL_FIELD:") for r in dec_miss.rejection_reasons))

        weak_fund = FundamentalSnapshot(
            symbol="SUPERM",
            market_cap=6_500_000_000.0,
            rev_growth=0.20,
            eps_growth=0.02,
            earnings_quarterly_growth=0.01,
            forward_eps=2.0,
            trailing_eps=2.5,
            roe=0.05,
            op_margin=0.01,
            fcf=-10_000_000.0,
        )
        dec_weak = vcp.evaluate_setup(
            DailyStrategyContext(
                profile_id=MIDCAP_GROWTH_PROFILE,
                symbol="SUPERM",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                market_context=mctx,
                fundamentals=weak_fund,
            )
        )
        self.assertFalse(dec_weak.matched)
        self.assertIn("INSUFFICIENT_EARNINGS_IMPROVEMENT_PILLARS", dec_weak.rejection_reasons)

    def test_microcap_post_surge_flag_hits_and_enforces_fail_closed(self) -> None:
        df = _make_microcap_flag_df(35)
        strat_strict = MicrocapPostSurgeFlagStrategy(require_risk_snapshot=True)
        strat_adv = MicrocapPostSurgeFlagStrategy(require_risk_snapshot=False)
        view, feats = _enrich_view(df, "MFLG", MICROCAP_FLAG_PROFILE, strat_strict.manifest.required_features)

        dec_fc = strat_strict.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_FLAG_PROFILE,
                symbol="MFLG",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                microcap_risk=None,
            )
        )
        self.assertFalse(dec_fc.matched)
        self.assertIn("MICROCAP_RISK_INCOMPLETE:ALL", dec_fc.rejection_reasons)

        ok_risk = MicrocapRiskSnapshot(
            symbol="MFLG",
            bid_ask_spread_pct=1.2,
            free_float=8_000_000.0,
            has_recent_dilution=False,
            has_recent_reverse_split=False,
            is_halted=False,
            upcoming_event=False,
            observed_at=datetime(2026, 12, 16, 21, 0, tzinfo=timezone.utc),
        )
        dec_ok = strat_strict.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_FLAG_PROFILE,
                symbol="MFLG",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                microcap_risk=ok_risk,
            )
        )
        self.assertTrue(dec_ok.matched, dec_ok.rejection_reasons)
        self.assertLessEqual(dec_ok.initial_stop, dec_ok.invalidation_level)

        dec_adv = strat_adv.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_FLAG_PROFILE,
                symbol="MFLG",
                as_of_session=AS_OF,
                bars=view,
                features=feats,
                microcap_risk=None,
            )
        )
        self.assertTrue(dec_adv.matched, dec_adv.rejection_reasons)
        self.assertTrue(any(e.name == "risk_data_status" and e.value == "unverified" for e in dec_adv.evidence))

        # 阴跌仙股（无脉冲暴涨）严禁被旗形策略命中
        dip_df = _make_ohlcv_df(n=35, end_date=AS_OF, closes=np.linspace(3.0, 1.5, 35), volume=300_000.0)
        dip_view, dip_feats = _enrich_view(dip_df, "DIPX", MICROCAP_FLAG_PROFILE, strat_adv.manifest.required_features)
        dec_dip = strat_adv.evaluate_setup(
            DailyStrategyContext(
                profile_id=MICROCAP_FLAG_PROFILE,
                symbol="DIPX",
                as_of_session=AS_OF,
                bars=dip_view,
                features=dip_feats,
            )
        )
        self.assertFalse(dec_dip.matched)

    def test_regime_and_earnings_gates_for_three_profiles(self) -> None:
        gate = StandardRiskGate(earnings_blackout_days=2)
        lc_dec = StrategyDecision(
            strategy_id="large_cap_deep_value",
            strategy_version="3.0.0",
            profile_id=LARGE_CAP_VALUE_PROFILE,
            family="large_cap_value",
            symbol="BIGV",
            as_of_session=AS_OF,
            matched=True,
            total_score=72.0,
            entry_reference=98.5,
            invalidation_level=94.0,
            initial_stop=90.0,
        )
        mc_dec = StrategyDecision(
            strategy_id="midcap_vcp_breakout",
            strategy_version="3.0.0",
            profile_id=MIDCAP_GROWTH_PROFILE,
            family="midcap_vcp",
            symbol="SUPERM",
            as_of_session=AS_OF,
            matched=True,
            total_score=78.0,
            entry_reference=86.5,
            invalidation_level=82.0,
            initial_stop=80.0,
        )

        for reg_id in ("pullback_accumulation", "bear_defensive"):
            ctx = _make_regime_result(reg_id).to_market_context()
            passed, rejected = gate.filter_decisions([lc_dec, mc_dec], market_context=ctx)
            self.assertEqual([d.symbol for d in passed], ["BIGV"])
            self.assertEqual([d.symbol for d in rejected], ["SUPERM"])

        bull_ctx = _make_regime_result("bull_attack").to_market_context()
        near_event = {
            "SUPERM": EventSnapshot(
                symbol="SUPERM",
                status="upcoming",
                next_earnings_date=date(2026, 12, 18),
                session_timing="after_market",
            )
        }
        passed, rejected = gate.filter_decisions(
            [lc_dec, mc_dec],
            market_context=bull_ctx,
            events=near_event,
        )
        self.assertEqual([d.symbol for d in passed], ["BIGV"])
        self.assertEqual([d.symbol for d in rejected], ["SUPERM"])
        self.assertTrue(any("EARNINGS_EVENT_BLACKOUT" in r for r in rejected[0].rejection_reasons))

    def test_end_to_end_three_tier_orchestrator_formatter_and_ai_isolation(self) -> None:
        """端到端三层级 Orchestrator：验证三池完全隔离输出、Formatter 三区渲染与 AI 隔离微盘候选。"""
        data_by_symbol = {
            "BIGV": _make_large_cap_deep_value_df(265),
            "SUPERM": _make_midcap_vcp_df(265),
            "MFLG": _make_microcap_flag_df(40),
            "IRMD": _make_large_cap_deep_value_df(265),
        }
        metadata = {
            "BIGV": {"market_cap": "85000000000", "exchange": "NASDAQ", "sector": "Technology"},
            "SUPERM": {"market_cap": "6500000000", "exchange": "NYSE", "sector": "Software"},
            "MFLG": {"market_cap": "120000000", "exchange": "NASDAQ", "sector": "Biotech"},
            "IRMD": {"market_cap": "1000000000", "exchange": "NASDAQ", "sector": "Health Care"},
        }
        fund_map = {
            "BIGV": FundamentalSnapshot(
                symbol="BIGV",
                market_cap=85_000_000_000.0,
                rev_growth=0.08,
                roe=0.22,
                op_margin=0.24,
                fcf=8_000_000_000.0,
                sector="Technology",
            ),
            "SUPERM": FundamentalSnapshot(
                symbol="SUPERM",
                market_cap=6_500_000_000.0,
                rev_growth=0.28,
                eps_growth=0.35,
                forward_eps=4.20,
                trailing_eps=3.10,
                roe=0.18,
                op_margin=0.14,
                fcf=250_000_000.0,
                sector="Software",
            ),
        }
        ev_map = {
            "SUPERM": EventSnapshot(
                symbol="SUPERM",
                status="checked_clear",
                next_earnings_date=date(2027, 2, 15),
            )
        }
        budget = RequestBudget()
        ds = FixtureDataSource(data_by_symbol, budget=budget)
        mc_cfg = MICROCAP_FLAG_CONFIG.__class__(
            **{**MICROCAP_FLAG_CONFIG.__dict__, "enabled": True, "advisory_mode": True}
        )
        orch = ScanOrchestrator(
            datasource=ds,
            large_cap_strategies=[LargeCapDeepValueStrategy(), LargeCapMacdDivergenceStrategy()],
            midcap_strategies=[MidcapVcpBreakoutStrategy(), MidcapRsStage2BreakoutStrategy()],
            microcap_flag_strategies=[MicrocapPostSurgeFlagStrategy(require_risk_snapshot=False)],
            fundamentals_provider=_StubFundamentalsProvider(fund_map),  # type: ignore[arg-type]
            event_provider=_StubEventProvider(ev_map),  # type: ignore[arg-type]
            microcap_risk_provider=_StubMicrocapRiskProvider({}),  # type: ignore[arg-type]
            universe_fetcher=lambda: UniverseCleanReport(
                initial_count=len(data_by_symbol),
                symbols=tuple(data_by_symbol.keys()),
                metadata=metadata,
            ),
            large_cap_profile_config=LARGE_CAP_VALUE_CONFIG,
            midcap_profile_config=MIDCAP_GROWTH_CONFIG,
            microcap_flag_profile_config=mc_cfg,
            budget=budget,
            max_workers=2,
        )
        report = orch.run(
            observed_at=datetime(2026, 12, 16, 22, 0, tzinfo=timezone.utc),
            market_regime_override=_make_regime_result("bull_attack"),
        )

        self.assertTrue(report.is_three_tier)
        self.assertEqual([c.symbol for c in report.large_cap_candidates], ["BIGV"])
        self.assertEqual([c.symbol for c in report.midcap_candidates], ["SUPERM"])
        self.assertEqual([c.symbol for c in report.microcap_candidates], ["MFLG"])
        self.assertNotIn("IRMD", [c.symbol for c in report.standard_candidates])

        html_out = format_report_html(report)
        text_out = format_report_text(report)
        self.assertIn("Profile 1：大市值核心低价区", html_out)
        self.assertIn("Profile 2：中市值超级成长主升期", html_out)
        self.assertIn("Profile 3：微盘强势旗形观察区", html_out)
        self.assertIn("BIGV", html_out)
        self.assertIn("SUPERM", html_out)
        self.assertIn("MFLG", html_out)
        self.assertIn("Profile 1：大市值核心低价区", text_out)
        self.assertIn("Profile 2：中市值超级成长主升期", text_out)
        self.assertIn("Profile 3：微盘强势旗形观察区", text_out)

        ai_ctx = format_context_for_ai(
            list(report.standard_candidates) + list(report.microcap_candidates),
            market_regime=report.market_regime,
            market_context=report.market_context,
        )
        self.assertIn("BIGV", ai_ctx)
        self.assertIn("SUPERM", ai_ctx)
        self.assertNotIn("MFLG", ai_ctx)
        self.assertIn("大市值核心低价区", ai_ctx)
        self.assertIn("中市值超级成长主升", ai_ctx)


if __name__ == "__main__":
    unittest.main()
