from dataclasses import replace
from datetime import date
import unittest
import pandas as pd

from scanner.config.universe_profiles import (
    MICROCAP_EXPERIMENTAL_CONFIG,
    STANDARD_EQUITY_CONFIG,
)
from scanner.data_quality import DataQualityGate
from scanner.profiles.microcap_experimental import MicrocapExperimentalProfile
from scanner.profiles.standard_equity import StandardEquityProfile
from scanner.stock_universe import clean_nasdaq_symbols_detailed
from scanner.universe_classifier import UniverseClassifier
from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at


class TestUniverseCleaningAndClassifier(unittest.TestCase):
    def test_legal_five_letter_symbols_preserved_and_derivatives_dropped(self):
        """B03 / M03: GOOGL、BATRK、FWONK 必须被保留；权证、Unit、Right、Notes 与 Test Issue 被剔除且带 drop_reason。"""
        df = pd.DataFrame(
            [
                {"Symbol": "GOOGL", "Security Name": "Alphabet Inc. - Class A Common Stock", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "BATRK", "Security Name": "Atlanta Braves Holdings, Inc. - Series C Common Stock", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "FWONK", "Security Name": "Formula One Group - Series C Liberty Formula One Common Stock", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "AAPL", "Security Name": "Apple Inc. - Common Stock", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "BNCWZ", "Security Name": "BNB Standard Corporation - Warrants", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "WHLRL", "Security Name": "Wheeler REIT - 7.00% Subordinated Convertible Notes due 2031", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "ACMEU", "Security Name": "ACME Acquisition Corp - Units", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "ACMER", "Security Name": "ACME Acquisition Corp - Rights", "Test Issue": "N", "ETF": "N", "NextShares": "N"},
                {"Symbol": "ZZZTT", "Security Name": "Nasdaq Test Stock", "Test Issue": "Y", "ETF": "N", "NextShares": "N"},
                {"Symbol": "QQQ", "Security Name": "Invesco QQQ Trust", "Test Issue": "N", "ETF": "Y", "NextShares": "N"},
            ]
        )

        report = clean_nasdaq_symbols_detailed(df, include_etfs=False)
        for legal in ("GOOGL", "BATRK", "FWONK", "AAPL"):
            self.assertIn(legal, report.symbols)
        for bad in ("BNCWZ", "WHLRL", "ACMEU", "ACMER", "ZZZTT", "QQQ"):
            self.assertNotIn(bad, report.symbols)

        self.assertGreater(report.drop_counts.get("SECURITY_NAME:WARRANT", 0), 0)
        self.assertGreater(report.drop_counts.get("TEST_ISSUE", 0), 0)
        self.assertGreater(report.drop_counts.get("ETF", 0), 0)

    def test_universe_classifier_is_mutually_exclusive_and_requires_quality_gate(self):
        """M07 / A13: 分流发生在共同质量校验之后，每只股票最多进入一个 Profile；默认关闭 microcap。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 5)
        raw_bars = {
            "STD1": make_ohlcv_df(dates, [100.0] * 5, volumes=[500_000.0] * 5),  # $50M -> standard
            "PENNY1": make_ohlcv_df(dates, [1.20] * 5, volumes=[500_000.0] * 5),  # $600K, $1.20 -> microcap if enabled
            "TINY1": make_ohlcv_df(dates, [0.10] * 5, volumes=[100_000.0] * 5),  # $10K -> rejected
        }
        gate = DataQualityGate()
        snap = gate.validate_batch(
            raw_bars,
            expected_symbols=list(raw_bars.keys()),
            as_of_session=as_of,
            expected_adjustment_mode="auto_adjusted",
        )

        # 默认关闭 microcap
        cls_default = UniverseClassifier(
            standard_profile=StandardEquityProfile(STANDARD_EQUITY_CONFIG),
            microcap_profile=MicrocapExperimentalProfile(MICROCAP_EXPERIMENTAL_CONFIG),
        )
        res_def = cls_default.classify(snap)
        self.assertEqual(res_def.standard_symbols, ("STD1",))
        self.assertEqual(res_def.microcap_symbols, ())
        self.assertIn("PENNY1", res_def.rejected)
        self.assertIn("TINY1", res_def.rejected)

        # 显式开启 microcap：依然严格互斥
        cls_mc = UniverseClassifier(
            standard_profile=StandardEquityProfile(STANDARD_EQUITY_CONFIG),
            microcap_profile=MicrocapExperimentalProfile(
                replace(MICROCAP_EXPERIMENTAL_CONFIG, enabled=True)
            ),
        )
        res_mc = cls_mc.classify(snap)
        self.assertEqual(res_mc.standard_symbols, ("STD1",))
        self.assertEqual(res_mc.microcap_symbols, ("PENNY1",))
        self.assertIn("TINY1", res_mc.rejected)
        self.assertTrue(set(res_mc.standard_symbols).isdisjoint(set(res_mc.microcap_symbols)))

        # A13 负向测试：禁止绕过 MarketDataSnapshot 直接传原始字典
        with self.assertRaises(TypeError):
            cls_default.classify(raw_bars)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
