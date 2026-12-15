import ast
from datetime import date
import os
from pathlib import Path
import unittest

from scanner.data_contract import ReadOnlyBarView
from scanner.formatter import _validate_candidate_for_output
from scanner.models.decision import Evidence, StrategyDecision, StrategyManifest
from scanner.models.profile import STANDARD_EQUITY_PROFILE
from scanner.models.setup import DailyStrategyContext
from scanner.ranking import CandidateScore
from scanner.strategy_guide import STRATEGY_PLAYBOOKS
from scanner.strategy_host import StrategyHost
from strategy.base import BaseStrategy
from tests.fixtures.market_data.generators import make_ohlcv_df, trading_dates_ending_at


FORBIDDEN_STRATEGY_IMPORTS = {
    "yfinance",
    "requests",
    "urllib",
    "http",
    "smtplib",
    "socket",
    "subprocess",
    "json",
    "os",
    "pathlib",
    "shutil",
}


class _CrashingStrategy(BaseStrategy):
    def __init__(self) -> None:
        self.manifest = StrategyManifest(
            strategy_id="crashing_test_strategy",
            version="1.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="test_crash",
            minimum_history_days=5,
            preferred_history_days=5,
            required_features=frozenset({"Close"}),
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        raise RuntimeError("Simulated strategy failure")


class _HealthyStrategy(BaseStrategy):
    def __init__(self) -> None:
        self.manifest = StrategyManifest(
            strategy_id="healthy_test_strategy",
            version="1.0.0",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="test_ok",
            minimum_history_days=5,
            preferred_history_days=5,
            required_features=frozenset({"Close"}),
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        c = float(context.bars.last_row()["Close"])
        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version=self.manifest.version,
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=True,
            total_score=80.0,
            entry_reference=c,
            invalidation_level=c * 0.96,
            initial_stop=c * 0.95,
            risk_per_share=c * 0.05,
            stop_basis="Test structural stop",
            evidence=(Evidence("test_ev", 1.0, "verified"),),
        )


class _UntraceableStrategy(BaseStrategy):
    def __init__(self) -> None:
        self.manifest = StrategyManifest(
            strategy_id="untraceable_strategy",
            version="",
            profile_id=STANDARD_EQUITY_PROFILE,
            family="test_bad",
            minimum_history_days=5,
            preferred_history_days=5,
            required_features=frozenset({"Close"}),
        )

    def evaluate_setup(self, context: DailyStrategyContext) -> StrategyDecision:
        return StrategyDecision(
            strategy_id=self.manifest.strategy_id,
            strategy_version="",
            profile_id=self.manifest.profile_id,
            family=self.manifest.family,
            symbol=context.symbol,
            as_of_session=context.as_of_session,
            matched=True,
            total_score=99.0,
            entry_reference=100.0,
            invalidation_level=None,
            initial_stop=None,
            evidence=(),
        )


class TestStrategyIsolationAndContracts(unittest.TestCase):
    def test_a04_no_io_or_network_imports_in_strategy_package(self):
        """A04: 扫描 strategy/ 下所有源码，禁止 import yfinance/requests/文件与网络 I/O API，禁止策略间互导。"""
        strategy_root = Path(__file__).resolve().parents[1] / "strategy"
        py_files = list(strategy_root.rglob("*.py"))
        self.assertGreater(len(py_files), 0)

        for path in py_files:
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))

            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        top = alias.name.split(".")[0]
                        self.assertNotIn(
                            top,
                            FORBIDDEN_STRATEGY_IMPORTS,
                            f"Forbidden I/O import '{alias.name}' found in {path}",
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    top = node.module.split(".")[0]
                    self.assertNotIn(
                        top,
                        FORBIDDEN_STRATEGY_IMPORTS,
                        f"Forbidden I/O import from '{node.module}' found in {path}",
                    )
                    # 策略包内仅允许从 strategy.base 导入（__init__.py 导出除外）
                    if path.name != "__init__.py" and top == "strategy":
                        self.assertEqual(
                            node.module,
                            "strategy.base",
                            f"Cross-strategy import '{node.module}' forbidden in {path}",
                        )
                elif isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name) and node.func.id == "open":
                        self.fail(f"Forbidden open() file I/O call in {path}")

    def test_a11_strategy_exception_isolated_without_dropping_other_strategies(self):
        """A11: 单个策略抛异常时仅记录 STRATEGY_ERROR，其他策略结果不丢失。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 10)
        df = make_ohlcv_df(dates, [100.0 + i for i in range(10)])
        view = ReadOnlyBarView(df, symbol="AAPL", as_of_session=as_of)
        ctx = DailyStrategyContext(
            profile_id=STANDARD_EQUITY_PROFILE,
            symbol="AAPL",
            as_of_session=as_of,
            bars=view,
        )

        host = StrategyHost(STANDARD_EQUITY_PROFILE, [_CrashingStrategy(), _HealthyStrategy()])
        res = host.evaluate_symbol(ctx)

        self.assertEqual(len(res.decisions), 1)
        self.assertEqual(res.decisions[0].strategy_id, "healthy_test_strategy")
        self.assertTrue(res.decisions[0].matched)
        self.assertEqual(len(res.errors), 1)
        self.assertEqual(res.errors[0].code, "STRATEGY_ERROR")

    def test_a12_untraceable_decision_rejected_by_host_and_formatter(self):
        """A12 / M17: 缺 strategy_version/evidence/结构止损的结果无法通过 StrategyHost 和 Formatter。"""
        as_of = date(2026, 12, 14)
        dates = trading_dates_ending_at(as_of, 10)
        df = make_ohlcv_df(dates, [100.0 + i for i in range(10)])
        view = ReadOnlyBarView(df, symbol="AAPL", as_of_session=as_of)
        ctx = DailyStrategyContext(
            profile_id=STANDARD_EQUITY_PROFILE,
            symbol="AAPL",
            as_of_session=as_of,
            bars=view,
        )

        host = StrategyHost(STANDARD_EQUITY_PROFILE, [_UntraceableStrategy()])
        res = host.evaluate_symbol(ctx)
        self.assertEqual(len(res.decisions), 0)
        self.assertEqual(len(res.errors), 1)
        self.assertEqual(res.errors[0].code, "DECISION_TRACEABILITY_VIOLATION")

        # Formatter 同样拒绝缺少 evidence 的 CandidateScore
        bad_cand = CandidateScore(
            profile_id=STANDARD_EQUITY_PROFILE,
            symbol="AAPL",
            as_of_session=as_of,
            total_score=80.0,
            primary_strategy_id="momentum_breakout",
            primary_family="momentum_breakout",
            primary_setup_type="52w",
            matched_strategy_ids=("momentum_breakout",),
            matched_families=("momentum_breakout",),
            matched_decisions=(),
            entry_reference=100.0,
            invalidation_level=96.0,
            initial_stop=95.0,
            target_price=110.0,
            risk_per_share=5.0,
            stop_basis="test",
            history_quality="full",
            trigger_status="eod_setup",
            evidence=(),
        )
        with self.assertRaises(ValueError):
            _validate_candidate_for_output(bad_cand, STANDARD_EQUITY_PROFILE)

    def test_m08_no_unverified_winrate_claims_in_strategy_guide(self):
        """B14 / M08: 策略手册中不得出现未经回测产物验证的 65.6% / 67.5% / 3.66:1 / +140% 等实测声明。"""
        forbidden_claims = ("65.6%", "67.5%", "3.66:1", "140%", "实测胜率", "实测 T+20")
        for key, pb in STRATEGY_PLAYBOOKS.items():
            blob = " ".join(pb.values())
            for claim in forbidden_claims:
                self.assertNotIn(
                    claim,
                    blob,
                    f"Unverified performance claim '{claim}' still present in playbook '{key}'",
                )


if __name__ == "__main__":
    unittest.main()
