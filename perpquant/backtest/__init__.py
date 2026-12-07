"""Walk-Forward & bar-by-bar backtesting engine with OKX Taker fees and 8h funding accounting."""

from .costs import (
    COST_FLAT_10BPS,
    COST_FLAT_15BPS,
    COST_FUNDING_HAIRCUT_20,
    COST_LIQUIDITY_TIERED,
    COST_STRESS_COMBINED,
    CostModel,
    attach_one_way_cost_bps,
)
from .engine import (
    DISCOVERY_END_MS,
    DISCOVERY_START_MS,
    BacktestResult,
    prepare_backtest_panel,
    run_backtest,
    run_backtest_from_prepared,
)
from .metrics import compute_backtest_metrics, evaluate_kill_criteria
from .portfolio import (
    StrategyConfig,
    apply_no_trade_buffer,
    attach_strategy_signal,
    compute_neutral_weights,
    default_strategies,
)

__all__ = [
    "COST_FLAT_10BPS",
    "COST_FLAT_15BPS",
    "COST_FUNDING_HAIRCUT_20",
    "COST_LIQUIDITY_TIERED",
    "COST_STRESS_COMBINED",
    "CostModel",
    "DISCOVERY_END_MS",
    "DISCOVERY_START_MS",
    "BacktestResult",
    "StrategyConfig",
    "apply_no_trade_buffer",
    "attach_one_way_cost_bps",
    "attach_strategy_signal",
    "compute_backtest_metrics",
    "compute_neutral_weights",
    "default_strategies",
    "evaluate_kill_criteria",
    "prepare_backtest_panel",
    "run_backtest",
    "run_backtest_from_prepared",
]
