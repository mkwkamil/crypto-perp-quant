import argparse
from dataclasses import asdict
from pathlib import Path
from typing import List

import polars as pl

from src.research import MicrostructureResearchEngine
from src.strategy import (
    STRATEGIES,
    ExecutionConfig,
    HFTBacktestEngine,
    TradeRecord,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX HFT Phase 3: Realistic Maker/Taker Strategy Backtester"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    parser.add_argument(
        "--mode",
        type=str,
        default="MAKER",
        choices=["MAKER", "TAKER"],
        help="Order execution mode",
    )
    parser.add_argument(
        "--maker-fee-bps",
        type=float,
        default=2.0,
        help="Maker fee in bps per leg (2.0 bps = standard OKX VIP0)",
    )
    parser.add_argument(
        "--taker-fee-bps",
        type=float,
        default=5.0,
        help="Taker fee in bps per leg (5.0 bps = standard OKX VIP0)",
    )
    parser.add_argument(
        "--latency-ms",
        type=int,
        default=150,
        help="Simulated order execution latency in milliseconds",
    )
    parser.add_argument(
        "--tp-bps",
        type=float,
        default=18.0,
        help="Take Profit target in basis points",
    )
    parser.add_argument(
        "--sl-bps",
        type=float,
        default=25.0,
        help="Stop Loss threshold in basis points",
    )
    parser.add_argument(
        "--max-hold-ms",
        type=int,
        default=600000,
        help="Maximum holding time in milliseconds",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_width_chars(240)
    pl.Config.set_tbl_rows(50)

    research = MicrostructureResearchEngine(data_dir=args.data_dir)
    df = research.build_synchronized_dataset()

    if df.is_empty():
        print("\n[WARN] Dataset is empty. Let main.py collect data first.")
        return

    exec_cfg = ExecutionConfig(
        mode=args.mode,
        maker_fee_bps=args.maker_fee_bps,
        taker_fee_bps=args.taker_fee_bps,
        execution_latency_ms=args.latency_ms,
        strict_maker_fill=True,
        tp_bps=args.tp_bps,
        sl_bps=args.sl_bps,
        max_hold_ms=args.max_hold_ms,
    )
    backtester = HFTBacktestEngine(exec_cfg)

    summaries = []
    all_trades: List[TradeRecord] = []

    for strat_name in STRATEGIES:
        trades = backtester.simulate_strategy(df, strat_name)
        all_trades.extend(trades)
        summaries.append(backtester.summarize_trades(strat_name, trades, exec_cfg.mode))

    summary_df = pl.DataFrame(summaries)
    print(
        f"\n================ REALISTIC HFT BACKTEST REPORT "
        f"(Ticks={len(df)} | Mode={exec_cfg.mode} | MakerFee={exec_cfg.maker_fee_bps}bps "
        f"| StrictMakerFill=True | Latency={exec_cfg.execution_latency_ms}ms "
        f"| TP={exec_cfg.tp_bps}bps | SL={exec_cfg.sl_bps}bps) ================"
    )
    print(summary_df)

    if all_trades:
        trades_df = pl.DataFrame([asdict(t) for t in all_trades])
        print("\n=== SAMPLE EXECUTED TRADES (LAST 15) ===")
        print(trades_df.tail(15))

        active_strats = summary_df.filter(pl.col("trades") > 0).sort(
            "net_bps", descending=True
        )
        best_strat = (
            active_strats["strategy"][0]
            if len(active_strats) > 0
            else "Institutional_Ensemble_Alpha"
        )
        lat_df = HFTBacktestEngine.run_latency_sensitivity(
            df=df,
            strategy_name=best_strat,
            base_config=exec_cfg,
            latencies_ms=[50, 150, 300, 500, 1000],
        )
        print(f"\n=== LATENCY DECAY SENSITIVITY ANALYSIS [{best_strat}] ===")
        print(
            lat_df.select(
                [
                    "strategy",
                    "exec_latency_ms",
                    "trades",
                    "win_rate_pct",
                    "gross_bps",
                    "fees_bps",
                    "net_bps",
                    "net_usd",
                    "profit_factor",
                ]
            )
        )


if __name__ == "__main__":
    main()
