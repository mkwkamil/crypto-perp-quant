import argparse
import json
from pathlib import Path

import polars as pl

from src.optimizer import WalkForwardOptimizer
from src.research import MicrostructureResearchEngine


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX HFT Phase 4: Walk-Forward Strategy Optimizer with Realistic Maker Fills & Fees"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    parser.add_argument(
        "--train-ratio",
        type=float,
        default=0.7,
        help="Fraction of dataset used for In-Sample training",
    )
    parser.add_argument(
        "--maker-fee-bps",
        type=float,
        default=2.0,
        help="Maker fee in bps per leg (default 2.0 bps for OKX VIP0)",
    )
    parser.add_argument(
        "--latency-ms",
        type=int,
        default=150,
        help="Simulated execution latency in milliseconds",
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=15,
        help="Number of top parameter sets to display",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_width_chars(240)
    pl.Config.set_tbl_rows(args.top_n)

    research = MicrostructureResearchEngine(data_dir=args.data_dir)
    df = research.build_synchronized_dataset()

    if len(df) < 50:
        print("\n[WARN] Not enough ticks for walk-forward optimization yet.")
        return

    optimizer = WalkForwardOptimizer(
        train_ratio=args.train_ratio,
        maker_fee_bps=args.maker_fee_bps,
        execution_latency_ms=args.latency_ms,
        strict_maker_fill=True,
    )
    train_df, test_df = optimizer.split_dataset(df)

    print(
        f"\n================ WALK-FORWARD OPTIMIZATION "
        f"(Total Ticks={len(df)} | In-Sample={len(train_df)} | Out-of-Sample={len(test_df)} "
        f"| MakerFee={args.maker_fee_bps}bps | StrictMakerFill=True) ================"
    )

    leaderboard = optimizer.run_grid_search(df)
    if leaderboard.is_empty():
        print("[WARN] No parameter combinations produced sufficient trades yet.")
        return

    print(f"\n=== TOP {args.top_n} ROBUST STRATEGIES (NET OF {args.maker_fee_bps} BPS MAKER FEES) ===")
    print(leaderboard.head(args.top_n))

    best = leaderboard.row(0, named=True)
    best_cfg_path = Path("best_strategy_config.json")
    best_payload = {
        "family": best["family"],
        "imb_threshold": best["imb_th"],
        "flow_threshold": best["flow_th"],
        "tp_bps": best["tp_bps"],
        "sl_bps": best["sl_bps"],
        "max_hold_ms": best["hold_s"] * 1000,
        "maker_fee_bps": args.maker_fee_bps,
        "is_net_bps": best["is_net_bps"],
        "oos_net_bps": best["oos_net_bps"],
        "total_gross_bps": best["gross_bps"],
        "total_fees_bps": best["fees_bps"],
        "total_net_bps": best["net_bps"],
        "total_net_usd": best["net_usd"],
        "total_pf": best["pf"],
        "total_sharpe": best["sharpe"],
    }
    best_cfg_path.write_text(json.dumps(best_payload, indent=2), encoding="utf-8")
    print(f"\n[SAVED BEST CONFIG] -> {best_cfg_path}: {best_payload}")


if __name__ == "__main__":
    main()
