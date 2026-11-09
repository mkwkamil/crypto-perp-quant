import argparse
from pathlib import Path

import polars as pl

from src.features import OfflineFeatureAnalyzer


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="OKX Offline Microstructure & CVD Analyzer")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to partitioned Parquet data directory",
    )
    parser.add_argument(
        "--bar-ms",
        type=int,
        default=1000,
        help="Bar aggregation interval in milliseconds",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=20,
        help="Number of rows to display in terminal",
    )
    return parser.parse_args()


def run_analysis(data_dir: Path, bar_ms: int, rows: int) -> None:
    pl.Config.set_tbl_cols(18)
    pl.Config.set_tbl_width_chars(200)
    pl.Config.set_tbl_rows(rows)

    trades_files = list((data_dir / "stream=trades").rglob("*.parquet"))
    signals_files = list((data_dir / "stream=signals").rglob("*.parquet"))
    ob_files = list((data_dir / "stream=orderbook").rglob("*.parquet"))

    print(
        f"\n[DATASET SUMMARY] trades_files={len(trades_files)} "
        f"| orderbook_files={len(ob_files)} "
        f"| signals_files={len(signals_files)}"
    )

    if trades_files:
        cvd_bars = OfflineFeatureAnalyzer.build_cvd_bars(
            data_dir=data_dir, bar_interval_ms=bar_ms
        )
        print(f"\n=== OFFLINE CVD & VWAP BARS ({bar_ms}ms) | Total Bars: {len(cvd_bars)} ===")
        print(cvd_bars.tail(rows))

    if signals_files:
        sig_df = (
            pl.scan_parquet(
                str(data_dir / "stream=signals" / "**" / "*.parquet"),
                extra_columns="ignore",
                missing_columns="insert",
            )
            .sort("ts")
            .collect()
        )
        print(f"\n=== REAL-TIME MICROSTRUCTURE SIGNALS | Total Ticks: {len(sig_df)} ===")
        cols = [
            c
            for c in [
                "instId",
                "ts",
                "latencyMs",
                "midPrice",
                "microPrice",
                "ofiTick",
                "imbalanceTop1",
                "imbalanceTop10",
                "cvdWindow1s",
                "cvdWindow5s",
                "cvdWindow60s",
                "tradeCount5s",
                "takerBuyRatio5s",
            ]
            if c in sig_df.columns
        ]
        print(sig_df.select(cols).tail(rows))


if __name__ == "__main__":
    cli_args = parse_args()
    run_analysis(
        data_dir=cli_args.data_dir,
        bar_ms=cli_args.bar_ms,
        rows=cli_args.rows,
    )
