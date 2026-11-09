import argparse
from pathlib import Path

import polars as pl

from src.research import MicrostructureResearchEngine


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX HFT Phase 2: Multi-Stream Synchronization & Alpha Pattern Discovery"
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    pl.Config.set_tbl_cols(20)
    pl.Config.set_tbl_width_chars(220)
    pl.Config.set_tbl_rows(50)

    engine = MicrostructureResearchEngine(data_dir=args.data_dir)

    health = engine.validate_dataset_health()
    print("\n=== 1. DATASET HEALTH & LATENCY SUMMARY ===")
    for stream, info in health.items():
        print(f"  {stream:12s}: {info}")

    df = engine.build_synchronized_dataset()
    if df.is_empty():
        print("\n[WARN] Not enough synchronized ticks yet. Let main.py run longer.")
        return

    print(f"\n=== 2. SYNCHRONIZED RESEARCH TABLE | Total Ticks: {len(df)} ===")
    preview_cols = [
        c
        for c in [
            "ts",
            "midPrice",
            "microPricePremiumBps",
            "ofiTick",
            "ofiZScore",
            "imbalanceTop1",
            "imbalanceTop10",
            "bookSlope",
            "cvdWindow1s",
            "cvdWindow5s",
            "ret_500ms_bps",
            "ret_1s_bps",
            "ret_5s_bps",
        ]
        if c in df.columns
    ]
    print(df.select(preview_cols).tail(10))

    ic_df = engine.compute_feature_ic(df)
    print("\n=== 3. FEATURE INFORMATION COEFFICIENT (CORRELATION WITH FUTURE RETURNS) ===")
    print(ic_df)

    patterns_df = engine.evaluate_alpha_patterns(df)
    print("\n=== 4. HFT ALPHA PATTERN SCORECARD (EDGE IN BPS & WIN RATE %) ===")
    print(patterns_df)


if __name__ == "__main__":
    main()
