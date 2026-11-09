import argparse
from pathlib import Path

from src.research import MicrostructureResearchEngine


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validate OKX HFT Parquet Dataset Health")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    engine = MicrostructureResearchEngine(data_dir=args.data_dir)
    report = engine.validate_dataset_health()

    print("\n================ DATASET INTEGRITY & LATENCY AUDIT ================")
    for stream_name, stats in report.items():
        print(f"Stream [{stream_name:12s}] -> {stats}")
    print("===================================================================\n")


if __name__ == "__main__":
    main()
