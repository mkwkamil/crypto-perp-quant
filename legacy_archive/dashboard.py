import argparse
import asyncio
from pathlib import Path

from src.dashboard_server import AsyncDashboardServer


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="OKX HFT Phase 5: Real-Time Web UI Quantitative Command Center"
    )
    parser.add_argument(
        "--host",
        type=str,
        default="127.0.0.1",
        help="Host interface to bind HTTP server",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8050,
        help="Port to bind HTTP server (default: 8050)",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Path to Parquet dataset directory",
    )
    parser.add_argument(
        "--config-file",
        type=Path,
        default=Path("best_strategy_config.json"),
        help="Path to optimized strategy configuration JSON",
    )
    parser.add_argument(
        "--export-only",
        action="store_true",
        help="Generate standalone dashboard_snapshot.html and exit",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    server = AsyncDashboardServer(
        host=args.host,
        port=args.port,
        data_dir=args.data_dir,
        config_file=args.config_file,
    )
    if args.export_only:
        out_path = server.export_static_snapshot()
        print(f"[DASHBOARD] Standalone HTML exported -> {out_path.resolve()}")
        return
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        print("\n[DASHBOARD] Stopped.")


if __name__ == "__main__":
    main()
