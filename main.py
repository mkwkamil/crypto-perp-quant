import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path

from src.client import OKXMarketDataClient
from src.config import IngestionConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("OKXIngestor.Main")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="OKX HFT Market Data Ingestor")
    parser.add_argument(
        "--instrument",
        type=str,
        default="BTC-USDT-SWAP",
        help="Target OKX instrument ID",
    )
    parser.add_argument(
        "--depth",
        type=int,
        default=50,
        help="L2 orderbook depth levels to retain",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=60.0,
        help="Maximum time in seconds before flushing non-empty buffers to disk",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("./data"),
        help="Output directory for Parquet files",
    )
    parser.add_argument(
        "--exec-mode",
        type=str,
        default="DRY_RUN",
        choices=["DRY_RUN", "DEMO", "LIVE"],
        help="OKX V5 Execution Mode (DRY_RUN, DEMO, or LIVE)",
    )
    parser.add_argument(
        "--contracts",
        type=int,
        default=1,
        help="Number of BTC-USDT-SWAP contracts per order (1 contract = 0.01 BTC)",
    )
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    config = IngestionConfig(
        instrument=args.instrument,
        orderbook_depth=args.depth,
        flush_interval_sec=args.flush_interval,
        data_dir=args.data_dir,
        exec_mode=args.exec_mode,
        contracts=args.contracts,
    )
    client = OKXMarketDataClient(config)

    logger.info(
        f"Starting HFT ingestion | instrument={config.instrument} "
        f"| depth={config.orderbook_depth} "
        f"| flush_interval={config.flush_interval_sec}s "
        f"| streams=[{config.orderbook_channel}, {config.trades_channel}, "
        f"{config.funding_channel}, {config.liquidation_channel}]"
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, client.stop)

    await client.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
