import argparse
import asyncio
import atexit
import logging
import os
from pathlib import Path
import signal
import sys
import time

from src.client import OKXMarketDataClient
from src.config import IngestionConfig
from src.lock import CollectorLock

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

    lock_file = config.data_dir / ".collector.lock"
    lock = CollectorLock(lock_file)
    meta = {
        "pid": os.getpid(),
        "instrument": config.instrument,
        "exec_mode": config.exec_mode,
        "start_ts": int(time.time()),
        "source": "main_cli",
    }
    if not lock.acquire(meta):
        _, info = CollectorLock.get_status(lock_file)
        existing_pid = info.get("pid", "nieznany")
        existing_inst = info.get("instrument", "nieznany")
        logger.error(
            f"Kolektor L2 jest już aktywny w innym procesie (PID: {existing_pid}, instrument: {existing_inst}). "
            f"Zatrzymanie drugiego procesu, aby zapobiec duplikacji danych Parquet."
        )
        sys.exit(1)

    atexit.register(lock.release)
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

    try:
        await client.run()
    finally:
        lock.release()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
