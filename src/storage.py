import asyncio
import logging
import time
from pathlib import Path
from typing import Any, Dict, List, Set

import polars as pl

logger = logging.getLogger("OKXIngestor.Storage")

SCHEMAS: Dict[str, pl.Schema] = {
    "orderbook": pl.Schema(
        {
            "instId": pl.String,
            "action": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "seqId": pl.Int64,
            "prevSeqId": pl.Int64,
            "checksum": pl.Int64,
            "asks": pl.List(pl.List(pl.String)),
            "bids": pl.List(pl.List(pl.String)),
        }
    ),
    "trades": pl.Schema(
        {
            "instId": pl.String,
            "tradeId": pl.String,
            "px": pl.Float64,
            "sz": pl.Float64,
            "side": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "count": pl.Int64,
        }
    ),
}


class ParquetStorageEngine:
    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._active_tasks: Set[asyncio.Task] = set()

    @staticmethod
    def _write_sync(
        data_type: str, records: List[Dict[str, Any]], file_path: Path
    ) -> None:
        schema = SCHEMAS.get(data_type)
        df = pl.DataFrame(records, schema=schema)
        df.write_parquet(
            file_path,
            compression="zstd",
            use_pyarrow=True,
        )

    async def _flush_worker(self, data_type: str, batch: List[Dict[str, Any]]) -> None:
        timestamp_ms = int(time.time() * 1000)
        file_name = f"okx_{data_type}_{timestamp_ms}.parquet"
        file_path = self.data_dir / file_name
        try:
            await asyncio.to_thread(self._write_sync, data_type, batch, file_path)
            logger.info(f"Zapisano {len(batch)} rekordow -> {file_name}")
        except Exception as exc:
            logger.error(f"Blad zapisu pliku {file_name}: {exc}", exc_info=True)
        finally:
            batch.clear()

    def schedule_flush(self, data_type: str, batch: List[Dict[str, Any]]) -> None:
        if not batch:
            return
        task = asyncio.create_task(self._flush_worker(data_type, batch))
        self._active_tasks.add(task)
        task.add_done_callback(self._active_tasks.discard)

    async def wait_all(self) -> None:
        if self._active_tasks:
            logger.info(f"Oczekiwanie na zakonczenie {len(self._active_tasks)} zadan I/O...")
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
