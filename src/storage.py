import asyncio
import itertools
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger("OKXIngestor.Storage")


def _with_utf8_metadata(schema: pa.Schema) -> pa.Schema:
    columns_meta = []
    for field in schema:
        if pa.types.is_string(field.type) or pa.types.is_large_string(field.type):
            p_type = "unicode"
            n_type = "object"
        elif pa.types.is_float64(field.type):
            p_type = "float64"
            n_type = "float64"
        elif pa.types.is_int64(field.type):
            p_type = "int64"
            n_type = "int64"
        else:
            p_type = "object"
            n_type = "object"
        columns_meta.append(
            {
                "name": field.name,
                "field_name": field.name,
                "pandas_type": p_type,
                "numpy_type": n_type,
                "metadata": None,
            }
        )
    pandas_meta = {
        "index_columns": [],
        "column_indexes": [],
        "columns": columns_meta,
        "creator": {"library": "pyarrow", "version": pa.__version__},
    }
    return schema.with_metadata({b"pandas": json.dumps(pandas_meta).encode("utf-8")})


PYARROW_SCHEMAS: Dict[str, pa.Schema] = {
    "trades": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("tradeId", pa.string(), nullable=False),
                pa.field("px", pa.float64(), nullable=False),
                pa.field("sz", pa.float64(), nullable=False),
                pa.field("side", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("count", pa.int64(), nullable=False),
            ]
        )
    ),
    "orderbook": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("action", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("latencyMs", pa.int64(), nullable=False),
                pa.field("seqId", pa.int64(), nullable=False),
                pa.field("prevSeqId", pa.int64(), nullable=False),
                pa.field("checksum", pa.int64(), nullable=False),
                pa.field("bestBid", pa.float64(), nullable=False),
                pa.field("bestAsk", pa.float64(), nullable=False),
                pa.field("midPrice", pa.float64(), nullable=False),
                pa.field("spread", pa.float64(), nullable=False),
                pa.field("bidVolTop10", pa.float64(), nullable=False),
                pa.field("askVolTop10", pa.float64(), nullable=False),
                pa.field("imbalanceTop1", pa.float64(), nullable=False),
                pa.field("imbalanceTop5", pa.float64(), nullable=False),
                pa.field("imbalanceTop10", pa.float64(), nullable=False),
                pa.field("imbalanceTop50", pa.float64(), nullable=False),
                pa.field("asks", pa.list_(pa.list_(pa.string())), nullable=False),
                pa.field("bids", pa.list_(pa.list_(pa.string())), nullable=False),
            ]
        )
    ),
    "funding": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("instType", pa.string(), nullable=False),
                pa.field("fundingRate", pa.float64(), nullable=False),
                pa.field("nextFundingRate", pa.float64(), nullable=False),
                pa.field("minFundingRate", pa.float64(), nullable=False),
                pa.field("maxFundingRate", pa.float64(), nullable=False),
                pa.field("premium", pa.float64(), nullable=False),
                pa.field("settFundingRate", pa.float64(), nullable=False),
                pa.field("settState", pa.string(), nullable=False),
                pa.field("method", pa.string(), nullable=False),
                pa.field("fundingTime", pa.int64(), nullable=False),
                pa.field("nextFundingTime", pa.int64(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
            ]
        )
    ),
    "liquidations": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("instType", pa.string(), nullable=False),
                pa.field("uly", pa.string(), nullable=False),
                pa.field("totalLoss", pa.float64(), nullable=False),
                pa.field("side", pa.string(), nullable=False),
                pa.field("posSide", pa.string(), nullable=False),
                pa.field("bkPx", pa.float64(), nullable=False),
                pa.field("sz", pa.float64(), nullable=False),
                pa.field("bkLoss", pa.float64(), nullable=False),
                pa.field("ccy", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
            ]
        )
    ),
    "signals": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("latencyMs", pa.int64(), nullable=False),
                pa.field("midPrice", pa.float64(), nullable=False),
                pa.field("microPrice", pa.float64(), nullable=False),
                pa.field("spread", pa.float64(), nullable=False),
                pa.field("ofiTick", pa.float64(), nullable=False),
                pa.field("cumulativeOfi", pa.float64(), nullable=False),
                pa.field("imbalanceTop1", pa.float64(), nullable=False),
                pa.field("imbalanceTop5", pa.float64(), nullable=False),
                pa.field("imbalanceTop10", pa.float64(), nullable=False),
                pa.field("imbalanceTop50", pa.float64(), nullable=False),
                pa.field("cumulativeCvd", pa.float64(), nullable=False),
                pa.field("cvdWindow1s", pa.float64(), nullable=False),
                pa.field("cvdWindow5s", pa.float64(), nullable=False),
                pa.field("cvdWindow60s", pa.float64(), nullable=False),
                pa.field("tradeCount5s", pa.int64(), nullable=False),
                pa.field("takerBuyRatio5s", pa.float64(), nullable=False),
                pa.field("takerBuyRatio60s", pa.float64(), nullable=False),
                pa.field("liqNetDelta60s", pa.float64(), nullable=False),
                pa.field("fundingRate", pa.float64(), nullable=False),
            ]
        )
    ),
    "paper_trades": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("strategy", pa.string(), nullable=False),
                pa.field("side", pa.string(), nullable=False),
                pa.field("signal_ts", pa.int64(), nullable=False),
                pa.field("entry_ts", pa.int64(), nullable=False),
                pa.field("exit_ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("hold_ms", pa.int64(), nullable=False),
                pa.field("entry_px", pa.float64(), nullable=False),
                pa.field("exit_px", pa.float64(), nullable=False),
                pa.field("exit_reason", pa.string(), nullable=False),
                pa.field("gross_bps", pa.float64(), nullable=False),
                pa.field("fee_bps", pa.float64(), nullable=False),
                pa.field("net_bps", pa.float64(), nullable=False),
                pa.field("net_usd", pa.float64(), nullable=False),
            ]
        )
    ),
}

POLARS_SCHEMAS: Dict[str, pl.Schema] = {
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
    "orderbook": pl.Schema(
        {
            "instId": pl.String,
            "action": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "latencyMs": pl.Int64,
            "seqId": pl.Int64,
            "prevSeqId": pl.Int64,
            "checksum": pl.Int64,
            "bestBid": pl.Float64,
            "bestAsk": pl.Float64,
            "midPrice": pl.Float64,
            "spread": pl.Float64,
            "bidVolTop10": pl.Float64,
            "askVolTop10": pl.Float64,
            "imbalanceTop1": pl.Float64,
            "imbalanceTop5": pl.Float64,
            "imbalanceTop10": pl.Float64,
            "imbalanceTop50": pl.Float64,
            "asks": pl.List(pl.List(pl.String)),
            "bids": pl.List(pl.List(pl.String)),
        }
    ),
    "funding": pl.Schema(
        {
            "instId": pl.String,
            "instType": pl.String,
            "fundingRate": pl.Float64,
            "nextFundingRate": pl.Float64,
            "minFundingRate": pl.Float64,
            "maxFundingRate": pl.Float64,
            "premium": pl.Float64,
            "settFundingRate": pl.Float64,
            "settState": pl.String,
            "method": pl.String,
            "fundingTime": pl.Int64,
            "nextFundingTime": pl.Int64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "liquidations": pl.Schema(
        {
            "instId": pl.String,
            "instType": pl.String,
            "uly": pl.String,
            "totalLoss": pl.Float64,
            "side": pl.String,
            "posSide": pl.String,
            "bkPx": pl.Float64,
            "sz": pl.Float64,
            "bkLoss": pl.Float64,
            "ccy": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "signals": pl.Schema(
        {
            "instId": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "latencyMs": pl.Int64,
            "midPrice": pl.Float64,
            "microPrice": pl.Float64,
            "spread": pl.Float64,
            "ofiTick": pl.Float64,
            "cumulativeOfi": pl.Float64,
            "imbalanceTop1": pl.Float64,
            "imbalanceTop5": pl.Float64,
            "imbalanceTop10": pl.Float64,
            "imbalanceTop50": pl.Float64,
            "cumulativeCvd": pl.Float64,
            "cvdWindow1s": pl.Float64,
            "cvdWindow5s": pl.Float64,
            "cvdWindow60s": pl.Float64,
            "tradeCount5s": pl.Int64,
            "takerBuyRatio5s": pl.Float64,
            "takerBuyRatio60s": pl.Float64,
            "liqNetDelta60s": pl.Float64,
            "fundingRate": pl.Float64,
        }
    ),
    "paper_trades": pl.Schema(
        {
            "instId": pl.String,
            "strategy": pl.String,
            "side": pl.String,
            "signal_ts": pl.Int64,
            "entry_ts": pl.Int64,
            "exit_ts": pl.Int64,
            "local_ts": pl.Int64,
            "hold_ms": pl.Int64,
            "entry_px": pl.Float64,
            "exit_px": pl.Float64,
            "exit_reason": pl.String,
            "gross_bps": pl.Float64,
            "fee_bps": pl.Float64,
            "net_bps": pl.Float64,
            "net_usd": pl.Float64,
        }
    ),
}


class ParquetStorageEngine:
    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._active_tasks: Set[asyncio.Task] = set()
        self._file_seq = itertools.count(1)
        self.total_flushed: Dict[str, int] = {
            "orderbook": 0,
            "trades": 0,
            "funding": 0,
            "liquidations": 0,
            "signals": 0,
            "paper_trades": 0,
        }

    def _resolve_partition_path(
        self, data_type: str, timestamp_ms: int, seq: int
    ) -> Path:
        utc_date = datetime.fromtimestamp(
            timestamp_ms / 1000.0, tz=timezone.utc
        ).strftime("%Y-%m-%d")
        partition_dir = self.data_dir / f"stream={data_type}" / f"date={utc_date}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        return partition_dir / f"okx_{data_type}_{timestamp_ms}_{seq:06d}.parquet"

    @staticmethod
    def _write_sync(
        data_type: str, records: List[Dict[str, Any]], file_path: Path
    ) -> None:
        pl_schema = POLARS_SCHEMAS[data_type]
        pa_schema = PYARROW_SCHEMAS[data_type]

        df = pl.DataFrame(records, schema=pl_schema)
        string_cols = [
            col_name
            for col_name, dtype in pl_schema.items()
            if dtype == pl.String
        ]
        if string_cols:
            df = df.with_columns([pl.col(c).cast(pl.Utf8) for c in string_cols])

        arrow_table = df.to_arrow().cast(pa_schema)
        tmp_path = file_path.parent / f".{file_path.name}.tmp"
        pq.write_table(
            arrow_table,
            tmp_path,
            version="1.0",
            compression="zstd",
            use_dictionary=False,
            store_schema=True,
        )
        os.replace(tmp_path, file_path)

    async def _flush_worker(self, data_type: str, batch: List[Dict[str, Any]]) -> None:
        timestamp_ms = int(time.time() * 1000)
        seq = next(self._file_seq)
        file_path = self._resolve_partition_path(data_type, timestamp_ms, seq)
        rel_path = file_path.relative_to(self.data_dir)
        count = len(batch)
        try:
            await asyncio.to_thread(self._write_sync, data_type, batch, file_path)
            self.total_flushed[data_type] = self.total_flushed.get(data_type, 0) + count
            logger.info(f"Flushed {count} records -> {rel_path}")
        except Exception as exc:
            logger.error(f"Failed writing {rel_path}: {exc}", exc_info=True)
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
            logger.info(f"Awaiting {len(self._active_tasks)} active I/O tasks...")
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
