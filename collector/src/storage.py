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


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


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
                pa.field("cvdWindow300s", pa.float64(), nullable=False),
                pa.field("cvdWindow900s", pa.float64(), nullable=False),
                pa.field("whaleNetDelta300s", pa.float64(), nullable=False),
                pa.field("bookPersistenceSec", pa.float64(), nullable=False),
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
    "news": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("source", pa.string(), nullable=False),
                pa.field("title", pa.string(), nullable=False),
                pa.field("pub_date", pa.string(), nullable=False),
                pa.field("sentiment", pa.string(), nullable=False),
                pa.field("impact", pa.string(), nullable=False),
                pa.field("related_symbols", pa.string(), nullable=False),
                pa.field("link", pa.string(), nullable=False),
                pa.field("summary", pa.string(), nullable=False),
            ]
        )
    ),
    "depth": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
                pa.field("seqId", pa.int64(), nullable=False),
                pa.field("bestBid", pa.float64(), nullable=False),
                pa.field("bestAsk", pa.float64(), nullable=False),
                pa.field("midPrice", pa.float64(), nullable=False),
                pa.field("bidLevels", pa.int64(), nullable=False),
                pa.field("askLevels", pa.int64(), nullable=False),
                pa.field("bids", pa.list_(pa.list_(pa.string())), nullable=False),
                pa.field("asks", pa.list_(pa.list_(pa.string())), nullable=False),
            ]
        )
    ),
    "open_interest": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("instType", pa.string(), nullable=False),
                pa.field("oi", pa.float64(), nullable=False),
                pa.field("oiCcy", pa.float64(), nullable=False),
                pa.field("oiUsd", pa.float64(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
            ]
        )
    ),
    "mark_price": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("instType", pa.string(), nullable=False),
                pa.field("markPx", pa.float64(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
            ]
        )
    ),
    "index_price": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("instId", pa.string(), nullable=False),
                pa.field("idxPx", pa.float64(), nullable=False),
                pa.field("open24h", pa.float64(), nullable=False),
                pa.field("high24h", pa.float64(), nullable=False),
                pa.field("low24h", pa.float64(), nullable=False),
                pa.field("sodUtc0", pa.float64(), nullable=False),
                pa.field("sodUtc8", pa.float64(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
            ]
        )
    ),
    "rubik": _with_utf8_metadata(
        pa.schema(
            [
                pa.field("metric", pa.string(), nullable=False),
                pa.field("ccy", pa.string(), nullable=False),
                pa.field("instId", pa.string(), nullable=False),
                pa.field("period", pa.string(), nullable=False),
                pa.field("ts", pa.int64(), nullable=False),
                pa.field("field", pa.string(), nullable=False),
                pa.field("value", pa.float64(), nullable=False),
                pa.field("local_ts", pa.int64(), nullable=False),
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
            "cvdWindow300s": pl.Float64,
            "cvdWindow900s": pl.Float64,
            "whaleNetDelta300s": pl.Float64,
            "bookPersistenceSec": pl.Float64,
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
    "news": pl.Schema(
        {
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "source": pl.String,
            "title": pl.String,
            "pub_date": pl.String,
            "sentiment": pl.String,
            "impact": pl.String,
            "related_symbols": pl.String,
            "link": pl.String,
            "summary": pl.String,
        }
    ),
    "depth": pl.Schema(
        {
            "instId": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "seqId": pl.Int64,
            "bestBid": pl.Float64,
            "bestAsk": pl.Float64,
            "midPrice": pl.Float64,
            "bidLevels": pl.Int64,
            "askLevels": pl.Int64,
            "bids": pl.List(pl.List(pl.String)),
            "asks": pl.List(pl.List(pl.String)),
        }
    ),
    "open_interest": pl.Schema(
        {
            "instId": pl.String,
            "instType": pl.String,
            "oi": pl.Float64,
            "oiCcy": pl.Float64,
            "oiUsd": pl.Float64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "mark_price": pl.Schema(
        {
            "instId": pl.String,
            "instType": pl.String,
            "markPx": pl.Float64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "index_price": pl.Schema(
        {
            "instId": pl.String,
            "idxPx": pl.Float64,
            "open24h": pl.Float64,
            "high24h": pl.Float64,
            "low24h": pl.Float64,
            "sodUtc0": pl.Float64,
            "sodUtc8": pl.Float64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "rubik": pl.Schema(
        {
            "metric": pl.String,
            "ccy": pl.String,
            "instId": pl.String,
            "period": pl.String,
            "ts": pl.Int64,
            "field": pl.String,
            "value": pl.Float64,
            "local_ts": pl.Int64,
        }
    ),
}


PYARROW_SCHEMAS["book_full"] = PYARROW_SCHEMAS["depth"]
POLARS_SCHEMAS["book_full"] = POLARS_SCHEMAS["depth"]

EXTERNAL_POLARS_SCHEMAS: Dict[str, pl.Schema] = {
    "x_trades": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "trade_id": pl.String,
            "px": pl.Float64,
            "qty": pl.Float64,
            "side": pl.String,
            "count": pl.Int64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "x_ticker": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "mark_px": pl.Float64,
            "index_px": pl.Float64,
            "funding_rate": pl.Float64,
            "next_funding_ts": pl.Int64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "x_open_interest": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "oi": pl.Float64,
            "oi_usd": pl.Float64,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "x_liquidations": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "side": pl.String,
            "raw_side": pl.String,
            "px": pl.Float64,
            "avg_px": pl.Float64,
            "qty": pl.Float64,
            "status": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
        }
    ),
    "x_depth": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "ts": pl.Int64,
            "local_ts": pl.Int64,
            "update_id": pl.Int64,
            "book_epoch": pl.Int64,
            "best_bid": pl.Float64,
            "best_ask": pl.Float64,
            "bid_levels": pl.Int64,
            "ask_levels": pl.Int64,
            "view_bid_px": pl.Float64,
            "view_ask_px": pl.Float64,
            "exact_bid_px": pl.Float64,
            "exact_ask_px": pl.Float64,
            "bids": pl.List(pl.List(pl.String)),
            "asks": pl.List(pl.List(pl.String)),
        }
    ),
    "x_positioning": pl.Schema(
        {
            "exchange": pl.String,
            "symbol": pl.String,
            "metric": pl.String,
            "period": pl.String,
            "ts": pl.Int64,
            "field": pl.String,
            "value": pl.Float64,
            "local_ts": pl.Int64,
        }
    ),
}
EXTERNAL_POLARS_SCHEMAS["x_book"] = EXTERNAL_POLARS_SCHEMAS["x_depth"]
EXTERNAL_POLARS_SCHEMAS["x_spot_trades"] = EXTERNAL_POLARS_SCHEMAS["x_trades"]

_ARROW_TYPES = {
    pl.String: pa.string(),
    pl.Float64: pa.float64(),
    pl.Int64: pa.int64(),
    pl.List(pl.List(pl.String)): pa.list_(pa.list_(pa.string())),
}

for _name, _schema in EXTERNAL_POLARS_SCHEMAS.items():
    POLARS_SCHEMAS[_name] = _schema
    PYARROW_SCHEMAS[_name] = _with_utf8_metadata(
        pa.schema([pa.field(col, _ARROW_TYPES[dtype], nullable=False) for col, dtype in _schema.items()])
    )


class ParquetStorageEngine:
    """Async Parquet writer with bounded in-flight batches, retries and crash-durable file commits."""

    def __init__(
        self,
        data_dir: Path,
        max_concurrent_writes: int = 2,
        max_pending_batches: int = 16,
        write_retries: int = 3,
    ):
        self.data_dir = data_dir
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._active_tasks: Set[asyncio.Task] = set()
        self._file_seq = itertools.count(1)
        self._write_slots = asyncio.Semaphore(max(1, max_concurrent_writes))
        self.max_pending_batches = max(1, max_pending_batches)
        self.write_retries = max(1, write_retries)
        self.pending_batches = 0
        self.total_flushed: Dict[str, int] = {k: 0 for k in POLARS_SCHEMAS}
        self.dropped_records: Dict[str, int] = {k: 0 for k in POLARS_SCHEMAS}
        self.failed_records: Dict[str, int] = {k: 0 for k in POLARS_SCHEMAS}
        self.removed_orphans = self.cleanup_orphan_tmp_files()

    def cleanup_orphan_tmp_files(self) -> int:
        removed = 0
        for tmp in self.data_dir.glob("stream=*/date=*/.*.parquet.tmp"):
            try:
                tmp.unlink()
                removed += 1
            except OSError:
                pass
        if removed:
            logger.warning(f"Removed {removed} orphaned temporary Parquet files from an interrupted run.")
        return removed

    def stats(self) -> Dict[str, Any]:
        return {
            "pending_batches": self.pending_batches,
            "dropped_records": {k: v for k, v in self.dropped_records.items() if v},
            "failed_records": {k: v for k, v in self.failed_records.items() if v},
        }

    def _resolve_partition_path(
        self, data_type: str, timestamp_ms: int, seq: int
    ) -> Path:
        utc_date = datetime.fromtimestamp(
            timestamp_ms / 1000.0, tz=timezone.utc
        ).strftime("%Y-%m-%d")
        partition_dir = self.data_dir / f"stream={data_type}" / f"date={utc_date}"
        return partition_dir / f"okx_{data_type}_{timestamp_ms}_{seq:06d}.parquet"

    @staticmethod
    def _write_sync(
        data_type: str, records: List[Dict[str, Any]], file_path: Path
    ) -> None:
        pl_schema = POLARS_SCHEMAS[data_type]
        pa_schema = PYARROW_SCHEMAS[data_type]

        filtered_records = []
        for r in records:
            row = {}
            for k, dtype in pl_schema.items():
                if k in r and r[k] is not None:
                    row[k] = r[k]
                elif dtype == pl.Float64:
                    row[k] = 0.0
                elif dtype == pl.Int64:
                    row[k] = 0
                elif dtype == pl.String:
                    row[k] = ""
                elif isinstance(dtype, pl.List):
                    row[k] = []
                else:
                    row[k] = None
            filtered_records.append(row)
        df = pl.DataFrame(filtered_records, schema=pl_schema)
        string_cols = [
            col_name
            for col_name, dtype in pl_schema.items()
            if dtype == pl.String
        ]
        if string_cols:
            df = df.with_columns([pl.col(c).cast(pl.Utf8) for c in string_cols])

        arrow_table = df.to_arrow().cast(pa_schema)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = file_path.parent / f".{file_path.name}.tmp"
        try:
            with open(tmp_path, "wb") as f:
                pq.write_table(
                    arrow_table,
                    f,
                    version="1.0",
                    compression="zstd",
                    use_dictionary=False,
                    store_schema=True,
                )
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, file_path)
        except BaseException:
            try:
                tmp_path.unlink()
            except OSError:
                pass
            raise
        _fsync_dir(file_path.parent)

    async def _flush_worker(self, data_type: str, batch: List[Dict[str, Any]]) -> None:
        count = len(batch)
        try:
            async with self._write_slots:
                timestamp_ms = int(time.time() * 1000)
                file_path = self._resolve_partition_path(data_type, timestamp_ms, next(self._file_seq))
                rel_path = file_path.relative_to(self.data_dir)
                for attempt in range(1, self.write_retries + 1):
                    try:
                        await asyncio.to_thread(self._write_sync, data_type, batch, file_path)
                    except Exception as exc:
                        if attempt >= self.write_retries:
                            self.failed_records[data_type] = self.failed_records.get(data_type, 0) + count
                            logger.critical(
                                f"Giving up on {rel_path} after {attempt} attempts, {count} {data_type} records lost: {exc}",
                                exc_info=True,
                            )
                            return
                        logger.error(f"Write of {rel_path} failed (attempt {attempt}/{self.write_retries}): {exc}. Retrying...")
                        await asyncio.sleep(2.0 ** (attempt - 1))
                        continue
                    self.total_flushed[data_type] = self.total_flushed.get(data_type, 0) + count
                    logger.debug(f"Flushed {count} records -> {rel_path}")
                    return
        finally:
            self.pending_batches -= 1
            batch.clear()

    def schedule_flush(self, data_type: str, batch: List[Dict[str, Any]]) -> bool:
        if not batch:
            return True
        if self.pending_batches >= self.max_pending_batches:
            self.dropped_records[data_type] = self.dropped_records.get(data_type, 0) + len(batch)
            logger.critical(
                f"Storage backlog full ({self.pending_batches} batches pending). "
                f"Dropping {len(batch)} {data_type} records to protect RAM."
            )
            batch.clear()
            return False
        self.pending_batches += 1
        task = asyncio.create_task(self._flush_worker(data_type, batch))
        self._active_tasks.add(task)
        task.add_done_callback(self._active_tasks.discard)
        return True

    async def wait_all(self) -> None:
        if self._active_tasks:
            logger.info(f"Awaiting {len(self._active_tasks)} active I/O tasks...")
            await asyncio.gather(*self._active_tasks, return_exceptions=True)
