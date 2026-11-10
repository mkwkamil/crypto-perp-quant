"""Per-partition 1-second base aggregates, persisted next to the project and rebuilt on change.

A collector day holds ~1400 small files per stream; opening them dominates query time. Each
(stream, date) partition is therefore reduced once into a single sorted parquet of 1-second base
rows per (venue, symbol). Every bar interval that is a multiple of one second is an exact
re-aggregation of these rows (sums, first/last, max/min), so results match the raw computation.

Cache files are named ``<date>__<file_count>_<last_flush_ms>.parquet``; when a sync adds files to a
partition the signature changes and the partition is rebuilt on next access.
"""

import logging
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

import polars as pl

from .catalog import DataCatalog, DataFile, TimeRange
from .config import OKX, PROJECT_ROOT, WHALE_NOTIONAL_USD, contract_value

logger = logging.getLogger("analyzer.cache")

CACHE_VERSION = 2
BASE_MS = 1_000
CACHE_DIR = Path(os.environ.get("OKX_CACHE_DIR", PROJECT_ROOT / ".cache" / "analyzer"))

TRADE_BASE_SCHEMA = {
    "venue": pl.String,
    "symbol": pl.String,
    "bucket": pl.Int64,
    "first_ts": pl.Int64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "qty": pl.Float64,
    "buy_usd": pl.Float64,
    "sell_usd": pl.Float64,
    "whale_buy_usd": pl.Float64,
    "whale_sell_usd": pl.Float64,
    "trades": pl.Int64,
}
TICKER_BASE_SCHEMA = {
    "venue": pl.String,
    "symbol": pl.String,
    "bucket": pl.Int64,
    "mark_px": pl.Float64,
    "index_px": pl.Float64,
    "funding_rate": pl.Float64,
}
OI_BASE_SCHEMA = {
    "venue": pl.String,
    "symbol": pl.String,
    "bucket": pl.Int64,
    "oi": pl.Float64,
    "oi_usd": pl.Float64,
}


def _select(lf: pl.LazyFrame, schema: Dict[str, pl.DataType]) -> pl.LazyFrame:
    present = lf.collect_schema()
    return lf.select([(pl.col(c) if c in present else pl.lit(None)).cast(t).alias(c) for c, t in schema.items()])


def _trade_base(prints: pl.LazyFrame) -> pl.LazyFrame:
    """``prints`` has venue, symbol, ts, px, qty, side (taker)."""
    notional = pl.col("px") * pl.col("qty")
    buy = pl.col("side") == "buy"
    whale = notional >= WHALE_NOTIONAL_USD
    return (
        prints.filter((pl.col("px") > 0) & (pl.col("qty") > 0))
        .sort("ts", maintain_order=True)
        .with_columns((pl.col("ts") // BASE_MS * BASE_MS).alias("bucket"))
        .group_by("venue", "symbol", "bucket")
        .agg(
            pl.col("ts").min().alias("first_ts"),
            pl.col("px").first().alias("open"),
            pl.col("px").max().alias("high"),
            pl.col("px").min().alias("low"),
            pl.col("px").last().alias("close"),
            pl.col("qty").sum().alias("qty"),
            notional.filter(buy).sum().alias("buy_usd"),
            notional.filter(~buy).sum().alias("sell_usd"),
            notional.filter(buy & whale).sum().alias("whale_buy_usd"),
            notional.filter(~buy & whale).sum().alias("whale_sell_usd"),
            pl.len().cast(pl.Int64).alias("trades"),
        )
    )


def _last_base(samples: pl.LazyFrame, fields: Tuple[str, ...]) -> pl.LazyFrame:
    """Last non-null value of each field per (venue, symbol, second)."""
    return (
        samples.sort("ts", maintain_order=True)
        .with_columns((pl.col("ts") // BASE_MS * BASE_MS).alias("bucket"))
        .group_by("venue", "symbol", "bucket")
        .agg([pl.col(f).drop_nulls().last().alias(f) for f in fields])
    )


def _build_okx_trades(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
    raw = catalog.scan_files(files, ["instId", "tradeId", "px", "sz", "side", "ts"])
    insts = raw.select(pl.col("instId").unique()).collect().to_series().drop_nulls().to_list()
    ct = {i: contract_value(i, catalog.data_dir) for i in insts}
    prints = raw.unique(subset=["instId", "tradeId"], keep="first", maintain_order=True).select(
        pl.lit(OKX).alias("venue"),
        pl.col("instId").alias("symbol"),
        "ts",
        "px",
        (pl.col("sz") * pl.col("instId").replace_strict(ct, default=1.0, return_dtype=pl.Float64)).alias("qty"),
        "side",
    )
    return _select(_trade_base(prints), TRADE_BASE_SCHEMA)


def _build_x_trades(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
    raw = catalog.scan_files(files, ["exchange", "symbol", "trade_id", "px", "qty", "side", "ts"])
    prints = raw.unique(subset=["exchange", "symbol", "trade_id"], keep="first", maintain_order=True).select(
        pl.col("exchange").alias("venue"), "symbol", "ts", "px", "qty", "side"
    )
    return _select(_trade_base(prints), TRADE_BASE_SCHEMA)


def _okx_ticker_builder(column: str, field: str) -> Callable[[DataCatalog, List[DataFile]], pl.LazyFrame]:
    def build(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
        raw = catalog.scan_files(files, ["instId", column, "ts"])
        samples = raw.select(pl.lit(OKX).alias("venue"), pl.col("instId").alias("symbol"), "ts", pl.col(column).alias(field))
        return _select(_last_base(samples, (field,)), TICKER_BASE_SCHEMA)

    return build


def _build_x_ticker(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
    fields = ("mark_px", "index_px", "funding_rate")
    raw = catalog.scan_files(files, ["exchange", "symbol", "ts", *fields])
    samples = raw.with_columns(
        pl.col("exchange").alias("venue"),
        pl.when(pl.col("mark_px") > 0).then(pl.col("mark_px")).alias("mark_px"),
        pl.when(pl.col("index_px") > 0).then(pl.col("index_px")).alias("index_px"),
    )
    return _select(_last_base(samples, fields), TICKER_BASE_SCHEMA)


def _build_okx_oi(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
    raw = catalog.scan_files(files, ["instId", "oiCcy", "oiUsd", "ts"])
    samples = raw.select(
        pl.lit(OKX).alias("venue"), pl.col("instId").alias("symbol"), "ts", pl.col("oiCcy").alias("oi"), pl.col("oiUsd").alias("oi_usd")
    )
    return _select(_last_base(samples, ("oi", "oi_usd")), OI_BASE_SCHEMA)


def _build_x_oi(catalog: DataCatalog, files: List[DataFile]) -> pl.LazyFrame:
    raw = catalog.scan_files(files, ["exchange", "symbol", "oi", "oi_usd", "ts"])
    samples = raw.with_columns(pl.col("exchange").alias("venue"))
    return _select(_last_base(samples, ("oi", "oi_usd")), OI_BASE_SCHEMA)


@dataclass(frozen=True)
class BaseKind:
    stream: str
    schema: Dict[str, pl.DataType]
    build: Callable[[DataCatalog, List[DataFile]], pl.LazyFrame]


BASE_KINDS: Dict[str, BaseKind] = {
    "trades": BaseKind("trades", TRADE_BASE_SCHEMA, _build_okx_trades),
    "x_trades": BaseKind("x_trades", TRADE_BASE_SCHEMA, _build_x_trades),
    "mark_price": BaseKind("mark_price", TICKER_BASE_SCHEMA, _okx_ticker_builder("markPx", "mark_px")),
    "index_price": BaseKind("index_price", TICKER_BASE_SCHEMA, _okx_ticker_builder("idxPx", "index_px")),
    "funding": BaseKind("funding", TICKER_BASE_SCHEMA, _okx_ticker_builder("fundingRate", "funding_rate")),
    "x_ticker": BaseKind("x_ticker", TICKER_BASE_SCHEMA, _build_x_ticker),
    "open_interest": BaseKind("open_interest", OI_BASE_SCHEMA, _build_okx_oi),
    "x_open_interest": BaseKind("x_open_interest", OI_BASE_SCHEMA, _build_x_oi),
}


class BaseCache:
    """Builds, validates and scans 1-second base aggregates per (kind, partition date)."""

    def __init__(self, catalog: DataCatalog, cache_dir: Path = CACHE_DIR, enabled: bool = True):
        self.catalog = catalog
        self.root = Path(cache_dir) / f"v{CACHE_VERSION}"
        self.enabled = enabled
        self._locks: Dict[Tuple[str, str], threading.Lock] = {}
        self._guard = threading.Lock()

    def _lock(self, key: Tuple[str, str]) -> threading.Lock:
        with self._guard:
            return self._locks.setdefault(key, threading.Lock())

    def _signature(self, files: List[DataFile]) -> str:
        last = max((f.flush_ms or 0 for f in files), default=0)
        return f"{len(files)}_{last}"

    def path(self, kind: str, date: str) -> Optional[Path]:
        """Fresh cache file for the partition, building it when missing or stale."""
        spec = BASE_KINDS[kind]
        files = self.catalog.partition(spec.stream, date)
        if not files:
            return None
        folder = self.root / kind
        target = folder / f"{date}__{self._signature(files)}.parquet"
        if target.exists():
            return target
        with self._lock((kind, date)):
            if target.exists():
                return target
            folder.mkdir(parents=True, exist_ok=True)
            frame = spec.build(self.catalog, files).sort("venue", "symbol", "bucket").collect()
            tmp = target.with_suffix(".tmp")
            frame.write_parquet(tmp, compression="zstd", statistics=True, row_group_size=128_000)
            os.replace(tmp, target)
            for stale in folder.glob(f"{date}__*.parquet"):
                if stale != target:
                    stale.unlink(missing_ok=True)
            logger.info(f"Cached {kind} {date}: {len(files)} files -> {frame.height} base rows")
        return target

    def scan(self, kind: str, time_range: TimeRange, pairs: List[Tuple[str, str]]) -> pl.LazyFrame:
        """Base rows of ``kind`` for the given (venue, symbol) pairs with ``bucket`` inside the range."""
        spec = BASE_KINDS[kind]
        if not pairs:
            return pl.LazyFrame(schema=spec.schema)
        dates = self.catalog.dates_for(spec.stream, time_range)
        if self.enabled:
            paths = [p for p in (self.path(kind, d) for d in dates) if p is not None]
            if not paths:
                return pl.LazyFrame(schema=spec.schema)
            lf = pl.scan_parquet([str(p) for p in paths], schema=spec.schema, hive_partitioning=False)
        else:
            files = [f for d in dates for f in self.catalog.partition(spec.stream, d)]
            if not files:
                return pl.LazyFrame(schema=spec.schema)
            lf = spec.build(self.catalog, files)
        condition = None
        for venue, symbol in pairs:
            term = (pl.col("venue") == venue) & (pl.col("symbol") == symbol)
            condition = term if condition is None else condition | term
        return lf.filter(condition & pl.col("bucket").is_between(time_range.start_ms, time_range.end_ms, closed="left"))

    def warm(self, kinds: Optional[List[str]] = None) -> List[Tuple[str, str, Optional[Path]]]:
        """Build every missing or stale partition; returns (kind, date, path) triples."""
        out = []
        for kind in kinds or list(BASE_KINDS):
            for date in self.catalog.dates(BASE_KINDS[kind].stream):
                out.append((kind, date, self.path(kind, date)))
        return out

    def clear(self) -> int:
        removed = 0
        if self.root.parent.exists():
            for path in self.root.parent.rglob("*.parquet"):
                path.unlink(missing_ok=True)
                removed += 1
        return removed

    def size_bytes(self) -> int:
        if not self.root.exists():
            return 0
        return sum(p.stat().st_size for p in self.root.rglob("*.parquet"))
