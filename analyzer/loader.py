"""Lazy Polars access layer over the Hive-partitioned Parquet lake produced by ``collector/``.

All timestamps are epoch milliseconds (UTC). Bars are keyed by ``ts`` (bucket start, ms) and carry a
``time`` column (``Datetime[ms, UTC]``). Every volume-like output is converted from contracts to base
currency units, so SPOT and SWAP instruments are directly comparable.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Optional, Sequence

import polars as pl

from analyzer.config import (
    CONTRACT_VALUES,
    DATA_DIR,
    MARKET_WIDE_TAG,
    STREAMS,
    WHALE_NOTIONAL_USD,
    base_ccy,
    contract_value,
    derivative_for,
    duration_ms,
    parse_time_ms,
)

TIME_DTYPE = pl.Datetime("ms", "UTC")
_RFC822_FORMAT = "%a, %d %b %Y %H:%M:%S %z"


class NoDataError(RuntimeError):
    """Raised when a stream has no Parquet files at all."""


@dataclass(frozen=True)
class TimeRange:
    """Half-open interval ``[start_ms, end_ms)`` in epoch milliseconds."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise ValueError(f"empty time range: {self.start_ms} >= {self.end_ms}")

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def partition_dates(self, margin_days: int = 1) -> set[str]:
        """Partition dates intersecting the range, widened to absorb midnight flush boundaries."""
        first = datetime.fromtimestamp(self.start_ms / 1000, tz=timezone.utc).date() - timedelta(days=margin_days)
        last = datetime.fromtimestamp(self.end_ms / 1000, tz=timezone.utc).date() + timedelta(days=margin_days)
        return {(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)}

    def expand(self, before_ms: int = 0, after_ms: int = 0) -> "TimeRange":
        return TimeRange(self.start_ms - before_ms, self.end_ms + after_ms)


def ts_to_time(col: str = "ts") -> pl.Expr:
    return pl.from_epoch(pl.col(col), time_unit="ms").dt.replace_time_zone("UTC").alias("time")


def contract_value_expr(inst_col: str = "instId") -> pl.Expr:
    """Vectorised contracts-to-base multiplier for a column of instrument ids."""
    return pl.col(inst_col).replace_strict(CONTRACT_VALUES, default=1.0, return_dtype=pl.Float64)


def bucket_expr(step_ms: int, col: str = "ts") -> pl.Expr:
    return (pl.col(col) // step_ms) * step_ms


class MarketDataLoader:
    """Entry point for every analysis: partition pruning, schema evolution and multi-stream alignment."""

    def __init__(self, data_dir: Path | str = DATA_DIR) -> None:
        self.data_dir = Path(data_dir)
        self._schema_cache: dict[Path, pl.Schema] = {}

    def partitions(self, stream: str) -> list[tuple[str, Path]]:
        if stream not in STREAMS:
            raise ValueError(f"unknown stream {stream!r}, expected one of {STREAMS}")
        root = self.data_dir / f"stream={stream}"
        if not root.is_dir():
            return []
        out = []
        for part in sorted(root.glob("date=*")):
            if part.is_dir():
                out.append((part.name.split("=", 1)[1], part))
        return out

    def files(self, stream: str, tr: Optional[TimeRange] = None) -> list[Path]:
        wanted = tr.partition_dates() if tr is not None else None
        out: list[Path] = []
        for day, part in self.partitions(stream):
            if wanted is None or day in wanted:
                out.extend(sorted(part.glob("*.parquet")))
        return out

    def schema(self, stream: str, files: Sequence[Path]) -> pl.Schema:
        """Union of per-file schemas, so files written before a collector upgrade get null-filled columns."""
        merged: dict[str, pl.DataType] = {}
        for path in files:
            file_schema = self._schema_cache.get(path)
            if file_schema is None:
                file_schema = pl.Schema(pl.read_parquet_schema(path))
                self._schema_cache[path] = file_schema
            for name, dtype in file_schema.items():
                merged.setdefault(name, dtype)
        return pl.Schema(merged)

    def scan(
        self,
        stream: str,
        tr: Optional[TimeRange] = None,
        inst_ids: Optional[Iterable[str]] = None,
        time_col: str = "ts",
    ) -> pl.LazyFrame:
        files = self.files(stream, tr)
        if not files:
            every_file = self.files(stream)
            if not every_file:
                raise NoDataError(f"no parquet files for stream={stream} in {self.data_dir}")
            return pl.LazyFrame(schema=self.schema(stream, every_file[:1]))
        lf = pl.scan_parquet(
            files,
            schema=self.schema(stream, files),
            missing_columns="insert",
            extra_columns="ignore",
            hive_partitioning=False,
        )
        if tr is not None:
            lf = lf.filter(pl.col(time_col).is_between(tr.start_ms, tr.end_ms, closed="left"))
        if inst_ids is not None:
            lf = lf.filter(pl.col("instId").is_in(list(inst_ids)))
        return lf

    def instruments(self) -> dict[str, list[str]]:
        path = self.data_dir / "instruments.json"
        if not path.exists():
            return {"spot": [], "swaps": []}
        raw = json.loads(path.read_text(encoding="utf-8"))
        return {"spot": list(raw.get("spot", [])), "swaps": list(raw.get("swaps", []))}

    def latest_ts(self, stream: str = "orderbook") -> int:
        parts = self.partitions(stream)
        for _, part in reversed(parts):
            files = sorted(part.glob("*.parquet"))
            if files:
                lf = pl.scan_parquet(files, schema=self.schema(stream, files), missing_columns="insert", extra_columns="ignore")
                value = lf.select(pl.col("ts").max()).collect().item()
                if value is not None:
                    return int(value)
        raise NoDataError(f"no data in stream={stream}")

    def resolve_range(
        self,
        start: Optional[str | int] = None,
        end: Optional[str | int] = None,
        default_lookback: str = "24h",
    ) -> TimeRange:
        """Relative inputs (``"6h"``) are anchored at the newest synced record, not at wall-clock time."""
        anchor = self.latest_ts()
        end_ms = parse_time_ms(end, anchor) if end is not None else anchor + 1
        start_ms = parse_time_ms(start, end_ms) if start is not None else end_ms - duration_ms(default_lookback)
        return TimeRange(int(start_ms), int(end_ms))

    def coverage(self, stream: str = "orderbook", gap: str = "60s", tr: Optional[TimeRange] = None) -> pl.DataFrame:
        """Continuous data segments per instrument; a new segment starts after a silence longer than ``gap``."""
        gap_ms = duration_ms(gap)
        lf = self.scan(stream, tr)
        if "instId" in lf.collect_schema().names():
            keys = ["instId"]
            lf = lf.select("instId", "ts")
        else:
            keys = []
            lf = lf.select("ts")
        new_segment = pl.col("ts").diff().fill_null(gap_ms + 1) > gap_ms
        if keys:
            new_segment = new_segment.over(keys)
        seg = (
            lf.sort(*keys, "ts")
            .with_columns(new_segment.cum_sum().alias("segment"))
            .group_by(*keys, "segment")
            .agg(pl.col("ts").min().alias("start_ms"), pl.col("ts").max().alias("end_ms"), pl.len().alias("rows"))
            .with_columns(
                ((pl.col("end_ms") - pl.col("start_ms")) / 3_600_000).round(2).alias("hours"),
                ts_to_time("start_ms").alias("start"),
                ts_to_time("end_ms").alias("end"),
            )
            .sort(*keys, "start_ms")
            .collect()
        )
        return seg.drop("segment")

    def trades(self, inst_id: str | Sequence[str], tr: Optional[TimeRange] = None, dedupe: bool = True) -> pl.LazyFrame:
        """Trades with ``qty`` in base currency and ``notional`` in quote currency."""
        inst_ids = [inst_id] if isinstance(inst_id, str) else list(inst_id)
        for inst in inst_ids:
            contract_value(inst)
        lf = self.scan("trades", tr, inst_ids)
        if dedupe:
            lf = lf.unique(subset=["instId", "tradeId"], keep="first")
        return (
            lf.with_columns((pl.col("sz") * contract_value_expr()).alias("qty"))
            .with_columns(
                (pl.col("qty") * pl.col("px")).alias("notional"),
                pl.col("count").fill_null(1).alias("prints"),
            )
            .select("instId", "tradeId", "ts", "px", "qty", "notional", "side", "prints")
            .sort("instId", "ts")
        )

    def candles(self, inst_id: str | Sequence[str], interval: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        """OHLCV bars with aggressor split, volume delta, CVD, VWAP and whale notional per side."""
        step = duration_ms(interval)
        is_buy = pl.col("side") == "buy"
        is_whale = pl.col("notional") >= WHALE_NOTIONAL_USD
        return (
            self.trades(inst_id, tr)
            .with_columns(bucket_expr(step).alias("bucket"))
            .group_by("instId", "bucket")
            .agg(
                pl.col("px").sort_by("ts").first().alias("open"),
                pl.col("px").max().alias("high"),
                pl.col("px").min().alias("low"),
                pl.col("px").sort_by("ts").last().alias("close"),
                pl.col("qty").sum().alias("volume"),
                pl.col("notional").sum().alias("notional"),
                pl.col("qty").filter(is_buy).sum().alias("buy_volume"),
                pl.col("qty").filter(~is_buy).sum().alias("sell_volume"),
                pl.col("prints").sum().alias("trades"),
                pl.col("notional").filter(is_buy & is_whale).sum().alias("whale_buy_usd"),
                pl.col("notional").filter(~is_buy & is_whale).sum().alias("whale_sell_usd"),
            )
            .rename({"bucket": "ts"})
            .sort("instId", "ts")
            .with_columns(
                (pl.col("buy_volume") - pl.col("sell_volume")).alias("delta"),
                (pl.col("notional") / pl.col("volume")).alias("vwap"),
            )
            .with_columns(pl.col("delta").cum_sum().over("instId").alias("cvd"), ts_to_time())
        )

    def orderbook_bars(self, inst_id: str, interval: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        """Top-of-book aggregates per bar; ``asks``/``bids`` lists are never read thanks to projection pushdown."""
        step = duration_ms(interval)
        ct = contract_value(inst_id)
        spread_bps = pl.col("spread") / pl.col("midPrice") * 1e4
        return (
            self.scan("orderbook", tr, [inst_id])
            .select(
                "ts", "midPrice", "spread", "bidVolTop10", "askVolTop10",
                "imbalanceTop1", "imbalanceTop5", "imbalanceTop10", "imbalanceTop50",
            )
            .with_columns(bucket_expr(step).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("midPrice").sort_by("ts").first().alias("mid_open"),
                pl.col("midPrice").max().alias("mid_high"),
                pl.col("midPrice").min().alias("mid_low"),
                pl.col("midPrice").sort_by("ts").last().alias("mid_close"),
                spread_bps.mean().alias("spread_bps"),
                spread_bps.max().alias("spread_bps_max"),
                (pl.col("bidVolTop10") * ct).mean().alias("bid_depth10"),
                (pl.col("askVolTop10") * ct).mean().alias("ask_depth10"),
                pl.col("imbalanceTop1").mean().alias("imb1"),
                pl.col("imbalanceTop5").mean().alias("imb5"),
                pl.col("imbalanceTop10").mean().alias("imb10"),
                pl.col("imbalanceTop50").mean().alias("imb50"),
                pl.len().alias("book_updates"),
            )
            .rename({"bucket": "ts"})
            .sort("ts")
        )

    def signal_bars(self, inst_id: str, interval: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        """Collector-side microstructure features resampled to bars (OFI summed, stateful windows sampled last)."""
        step = duration_ms(interval)
        last = lambda name: pl.col(name).sort_by("ts").last()
        return (
            self.scan("signals", tr, [inst_id])
            .with_columns(bucket_expr(step).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("ofiTick").sum().alias("ofi"),
                ((pl.col("microPrice") - pl.col("midPrice")) / pl.col("midPrice") * 1e4).mean().alias("microprice_dev_bps"),
                last("takerBuyRatio60s").alias("taker_buy_ratio_60s"),
                last("whaleNetDelta300s").alias("whale_net_300s"),
                last("cvdWindow300s").alias("cvd_300s"),
                last("cvdWindow900s").alias("cvd_900s"),
                pl.col("bookPersistenceSec").mean().alias("book_persistence_s"),
            )
            .rename({"bucket": "ts"})
            .sort("ts")
            .with_columns(pl.col("ofi").cum_sum().alias("ofi_cum"))
        )

    def liquidations(self, inst_id: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        """Liquidation prints of the derivative linked to ``inst_id``; ``side == "sell"`` means a long was liquidated."""
        deriv = derivative_for(inst_id)
        ct = contract_value(deriv)
        return (
            self.scan("liquidations", tr, [deriv])
            .unique(subset=["instId", "ts", "side", "bkPx", "sz"], keep="first")
            .with_columns(
                (pl.col("sz") * ct).alias("qty"),
                pl.when(pl.col("side") == "sell").then(pl.lit("long")).otherwise(pl.lit("short")).alias("liquidated"),
            )
            .with_columns((pl.col("qty") * pl.col("bkPx")).alias("notional"))
            .select("instId", "ts", "liquidated", "bkPx", "qty", "notional")
            .sort("ts")
        )

    def liquidation_bars(self, inst_id: str, interval: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        step = duration_ms(interval)
        is_long = pl.col("liquidated") == "long"
        return (
            self.liquidations(inst_id, tr)
            .with_columns(bucket_expr(step).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("notional").filter(is_long).sum().alias("liq_long_usd"),
                pl.col("notional").filter(~is_long).sum().alias("liq_short_usd"),
                pl.len().alias("liq_count"),
            )
            .rename({"bucket": "ts"})
            .sort("ts")
        )

    def funding(self, inst_id: str, tr: Optional[TimeRange] = None) -> pl.LazyFrame:
        return (
            self.scan("funding", tr, [derivative_for(inst_id)])
            .select("ts", "fundingRate", "nextFundingRate", "premium", "fundingTime")
            .rename({"fundingRate": "funding_rate", "nextFundingRate": "next_funding_rate", "fundingTime": "funding_time"})
            .sort("ts")
        )

    def news(self, tr: Optional[TimeRange] = None, symbol: Optional[str] = None) -> pl.DataFrame:
        """Deduplicated news events.

        ``event_ts`` is the RSS publication time (falls back to first sighting); ``seen_ts`` is when the
        collector first stored the headline, i.e. the earliest moment a live system could have reacted.
        ``scope`` is ``DIRECT`` when the headline names the coin and ``MARKET`` for market-wide news.
        """
        files = self.files("news")
        if not files:
            return pl.DataFrame()
        raw = pl.scan_parquet(files, schema=self.schema("news", files), missing_columns="insert", extra_columns="ignore")
        pub = (
            pl.col("pub_date")
            .str.strip_chars()
            .str.replace(r"(?i)\s(GMT|UTC|Z)$", " +0000")
            .str.strptime(pl.Datetime("ms", "UTC"), _RFC822_FORMAT, strict=False)
            .dt.epoch("ms")
        )
        key = pl.when(pl.col("link").str.len_chars() > 0).then(pl.col("link")).otherwise(pl.col("source") + "|" + pl.col("title"))
        events = (
            raw.with_columns(pub.alias("pub_ts"), key.alias("news_id"))
            .sort("local_ts")
            .group_by("news_id")
            .agg(
                pl.col("source").last(),
                pl.col("title").last(),
                pl.col("link").last(),
                pl.col("sentiment").last(),
                pl.col("impact").last(),
                pl.col("related_symbols").last(),
                pl.col("pub_ts").min(),
                pl.col("local_ts").min().alias("seen_ts"),
            )
            .with_columns(
                pl.coalesce("pub_ts", "seen_ts").alias("event_ts"),
                pl.col("related_symbols").fill_null(MARKET_WIDE_TAG).str.to_uppercase().str.split(",").alias("symbols"),
                pl.when(pl.col("sentiment") == "BULLISH").then(1).when(pl.col("sentiment") == "BEARISH").then(-1).otherwise(0)
                .cast(pl.Int8)
                .alias("direction"),
            )
            .with_columns(((pl.col("seen_ts") - pl.col("event_ts")) / 1000).alias("discovery_lag_s"))
        )
        if tr is not None:
            events = events.filter(pl.col("event_ts").is_between(tr.start_ms, tr.end_ms, closed="left"))
        if symbol is not None:
            coin = base_ccy(symbol)
            events = events.filter(pl.col("symbols").list.contains(coin) | pl.col("symbols").list.contains(MARKET_WIDE_TAG))
            events = events.with_columns(
                pl.when(pl.col("symbols").list.contains(coin)).then(pl.lit("DIRECT")).otherwise(pl.lit("MARKET")).alias("scope")
            )
        return events.with_columns(ts_to_time("event_ts")).sort("event_ts").collect()

    def price_series(self, inst_id: str, tr: TimeRange, step: str = "1s") -> pl.DataFrame:
        """High-resolution mid-price path with spread and aggressor flow, the base for event studies."""
        step_ms = duration_ms(step)
        book = (
            self.scan("orderbook", tr, [inst_id])
            .select("ts", "midPrice", "spread")
            .with_columns(bucket_expr(step_ms).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("midPrice").sort_by("ts").last().alias("mid"),
                pl.col("midPrice").max().alias("hi"),
                pl.col("midPrice").min().alias("lo"),
                (pl.col("spread") / pl.col("midPrice") * 1e4).mean().alias("spread_bps"),
            )
        )
        is_buy = pl.col("side") == "buy"
        flow = (
            self.trades(inst_id, tr)
            .with_columns(bucket_expr(step_ms).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.col("qty").sum().alias("volume"),
                (pl.col("qty").filter(is_buy).sum() - pl.col("qty").filter(~is_buy).sum()).alias("delta"),
            )
        )
        return (
            book.join(flow, on="bucket", how="left")
            .with_columns(pl.col("volume").fill_null(0.0), pl.col("delta").fill_null(0.0))
            .rename({"bucket": "bar_ts"})
            .sort("bar_ts")
            .collect()
        )

    def market_frame(self, inst_id: str, interval: str = "5m", tr: Optional[TimeRange] = None) -> pl.DataFrame:
        """Single-instrument, bar-aligned panel joining trades, book, signals, liquidations, funding and news.

        Bars exist wherever trades or book updates exist (no synthetic bars inside collector outages).
        Bars without trades are flat candles at the mid price with zero volume.
        """
        tr = tr or self.resolve_range()
        step = duration_ms(interval)
        candles = self.candles(inst_id, interval, tr).drop("instId", "time")
        book = self.orderbook_bars(inst_id, interval, tr)
        backbone = pl.concat([candles.select("ts"), book.select("ts")]).unique().sort("ts")
        frame = backbone.join(candles, on="ts", how="left").join(book, on="ts", how="left")
        frame = frame.join(self.signal_bars(inst_id, interval, tr), on="ts", how="left")
        frame = frame.join(self.liquidation_bars(inst_id, interval, tr), on="ts", how="left")
        funding_tr = tr.expand(before_ms=duration_ms("1d"))
        try:
            funding = self.funding(inst_id, funding_tr).select("ts", "funding_rate", "premium")
            frame = frame.sort("ts").join_asof(funding, on="ts", strategy="backward")
        except NoDataError:
            frame = frame.with_columns(pl.lit(None, pl.Float64).alias("funding_rate"), pl.lit(None, pl.Float64).alias("premium"))
        frame = frame.sort("ts").with_columns(
            pl.coalesce("close", "mid_close").alias("close"),
            pl.col("volume").fill_null(0.0),
            pl.col("notional").fill_null(0.0),
            pl.col("buy_volume").fill_null(0.0),
            pl.col("sell_volume").fill_null(0.0),
            pl.col("delta").fill_null(0.0),
            pl.col("trades").fill_null(0),
            pl.col("whale_buy_usd").fill_null(0.0),
            pl.col("whale_sell_usd").fill_null(0.0),
            pl.col("liq_long_usd").fill_null(0.0),
            pl.col("liq_short_usd").fill_null(0.0),
            pl.col("liq_count").fill_null(0),
        )
        frame = frame.with_columns(
            pl.coalesce("open", "close").alias("open"),
            pl.coalesce("high", "close").alias("high"),
            pl.coalesce("low", "close").alias("low"),
            pl.col("delta").cum_sum().alias("cvd"),
        ).collect()
        news = self.news(tr, symbol=inst_id)
        if news.height:
            counts = (
                news.with_columns((pl.col("event_ts") // step * step).alias("ts"))
                .group_by("ts")
                .agg(
                    pl.len().alias("news_count").cast(pl.Int32),
                    (pl.col("direction") > 0).sum().alias("news_bullish").cast(pl.Int32),
                    (pl.col("direction") < 0).sum().alias("news_bearish").cast(pl.Int32),
                    (pl.col("impact") == "HIGH").sum().alias("news_high").cast(pl.Int32),
                )
            )
            frame = frame.join(counts, on="ts", how="left")
        else:
            frame = frame.with_columns(
                pl.lit(None, pl.Int32).alias(c) for c in ("news_count", "news_bullish", "news_bearish", "news_high")
            )
        frame = frame.with_columns(
            pl.col(c).fill_null(0) for c in ("news_count", "news_bullish", "news_bearish", "news_high")
        )
        return frame.with_columns(ts_to_time(), pl.lit(inst_id).alias("instId")).select(
            "instId", "ts", "time", pl.exclude("instId", "ts", "time")
        )
