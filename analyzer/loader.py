"""Unified multi-venue market data layer (OKX + Binance + Bybit) built on Polars.

Every raw stream is normalized into one venue-tagged schema, then resampled onto a single
epoch-aligned bar grid so price, per-venue taker delta, Global CVD, liquidations, open interest,
funding and news line up row by row for any interval (1m, 5m, 15m, 1h, ...).

Conventions shared by all frames:

* ``ts`` is epoch milliseconds (exchange event time); bar frames carry ``time`` as ``Datetime[ms, UTC]``
  marking the bar open.
* Sizes are in base currency (``qty``), notionals in USD (USDT/USDC treated as 1:1).
* ``sign`` is the taker side: ``+1`` aggressive buy, ``-1`` aggressive sell.
* Liquidation ``side`` names the liquidated position: ``long`` (forced sell) or ``short`` (forced buy).
* Per-venue columns use the suffix ``_okx`` / ``_binance`` / ``_bybit``; unsuffixed columns are
  cross-venue aggregates.

Tick-level methods (``trades``, ``liquidations``, ``open_interest``, ``ticker``) read raw files; bar
methods read the 1-second base cache (``analyzer.cache``) and are exact re-aggregations of it.
"""

import logging
from functools import reduce
from typing import Dict, Iterable, List, Optional, Sequence, Tuple, Union

import polars as pl

from .cache import BASE_MS, BOOK_FLOOR_USD, CACHE_DIR, BaseCache
from .catalog import DataCatalog, NoDataError, TimeRange
from .config import (
    BINANCE,
    BYBIT,
    DATA_DIR,
    MARKET_WIDE_TAG,
    MIN_COVERAGE,
    OKX,
    STREAMS,
    Market,
    contract_value,
    duration_ms,
    parse_time_ms,
)

logger = logging.getLogger("analyzer.loader")

MarketLike = Union[str, Market]

TRADE_SCHEMA = {
    "venue": pl.String,
    "ts": pl.Int64,
    "px": pl.Float64,
    "qty": pl.Float64,
    "notional": pl.Float64,
    "sign": pl.Int8,
    "trade_id": pl.String,
}
LIQUIDATION_SCHEMA = {
    "venue": pl.String,
    "ts": pl.Int64,
    "side": pl.String,
    "px": pl.Float64,
    "qty": pl.Float64,
    "notional": pl.Float64,
}
OI_SCHEMA = {"venue": pl.String, "ts": pl.Int64, "oi": pl.Float64, "oi_usd": pl.Float64}
TICKER_SCHEMA = {
    "venue": pl.String,
    "ts": pl.Int64,
    "mark_px": pl.Float64,
    "index_px": pl.Float64,
    "funding_rate": pl.Float64,
}
NEWS_SCHEMA = {
    "ts": pl.Int64,
    "first_seen_ts": pl.Int64,
    "source": pl.String,
    "title": pl.String,
    "sentiment": pl.String,
    "impact": pl.String,
    "symbols": pl.List(pl.String),
    "scope": pl.String,
    "backfilled": pl.Boolean,
    "link": pl.String,
}

BAR_SECTIONS = ("trades", "liquidations", "oi", "ticker", "news")
_MAX_BARS = 2_000_000
_NEWS_BACKFILL_MS = 60 * 60_000
_STATE_LOOKBACK_MS = 15 * 60_000
_HEARTBEAT_WINDOW_MS = 60_000
_DENSE_STREAMS = ("trades", "x_trades", "orderbook", "x_ticker", "mark_price")
_ANCHOR_STREAMS = ("trades", "x_trades", "orderbook")


def _typed(lf: pl.LazyFrame, schema: Dict[str, pl.DataType]) -> pl.LazyFrame:
    present = lf.collect_schema()
    return lf.select([(pl.col(c) if c in present else pl.lit(None)).cast(t).alias(c) for c, t in schema.items()])


def _concat(frames: List[pl.LazyFrame], schema: Dict[str, pl.DataType]) -> pl.LazyFrame:
    frames = [_typed(f, schema) for f in frames]
    if not frames:
        return pl.LazyFrame(schema=schema)
    return pl.concat(frames, how="vertical") if len(frames) > 1 else frames[0]


def _pairs_filter(pairs: Sequence[Tuple[str, str]]) -> Optional[pl.Expr]:
    terms = [(pl.col("exchange") == v) & (pl.col("symbol") == s) for v, s in pairs]
    return reduce(lambda a, b: a | b, terms) if terms else None


def _to_time(col: str = "bucket") -> pl.Expr:
    return pl.col(col).cast(pl.Datetime("ms")).dt.replace_time_zone("UTC").alias("time")


def _spread(grid: pl.DataFrame, long: pl.DataFrame, venues: Sequence[str], fields: Sequence[str], key: str = "bucket") -> pl.DataFrame:
    """Long (key, venue, fields...) -> wide ``<field>_<venue>`` columns on the grid."""
    out = grid
    for v in venues:
        part = long.filter(pl.col("venue") == v).select(key, *[pl.col(f).alias(f"{f}_{v}") for f in fields])
        out = out.join(part, on=key, how="left", maintain_order="left")
    return out


class MarketDataLoader:
    """Entry point for analysis, features and the dashboard API.

    >>> loader = MarketDataLoader()
    >>> tr = loader.resolve_range("6h", interval="5m")
    >>> bars = loader.bars("BTC", "5m", tr)
    """

    def __init__(
        self,
        data_dir=DATA_DIR,
        catalog: Optional[DataCatalog] = None,
        cache_dir=CACHE_DIR,
        use_cache: bool = True,
    ):
        self.catalog = catalog or DataCatalog(data_dir)
        self.data_dir = self.catalog.data_dir
        self.cache = BaseCache(self.catalog, cache_dir, enabled=use_cache)

    @staticmethod
    def market(market: MarketLike, venues: Optional[Iterable[str]] = None) -> Market:
        resolved = market if isinstance(market, Market) else Market.resolve(market)
        return resolved.restrict(tuple(venues) if venues else None)

    def latest_ms(self) -> int:
        stamps = [s for s in (self.catalog.last_flush_ms(x) for x in _ANCHOR_STREAMS) if s]
        if not stamps:
            raise NoDataError(f"No market data under {self.data_dir}")
        return max(stamps)

    def earliest_ms(self) -> int:
        stamps = [s for s in (self.catalog.first_record_ms(x) for x in _ANCHOR_STREAMS) if s]
        if not stamps:
            raise NoDataError(f"No market data under {self.data_dir}")
        return min(stamps)

    def resolve_range(
        self,
        start: Optional[str] = "24h",
        end: Optional[str] = None,
        interval: Optional[str] = None,
    ) -> TimeRange:
        """Range from CLI/API strings, anchored at the newest data (not wall clock).

        ``start`` accepts ``all``, a lookback before ``end`` (``6h``), epoch ms or ISO time; ``end``
        defaults to the newest data. With ``interval`` the range is expanded to whole bars.
        """
        anchor = self.latest_ms()
        end_ms = parse_time_ms(end, anchor) or anchor + 1
        if start is None or str(start).strip().lower() in ("all", ""):
            start_ms = self.earliest_ms()
        else:
            start_ms = parse_time_ms(start, end_ms)
        tr = TimeRange(max(start_ms, 0), end_ms)
        return tr.align(duration_ms(interval)) if interval else tr

    def _external(self, m: Market) -> List[Tuple[str, str]]:
        return [(v, m.symbol(v)) for v in m.venues if v != OKX]

    def trades(self, market: MarketLike, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.LazyFrame:
        """Taker prints of every leg in ``TRADE_SCHEMA``; OKX swap contracts converted to base."""
        m = self.market(market, venues)
        frames = []
        if OKX in m.legs:
            ct = contract_value(m.okx_inst, self.data_dir)
            frames.append(
                self.catalog.scan("trades", time_range, ["instId", "tradeId", "px", "sz", "side", "ts"])
                .filter(pl.col("instId") == m.okx_inst)
                .with_columns(pl.lit(OKX).alias("venue"), (pl.col("sz") * ct).alias("qty"), pl.col("tradeId").alias("trade_id"))
            )
        condition = _pairs_filter(self._external(m))
        if condition is not None:
            frames.append(
                self.catalog.scan("x_trades", time_range, ["exchange", "symbol", "trade_id", "px", "qty", "side", "ts"])
                .filter(condition)
                .with_columns(pl.col("exchange").alias("venue"))
            )
        frames = [
            f.with_columns(
                (pl.col("px") * pl.col("qty")).alias("notional"),
                pl.when(pl.col("side") == "buy").then(1).otherwise(-1).alias("sign"),
            )
            for f in frames
        ]
        return _concat(frames, TRADE_SCHEMA).filter(pl.col("px") > 0).sort("ts", maintain_order=True)

    def liquidations(self, market: MarketLike, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.LazyFrame:
        """Forced orders of every leg in ``LIQUIDATION_SCHEMA`` (bankruptcy / average fill price).

        Binance publishes at most one liquidation per symbol per second, so its totals are a lower
        bound; OKX and Bybit stream every order. OKX can deliver liquidations hours late, which the
        catalog covers by scanning files flushed up to two days after the range.
        """
        m = self.market(market, venues)
        frames = []
        if OKX in m.legs and m.kind == "swap":
            ct = contract_value(m.okx_inst, self.data_dir)
            frames.append(
                self.catalog.scan("liquidations", time_range, ["instId", "side", "bkPx", "sz", "ts"])
                .filter(pl.col("instId") == m.okx_inst)
                .with_columns(pl.lit(OKX).alias("venue"), pl.col("bkPx").alias("px"), (pl.col("sz") * ct).alias("qty"))
            )
        condition = _pairs_filter(self._external(m))
        if condition is not None:
            frames.append(
                self.catalog.scan("x_liquidations", time_range, ["exchange", "symbol", "side", "px", "avg_px", "qty", "ts"])
                .filter(condition)
                .with_columns(
                    pl.col("exchange").alias("venue"),
                    pl.when(pl.col("avg_px") > 0).then(pl.col("avg_px")).otherwise(pl.col("px")).alias("px"),
                )
            )
        frames = [
            f.with_columns(
                pl.when(pl.col("side") == "sell").then(pl.lit("long")).otherwise(pl.lit("short")).alias("side"),
                (pl.col("px") * pl.col("qty")).alias("notional"),
            )
            for f in frames
        ]
        return (
            _concat(frames, LIQUIDATION_SCHEMA)
            .filter(pl.col("qty") > 0)
            .unique(subset=["venue", "ts", "side", "px", "qty"], keep="first", maintain_order=True)
            .sort("ts")
        )

    def open_interest(self, market: MarketLike, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.LazyFrame:
        """Open interest samples per venue in ``OI_SCHEMA`` (base units and USD)."""
        m = self.market(market, venues)
        frames = []
        if OKX in m.legs and m.kind == "swap":
            frames.append(
                self.catalog.scan("open_interest", time_range, ["instId", "oiCcy", "oiUsd", "ts"])
                .filter(pl.col("instId") == m.okx_inst)
                .with_columns(pl.lit(OKX).alias("venue"), pl.col("oiCcy").alias("oi"), pl.col("oiUsd").alias("oi_usd"))
            )
        condition = _pairs_filter(self._external(m))
        if condition is not None:
            frames.append(
                self.catalog.scan("x_open_interest", time_range, ["exchange", "symbol", "oi", "oi_usd", "ts"])
                .filter(condition)
                .with_columns(pl.col("exchange").alias("venue"))
            )
        return _concat(frames, OI_SCHEMA).filter(pl.col("oi") > 0).sort("ts")

    def ticker(self, market: MarketLike, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.LazyFrame:
        """Mark / index / funding samples per venue in ``TICKER_SCHEMA``.

        OKX publishes the three values on separate channels, so each OKX row carries one non-null
        field; bar resampling takes the last non-null value per field.
        """
        m = self.market(market, venues)
        frames = []
        if OKX in m.legs:
            frames.append(
                self.catalog.scan("mark_price", time_range, ["instId", "markPx", "ts"])
                .filter(pl.col("instId") == m.okx_inst)
                .select(pl.lit(OKX).alias("venue"), "ts", pl.col("markPx").alias("mark_px"))
            )
            frames.append(
                self.catalog.scan("index_price", time_range, ["instId", "idxPx", "ts"])
                .filter(pl.col("instId") == m.okx_index)
                .select(pl.lit(OKX).alias("venue"), "ts", pl.col("idxPx").alias("index_px"))
            )
            if m.kind == "swap":
                frames.append(
                    self.catalog.scan("funding", time_range, ["instId", "fundingRate", "ts"])
                    .filter(pl.col("instId") == m.okx_inst)
                    .select(pl.lit(OKX).alias("venue"), "ts", pl.col("fundingRate").alias("funding_rate"))
                )
        condition = _pairs_filter(self._external(m))
        if condition is not None:
            frames.append(
                self.catalog.scan("x_ticker", time_range, ["exchange", "symbol", "mark_px", "index_px", "funding_rate", "ts"])
                .filter(condition)
                .with_columns(pl.col("exchange").alias("venue"))
            )
        return _concat(frames, TICKER_SCHEMA).sort("ts")

    def news(
        self,
        time_range: Optional[TimeRange] = None,
        asset: Optional[str] = None,
        include_backfill: bool = True,
    ) -> pl.DataFrame:
        """Deduplicated headlines in ``NEWS_SCHEMA`` sorted by event time.

        ``ts`` is the publication time when plausible, otherwise the first time the collector saw
        the item. ``scope`` is ``direct`` (tags the asset), ``market`` (market-wide ``CRYPTO``) or
        ``other``; with ``asset`` set, ``other`` rows are dropped. ``backfilled`` marks items first
        seen more than an hour after publication (feed history), unreliable for event timing.
        """
        raw = self.catalog.scan(
            "news", None, ["ts", "local_ts", "source", "title", "sentiment", "impact", "related_symbols", "link"]
        )
        key = (
            pl.when(pl.col("link").fill_null("") != "")
            .then(pl.col("link"))
            .otherwise(pl.col("source").fill_null("") + "|" + pl.col("title").fill_null(""))
        )
        frame = (
            raw.with_columns(key.alias("_key"))
            .sort("local_ts")
            .unique(subset=["_key"], keep="first", maintain_order=True)
            .with_columns(
                pl.when((pl.col("ts") > 0) & (pl.col("ts") <= pl.col("local_ts") + 10 * 60_000))
                .then(pl.col("ts"))
                .otherwise(pl.col("local_ts"))
                .alias("event_ts"),
                pl.col("related_symbols")
                .fill_null(MARKET_WIDE_TAG)
                .str.to_uppercase()
                .str.split(",")
                .list.eval(pl.element().str.strip_chars())
                .list.eval(pl.element().filter(pl.element() != ""))
                .alias("symbols"),
            )
            .with_columns(
                pl.col("local_ts").alias("first_seen_ts"),
                ((pl.col("local_ts") - pl.col("event_ts")) > _NEWS_BACKFILL_MS).alias("backfilled"),
                pl.col("sentiment").fill_null("NEUTRAL").str.to_uppercase(),
                pl.col("impact").fill_null("LOW").str.to_uppercase(),
            )
            .drop("ts")
            .rename({"event_ts": "ts"})
        )
        market_wide = pl.col("symbols").list.contains(MARKET_WIDE_TAG)
        if asset:
            base = Market.resolve(asset).base
            scope = (
                pl.when(pl.col("symbols").list.contains(base))
                .then(pl.lit("direct"))
                .when(market_wide)
                .then(pl.lit("market"))
                .otherwise(pl.lit("other"))
            )
        else:
            scope = pl.when(market_wide).then(pl.lit("market")).otherwise(pl.lit("direct"))
        frame = frame.with_columns(scope.alias("scope"))
        if asset:
            frame = frame.filter(pl.col("scope") != "other")
        if time_range is not None:
            frame = frame.filter(pl.col("ts").is_between(time_range.start_ms, time_range.end_ms, closed="left"))
        if not include_backfill:
            frame = frame.filter(~pl.col("backfilled"))
        return _typed(frame, NEWS_SCHEMA).sort("ts").collect()

    def _frame_setup(self, market: MarketLike, interval: str, time_range: TimeRange, venues) -> Tuple[Market, int, TimeRange, pl.DataFrame]:
        m = self.market(market, venues)
        every_ms = duration_ms(interval)
        if every_ms % BASE_MS:
            raise ValueError(f"Interval {interval} must be a whole number of seconds")
        aligned = time_range.align(every_ms)
        count = aligned.duration_ms // every_ms
        if count > _MAX_BARS:
            raise ValueError(f"{count} bars requested; use a larger interval or a shorter range")
        grid = pl.DataFrame({"bucket": pl.int_range(aligned.start_ms, aligned.end_ms, every_ms, eager=True, dtype=pl.Int64)})
        return m, every_ms, aligned, grid

    def _state_base(self, m: Market, aligned: TimeRange, every_ms: int, sources: List[Tuple[str, List[Tuple[str, str]]]], fields: Sequence[str]) -> pl.DataFrame:
        """Last value per (bar, venue) for state series, seeded from a short lookback before the range."""
        lookback = TimeRange(max(aligned.start_ms - _STATE_LOOKBACK_MS, 0), aligned.end_ms)
        parts = [self.cache.scan(kind, lookback, pairs) for kind, pairs in sources if pairs]
        if not parts:
            return pl.DataFrame(schema={"bucket": pl.Int64, "venue": pl.String, **{f: pl.Float64 for f in fields}})
        return (
            pl.concat(parts, how="vertical")
            .sort("bucket", maintain_order=True)
            .with_columns((pl.max_horizontal(pl.col("bucket"), pl.lit(aligned.start_ms)) // every_ms * every_ms).alias("bucket"))
            .group_by("bucket", "venue", maintain_order=True)
            .agg([pl.col(f).drop_nulls().last().alias(f) for f in fields])
            .collect()
        )

    def complete_until_ms(self, market: MarketLike) -> Optional[int]:
        """Time up to which every trade and heartbeat stream of the market has been flushed to disk."""
        m = self.market(market)
        streams = []
        if OKX in m.legs:
            streams += ["trades", "mark_price" if m.kind == "swap" else "index_price"]
        if self._external(m):
            streams += ["x_trades", "x_ticker"]
        stamps = [s for s in (self.catalog.last_flush_ms(x) for x in streams) if s]
        return min(stamps) if stamps else None

    def _heartbeat(self, m: Market, aligned: TimeRange, every_ms: int) -> pl.DataFrame:
        """Seconds per (bar, venue) in which the venue delivered a trade or a ticker sample.

        Tickers arrive about once per second even when nobody trades, so a low count means the
        feed (or the collector) was down rather than the market being quiet.
        """
        sources = []
        if OKX in m.legs:
            okx_tick = ("mark_price", m.okx_inst) if m.kind == "swap" else ("index_price", m.okx_index)
            sources += [("trades", [(OKX, m.okx_inst)]), (okx_tick[0], [(OKX, okx_tick[1])])]
        if self._external(m):
            sources += [("x_trades", self._external(m)), ("x_ticker", self._external(m))]
        parts = [self.cache.scan(kind, aligned, pairs).select("venue", "bucket") for kind, pairs in sources]
        return (
            pl.concat(parts, how="vertical")
            .group_by((pl.col("bucket") // every_ms * every_ms).alias("bar"), "venue")
            .agg(pl.col("bucket").n_unique().cast(pl.Int64).alias("live_s"))
            .rename({"bar": "bucket"})
            .collect()
        )

    def trade_bars(self, market: MarketLike, interval: str, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.DataFrame:
        """OHLCV plus per-venue taker flow, Global CVD and data-quality flags on a full grid.

        Columns: ``open/high/low/close`` (primary venue; when it has no trades in the bar, the first
        other venue that does, named in ``price_venue``; null only if no venue traded), ``vwap``,
        ``volume`` (base), ``volume_usd``, ``buy_usd``, ``sell_usd``, ``delta_usd``, ``cvd_usd``,
        ``trades``, ``whale_buy_usd``, ``whale_sell_usd`` (prints >= ``WHALE_NOTIONAL_USD``),
        ``leader`` (venue with the largest absolute delta); per venue ``close_<v>``, ``volume_usd_<v>``,
        ``buy_usd_<v>``, ``sell_usd_<v>``, ``delta_usd_<v>``, ``cvd_usd_<v>``, ``trades_<v>`` and
        ``delta_share_<v>`` (venue delta / sum of absolute venue deltas). CVD starts at the range start.

        Quality flags: ``coverage_<v>`` is the share of the bar's elapsed seconds in which the venue
        delivered data; ``data_ok_<v>`` is ``coverage_<v> >= MIN_COVERAGE`` and ``data_ok`` requires all
        venues. Zero volume with ``data_ok_<v>`` false means missing data, not a quiet market.
        ``closed`` is false for bars extending past ``complete_until_ms`` (still being written).
        """
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, venues)
        complete_until = self.complete_until_ms(m) or aligned.start_ms
        parts = []
        if OKX in m.legs:
            parts.append(self.cache.scan("trades", aligned, [(OKX, m.okx_inst)]))
        if self._external(m):
            parts.append(self.cache.scan("x_trades", aligned, self._external(m)))
        per_venue = (
            pl.concat(parts, how="vertical")
            .with_columns((pl.col("bucket") // every_ms * every_ms).alias("bucket"))
            .sort("bucket", "first_ts", maintain_order=True)
            .group_by("bucket", "venue", maintain_order=True)
            .agg(
                pl.col("open").first(),
                pl.col("high").max(),
                pl.col("low").min(),
                pl.col("close").last(),
                *[pl.col(c).sum() for c in ("qty", "buy_usd", "sell_usd", "whale_buy_usd", "whale_sell_usd", "trades")],
            )
            .collect()
        )
        ohlc = ("open", "high", "low", "close")
        flows = ("qty", "buy_usd", "sell_usd", "whale_buy_usd", "whale_sell_usd", "trades")
        frame = _spread(grid, per_venue, m.venues, ohlc + flows)
        window = max(every_ms, _HEARTBEAT_WINDOW_MS)
        beats = self._heartbeat(m, aligned.align(window), window).rename({"bucket": "window"})
        frame = _spread(
            frame.with_columns((pl.col("bucket") // window * window).alias("window")), beats, m.venues, ("live_s",), key="window"
        ).drop("window")
        price_order = [m.primary] + [v for v in m.venues if v != m.primary]
        source = pl.lit(None, dtype=pl.String)
        for v in reversed(price_order):
            source = pl.when(pl.col(f"close_{v}").is_not_null()).then(pl.lit(v)).otherwise(source)
        window = max(every_ms, _HEARTBEAT_WINDOW_MS)
        window_start = pl.col("bucket") // window * window
        elapsed_s = (pl.min_horizontal(window_start + window, pl.lit(complete_until)) - window_start).clip(0, window) / BASE_MS
        frame = frame.with_columns(
            *[pl.coalesce([pl.col(f"{f}_{v}") for v in price_order]).alias(f) for f in ohlc],
            source.alias("price_venue"),
            ((pl.col("bucket") + every_ms) <= complete_until).alias("closed"),
            *[
                pl.when(elapsed_s > 0)
                .then((pl.col(f"live_s_{v}").fill_null(0) / elapsed_s).clip(0.0, 1.0))
                .alias(f"coverage_{v}")
                for v in m.venues
            ],
        ).with_columns(
            *[pl.col(f"coverage_{v}").fill_null(0.0).ge(MIN_COVERAGE).alias(f"data_ok_{v}") for v in m.venues],
        ).with_columns(pl.all_horizontal([pl.col(f"data_ok_{v}") for v in m.venues]).alias("data_ok"))
        zero = [f"{f}_{v}" for v in m.venues for f in flows]
        frame = frame.with_columns([pl.col(c).fill_null(0) for c in zero]).with_columns(
            [(pl.col(f"buy_usd_{v}") + pl.col(f"sell_usd_{v}")).alias(f"volume_usd_{v}") for v in m.venues]
            + [(pl.col(f"buy_usd_{v}") - pl.col(f"sell_usd_{v}")).alias(f"delta_usd_{v}") for v in m.venues]
        )
        deltas = [pl.col(f"delta_usd_{v}") for v in m.venues]
        abs_total = pl.sum_horizontal([d.abs() for d in deltas])
        total = lambda name: pl.sum_horizontal([pl.col(f"{name}_{v}") for v in m.venues]).alias(name)
        frame = (
            frame.with_columns(
                *[total(n) for n in ("qty", "buy_usd", "sell_usd", "whale_buy_usd", "whale_sell_usd", "trades")],
                *[d.cum_sum().alias(f"cvd_usd_{v}") for v, d in zip(m.venues, deltas)],
                *[pl.when(abs_total > 0).then(d / abs_total).alias(f"delta_share_{v}") for v, d in zip(m.venues, deltas)],
                pl.when(abs_total > 0)
                .then(pl.concat_list([d.abs() for d in deltas]).list.arg_max())
                .replace_strict(dict(enumerate(m.venues)), default=None, return_dtype=pl.String)
                .alias("leader"),
            )
            .with_columns(
                (pl.col("buy_usd") + pl.col("sell_usd")).alias("volume_usd"),
                (pl.col("buy_usd") - pl.col("sell_usd")).alias("delta_usd"),
            )
            .with_columns(
                pl.col("delta_usd").cum_sum().alias("cvd_usd"),
                pl.when(pl.col("qty") > 0).then(pl.col("volume_usd") / pl.col("qty")).alias("vwap"),
                pl.col("qty").alias("volume"),
            )
        )
        head = [
            "open", "high", "low", "close", "price_venue", "closed", "data_ok", "vwap", "volume", "volume_usd",
            "buy_usd", "sell_usd", "delta_usd", "cvd_usd", "trades", "whale_buy_usd", "whale_sell_usd", "leader",
        ]
        per = ("close", "volume_usd", "buy_usd", "sell_usd", "delta_usd", "cvd_usd", "trades", "delta_share", "coverage", "data_ok")
        return frame.select(_to_time(), *head, *[f"{n}_{v}" for v in m.venues for n in per])

    def liquidation_bars(self, market: MarketLike, interval: str, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.DataFrame:
        """Liquidated USD per bar split long/short, per venue and in total.

        Columns: ``liq_long_usd``, ``liq_short_usd``, ``liq_usd``, ``liq_net_usd`` (short minus long;
        positive means shorts were squeezed), ``liq_count``, ``liq_max_usd`` and per venue
        ``liq_long_usd_<v>`` / ``liq_short_usd_<v>``.
        """
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, venues)
        long_side = pl.col("side") == "long"
        per_venue = (
            self.liquidations(m, aligned)
            .with_columns((pl.col("ts") // every_ms * every_ms).alias("bucket"))
            .group_by("bucket", "venue")
            .agg(
                pl.col("notional").filter(long_side).sum().alias("liq_long_usd"),
                pl.col("notional").filter(~long_side).sum().alias("liq_short_usd"),
                pl.len().cast(pl.Int64).alias("liq_count"),
                pl.col("notional").max().alias("liq_max_usd"),
            )
            .collect()
        )
        fields = ("liq_long_usd", "liq_short_usd", "liq_count", "liq_max_usd")
        frame = _spread(grid, per_venue, m.venues, fields)
        names = [f"{f}_{v}" for v in m.venues for f in fields]
        frame = frame.with_columns([pl.col(n).fill_null(0) for n in names]).with_columns(
            pl.sum_horizontal([pl.col(f"liq_long_usd_{v}") for v in m.venues]).alias("liq_long_usd"),
            pl.sum_horizontal([pl.col(f"liq_short_usd_{v}") for v in m.venues]).alias("liq_short_usd"),
            pl.sum_horizontal([pl.col(f"liq_count_{v}") for v in m.venues]).alias("liq_count"),
            pl.max_horizontal([pl.col(f"liq_max_usd_{v}") for v in m.venues]).alias("liq_max_usd"),
        ).with_columns(
            (pl.col("liq_long_usd") + pl.col("liq_short_usd")).alias("liq_usd"),
            (pl.col("liq_short_usd") - pl.col("liq_long_usd")).alias("liq_net_usd"),
        )
        head = ["liq_long_usd", "liq_short_usd", "liq_usd", "liq_net_usd", "liq_count", "liq_max_usd"]
        per = [f"{n}_{v}" for v in m.venues for n in ("liq_long_usd", "liq_short_usd")]
        return frame.select(_to_time(), *head, *per)

    def oi_bars(self, market: MarketLike, interval: str, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.DataFrame:
        """Open interest at bar close per venue (forward filled) and aggregated.

        ``oi_usd`` sums the venues that have reported so far; ``oi_delta_usd`` sums per-venue changes,
        so a venue appearing mid-range does not create a fake jump. ``oi_venues`` counts reporters.
        """
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, venues)
        sources = []
        if OKX in m.legs and m.kind == "swap":
            sources.append(("open_interest", [(OKX, m.okx_inst)]))
        sources.append(("x_open_interest", self._external(m)))
        state = self._state_base(m, aligned, every_ms, sources, ("oi", "oi_usd"))
        frame = _spread(grid, state, m.venues, ("oi", "oi_usd"))
        usd = [f"oi_usd_{v}" for v in m.venues]
        frame = (
            frame.with_columns([pl.col(f"oi_{v}").forward_fill() for v in m.venues] + [pl.col(c).forward_fill() for c in usd])
            .with_columns([pl.col(f"oi_usd_{v}").diff().alias(f"oi_delta_usd_{v}") for v in m.venues])
            .with_columns(
                pl.when(pl.any_horizontal([pl.col(c).is_not_null() for c in usd])).then(pl.sum_horizontal(usd)).alias("oi_usd"),
                pl.when(pl.any_horizontal([pl.col(f"oi_delta_usd_{v}").is_not_null() for v in m.venues]))
                .then(pl.sum_horizontal([f"oi_delta_usd_{v}" for v in m.venues]))
                .alias("oi_delta_usd"),
                pl.sum_horizontal([pl.col(c).is_not_null().cast(pl.Int8) for c in usd]).cast(pl.Int8).alias("oi_venues"),
            )
        )
        per = [f"{n}_{v}" for v in m.venues for n in ("oi", "oi_usd", "oi_delta_usd")]
        return frame.select(_to_time(), "oi_usd", "oi_delta_usd", "oi_venues", *per)

    def ticker_bars(self, market: MarketLike, interval: str, time_range: TimeRange, venues: Optional[Iterable[str]] = None) -> pl.DataFrame:
        """Mark, index, premium and funding at bar close per venue (forward filled).

        ``premium_bps_<v>`` is ``(mark / index - 1) * 1e4``; ``funding_rate`` averages the venues'
        current-period predicted rates as each venue publishes them.
        """
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, venues)
        sources = []
        if OKX in m.legs:
            sources += [("mark_price", [(OKX, m.okx_inst)]), ("index_price", [(OKX, m.okx_index)])]
            if m.kind == "swap":
                sources.append(("funding", [(OKX, m.okx_inst)]))
        sources.append(("x_ticker", self._external(m)))
        fields = ("mark_px", "index_px", "funding_rate")
        state = self._state_base(m, aligned, every_ms, sources, fields)
        frame = _spread(grid, state, m.venues, fields)
        frame = frame.with_columns([pl.col(f"{f}_{v}").forward_fill() for v in m.venues for f in fields]).with_columns(
            [((pl.col(f"mark_px_{v}") / pl.col(f"index_px_{v}") - 1) * 1e4).alias(f"premium_bps_{v}") for v in m.venues]
            + [pl.mean_horizontal([pl.col(f"funding_rate_{v}") for v in m.venues]).alias("funding_rate")]
        )
        per = [f"{n}_{v}" for v in m.venues for n in ("mark_px", "index_px", "premium_bps", "funding_rate")]
        return frame.select(_to_time(), "funding_rate", *per)

    def news_bars(self, market: MarketLike, interval: str, time_range: TimeRange) -> pl.DataFrame:
        """Headline counts per bar for the asset (direct + market-wide), by impact and sentiment."""
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, None)
        counts = (
            self.news(aligned, asset=m.base)
            .with_columns((pl.col("ts") // every_ms * every_ms).alias("bucket"))
            .group_by("bucket")
            .agg(
                pl.len().cast(pl.Int64).alias("news_count"),
                (pl.col("impact") == "HIGH").sum().cast(pl.Int64).alias("news_high"),
                (pl.col("sentiment") == "BULLISH").sum().cast(pl.Int64).alias("news_bullish"),
                (pl.col("sentiment") == "BEARISH").sum().cast(pl.Int64).alias("news_bearish"),
                (pl.col("scope") == "direct").sum().cast(pl.Int64).alias("news_direct"),
            )
        )
        names = [c for c in counts.columns if c != "bucket"]
        return grid.join(counts, on="bucket", how="left", maintain_order="left").with_columns([pl.col(n).fill_null(0) for n in names]).select(_to_time(), *names)

    def spot_trade_bars(self, market: MarketLike, interval: str, time_range: TimeRange) -> pl.DataFrame:
        """Spot taker delta and cumulative CVD for Binance and Coinbase, plus Coinbase VWAP."""
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, None)
        base = m.base
        binance_sym = f"{base}USDT"
        coinbase_sym = f"{base}-USD"
        spot_files = self.catalog.files("x_spot_trades")
        cols = [
            "spot_delta_usd_binance",
            "spot_cvd_usd_binance",
            "spot_delta_usd_coinbase",
            "spot_cvd_usd_coinbase",
            "spot_cvd_usd",
            "coinbase_vwap",
        ]
        if not spot_files:
            return grid.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in cols]).select(_to_time(), *cols)

        raw = self.catalog.scan("x_spot_trades", aligned, ["exchange", "symbol", "ts", "px", "qty", "side"])
        trades = (
            raw.filter(
                ((pl.col("exchange") == BINANCE) & (pl.col("symbol") == binance_sym))
                | ((pl.col("exchange") == "coinbase") & (pl.col("symbol") == coinbase_sym))
            )
            .collect()
        )
        if trades.is_empty():
            return grid.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in cols]).select(_to_time(), *cols)

        has_binance = not trades.filter(pl.col("exchange") == BINANCE).is_empty()
        has_coinbase = not trades.filter(pl.col("exchange") == "coinbase").is_empty()

        notional = pl.col("px") * pl.col("qty")
        sign = pl.when(pl.col("side") == "buy").then(1).otherwise(-1)
        trades_binned = (
            trades.with_columns(
                (pl.col("ts") // every_ms * every_ms).alias("bucket"),
                (notional * sign).alias("delta_usd"),
                notional.alias("notional"),
            )
            .group_by(["bucket", "exchange"])
            .agg(
                pl.col("delta_usd").sum().alias("delta_usd"),
                pl.col("notional").sum().alias("vol_usd"),
                pl.col("qty").sum().alias("vol_qty"),
            )
        )

        frame = grid
        if has_binance:
            b_df = trades_binned.filter(pl.col("exchange") == BINANCE).select(
                "bucket", pl.col("delta_usd").alias("spot_delta_usd_binance")
            )
            frame = (
                frame.join(b_df, on="bucket", how="left")
                .with_columns(pl.col("spot_delta_usd_binance").fill_null(0.0))
                .with_columns(pl.col("spot_delta_usd_binance").cum_sum().alias("spot_cvd_usd_binance"))
            )
        else:
            frame = frame.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("spot_delta_usd_binance"),
                pl.lit(None, dtype=pl.Float64).alias("spot_cvd_usd_binance"),
            )

        if has_coinbase:
            cb_df = (
                trades_binned.filter(pl.col("exchange") == "coinbase")
                .with_columns(
                    pl.when(pl.col("vol_qty") > 0)
                    .then(pl.col("vol_usd") / pl.col("vol_qty"))
                    .otherwise(None)
                    .alias("coinbase_vwap")
                )
                .select(
                    "bucket",
                    pl.col("delta_usd").alias("spot_delta_usd_coinbase"),
                    "coinbase_vwap",
                )
            )
            frame = (
                frame.join(cb_df, on="bucket", how="left")
                .with_columns(pl.col("spot_delta_usd_coinbase").fill_null(0.0))
                .with_columns(pl.col("spot_delta_usd_coinbase").cum_sum().alias("spot_cvd_usd_coinbase"))
            )
        else:
            frame = frame.with_columns(
                pl.lit(None, dtype=pl.Float64).alias("spot_delta_usd_coinbase"),
                pl.lit(None, dtype=pl.Float64).alias("spot_cvd_usd_coinbase"),
                pl.lit(None, dtype=pl.Float64).alias("coinbase_vwap"),
            )

        if has_binance and has_coinbase:
            frame = frame.with_columns(
                (pl.col("spot_cvd_usd_binance") + pl.col("spot_cvd_usd_coinbase")).alias("spot_cvd_usd")
            )
        elif has_binance:
            frame = frame.with_columns(pl.col("spot_cvd_usd_binance").alias("spot_cvd_usd"))
        elif has_coinbase:
            frame = frame.with_columns(pl.col("spot_cvd_usd_coinbase").alias("spot_cvd_usd"))
        else:
            frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias("spot_cvd_usd"))

        return frame.select(_to_time(), *cols)

    def positioning_bars(self, market: MarketLike, interval: str, time_range: TimeRange) -> pl.DataFrame:
        """Positioning metrics per bar: OKX account ratio, Binance global/top ratios, and Bybit buy ratio."""
        m, every_ms, aligned, grid = self._frame_setup(market, interval, time_range, None)
        base = m.base
        cols = [
            "okx_account_ratio",
            "binance_global_account_ratio",
            "binance_top_trader_position_ratio",
            "bybit_buy_ratio",
        ]
        lookback = TimeRange(max(aligned.start_ms - 2 * 3600_000, 0), aligned.end_ms)
        pos_files = self.catalog.files("x_positioning")
        rubik_files = self.catalog.files("rubik")
        if not pos_files and not rubik_files:
            return grid.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in cols]).select(_to_time(), *cols)

        raw_pos = (
            self.catalog.scan("x_positioning", lookback, ["exchange", "symbol", "metric", "ts", "field", "value"])
            if pos_files
            else pl.LazyFrame(schema={"exchange": pl.String, "symbol": pl.String, "metric": pl.String, "ts": pl.Int64, "field": pl.String, "value": pl.Float64})
        )
        raw_rubik = (
            self.catalog.scan("rubik", lookback, ["metric", "ccy", "instId", "ts", "field", "value"])
            if rubik_files
            else pl.LazyFrame(schema={"metric": pl.String, "ccy": pl.String, "instId": pl.String, "ts": pl.Int64, "field": pl.String, "value": pl.Float64})
        )

        binance_sym = f"{base}USDT"
        okx_series = (
            raw_rubik.filter((pl.col("metric") == "long_short_account_ratio") & (pl.col("field") == "ratio") & (pl.col("ccy") == base))
            .select(["ts", pl.col("value")])
            .collect()
        )
        binance_global = (
            raw_pos.filter((pl.col("exchange") == BINANCE) & (pl.col("symbol") == binance_sym) & (pl.col("metric") == "global_long_short_account_ratio") & (pl.col("field") == "longShortRatio"))
            .select(["ts", pl.col("value")])
            .collect()
        )
        binance_top = (
            raw_pos.filter((pl.col("exchange") == BINANCE) & (pl.col("symbol") == binance_sym) & (pl.col("metric") == "top_trader_position_ratio") & (pl.col("field") == "longShortRatio"))
            .select(["ts", pl.col("value")])
            .collect()
        )
        bybit_buy = (
            raw_pos.filter((pl.col("exchange") == BYBIT) & (pl.col("symbol") == binance_sym) & (pl.col("metric") == "account_ratio") & (pl.col("field") == "buyRatio"))
            .select(["ts", pl.col("value")])
            .collect()
        )

        series_map = [
            ("okx_account_ratio", okx_series),
            ("binance_global_account_ratio", binance_global),
            ("binance_top_trader_position_ratio", binance_top),
            ("bybit_buy_ratio", bybit_buy),
        ]
        start_ms = aligned.start_ms
        frame = grid
        for name, s_df in series_map:
            if not s_df.is_empty():
                b = (
                    s_df.sort("ts")
                    .with_columns(pl.max_horizontal(pl.col("ts") // every_ms * every_ms, pl.lit(start_ms)).alias("bucket"))
                    .group_by("bucket")
                    .agg(pl.col("value").last().alias(name))
                )
                frame = frame.join(b, on="bucket", how="left").with_columns(pl.col(name).forward_fill())
            else:
                frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias(name))

        return frame.select(_to_time(), *cols)

    def bars(
        self,
        market: MarketLike,
        interval: str,
        time_range: TimeRange,
        venues: Optional[Iterable[str]] = None,
        sections: Sequence[str] = BAR_SECTIONS,
    ) -> pl.DataFrame:
        """One aligned frame per bar joining the requested ``sections`` of ``BAR_SECTIONS``."""
        unknown = set(sections) - set(BAR_SECTIONS)
        if unknown or not sections:
            raise ValueError(f"Sections must be a non-empty subset of {BAR_SECTIONS}, got {list(sections)}")
        m = self.market(market, venues)
        builders = {
            "trades": lambda: self.trade_bars(m, interval, time_range),
            "liquidations": lambda: self.liquidation_bars(m, interval, time_range),
            "oi": lambda: self.oi_bars(m, interval, time_range),
            "ticker": lambda: self.ticker_bars(m, interval, time_range),
            "news": lambda: self.news_bars(m, interval, time_range),
        }
        frames = [builders[s]() for s in BAR_SECTIONS if s in sections]
        frame = reduce(lambda a, b: a.join(b, on="time", how="left", maintain_order="left"), frames)
        weighted = [v for v in m.venues if f"funding_rate_{v}" in frame.columns and f"oi_usd_{v}" in frame.columns]
        if weighted:
            reported = [pl.col(f"funding_rate_{v}").is_not_null() & pl.col(f"oi_usd_{v}").is_not_null() for v in weighted]
            weight = pl.sum_horizontal([pl.when(r).then(pl.col(f"oi_usd_{v}")) for v, r in zip(weighted, reported)])
            value = pl.sum_horizontal([pl.when(r).then(pl.col(f"funding_rate_{v}") * pl.col(f"oi_usd_{v}")) for v, r in zip(weighted, reported)])
            frame = frame.with_columns(pl.when(weight > 0).then(value / weight).alias("funding_rate_oiw"))

        spot = self.spot_trade_bars(m, interval, time_range)
        frame = frame.join(spot, on="time", how="left", maintain_order="left")
        if "index_px_okx" in frame.columns and "coinbase_vwap" in frame.columns:
            frame = frame.with_columns(
                pl.when(
                    pl.col("coinbase_vwap").is_not_null()
                    & pl.col("index_px_okx").is_not_null()
                    & (pl.col("index_px_okx") > 0)
                )
                .then(((pl.col("coinbase_vwap") / pl.col("index_px_okx")) - 1.0) * 1e4)
                .otherwise(None)
                .alias("coinbase_premium_bps")
            ).drop("coinbase_vwap")
        else:
            frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias("coinbase_premium_bps")).drop("coinbase_vwap")

        return frame

    def book_levels(
        self,
        market: MarketLike,
        time_range: TimeRange,
        source: str = "depth",
        min_usd: float = BOOK_FLOOR_USD,
        venue: str = OKX,
    ) -> pl.DataFrame:
        """Order book levels worth at least ``min_usd`` for the specified venue (OKX, Binance, Bybit).

        ``source`` is ``depth`` (400 levels every 5 s) or ``book_full`` (5000 levels every 60 s).
        Columns: ts, side (bid/ask), px, size (base), usd.
        """
        if source not in ("depth", "book_full"):
            raise ValueError("source must be 'depth' or 'book_full'")
        if min_usd < BOOK_FLOOR_USD:
            raise ValueError(f"min_usd below the cached floor {BOOK_FLOOR_USD:,.0f} USD")
        venue_lower = venue.lower()
        if venue_lower == OKX:
            m = self.market(market, [OKX])
            return (
                self.cache.scan(f"{source}_levels", time_range, [(OKX, m.okx_inst)])
                .filter(pl.col("usd") >= min_usd)
                .select("ts", "side", "px", "size", "usd")
                .sort("ts", "side", "px")
                .collect()
            )
        elif venue_lower in (BINANCE, BYBIT):
            m = self.market(market)
            sym = m.symbol(venue_lower)
            if not sym:
                return pl.DataFrame(
                    schema={"ts": pl.Int64, "side": pl.String, "px": pl.Float64, "size": pl.Float64, "usd": pl.Float64}
                )
            return (
                self.cache.scan("x_depth_levels", time_range, [(venue_lower, sym)])
                .filter(pl.col("usd") >= min_usd)
                .select("ts", "side", "px", "size", "usd")
                .sort("ts", "side", "px")
                .collect()
            )
        else:
            raise ValueError(f"Unknown venue '{venue}': must be 'okx', 'binance', or 'bybit'")

    def book_views(self, market: MarketLike, time_range: TimeRange, source: str = "depth", venue: str = OKX) -> pl.DataFrame:
        """Per snapshot: best bid/ask and deepest visible price per side (``bid_far``/``ask_far``)."""
        if source not in ("depth", "book_full"):
            raise ValueError("source must be 'depth' or 'book_full'")
        venue_lower = venue.lower()
        if venue_lower == OKX:
            m = self.market(market, [OKX])
            return (
                self.cache.scan(f"{source}_views", time_range, [(OKX, m.okx_inst)])
                .select("ts", "best_bid", "best_ask", "bid_far", "ask_far")
                .sort("ts")
                .collect()
            )
        elif venue_lower in (BINANCE, BYBIT):
            m = self.market(market)
            sym = m.symbol(venue_lower)
            if not sym:
                return pl.DataFrame(
                    schema={"ts": pl.Int64, "best_bid": pl.Float64, "best_ask": pl.Float64, "bid_far": pl.Float64, "ask_far": pl.Float64}
                )
            return (
                self.cache.scan("x_depth_views", time_range, [(venue_lower, sym)])
                .select("ts", "best_bid", "best_ask", "bid_far", "ask_far")
                .sort("ts")
                .collect()
            )
        else:
            raise ValueError(f"Unknown venue '{venue}': must be 'okx', 'binance', or 'bybit'")

    def coverage(self) -> pl.DataFrame:
        """Per-stream inventory: days, files, size, first/last flush and outages of dense streams."""
        rows = []
        for stream in STREAMS:
            files = self.catalog.files(stream)
            if not files:
                continue
            gaps = self.catalog.gaps(stream) if stream in _DENSE_STREAMS else []
            rows.append(
                {
                    "stream": stream,
                    "days": len(self.catalog.dates(stream)),
                    "files": len(files),
                    "size_mb": round(self.catalog.size_bytes(stream) / 1e6, 1),
                    "first": self.catalog.first_flush_ms(stream),
                    "last": self.catalog.last_flush_ms(stream),
                    "gaps": len(gaps),
                    "gap_minutes": round(sum(b - a for a, b in gaps) / 60_000, 1),
                }
            )
        if not rows:
            return pl.DataFrame(schema={"stream": pl.String})
        return pl.DataFrame(rows).with_columns(_to_time("first").alias("first"), _to_time("last").alias("last"))
