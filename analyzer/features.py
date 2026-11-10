"""Stage 2 features: L2 liquidity walls with their fate, news events mapped to bars, CVD divergences.

All features are computed from the unified data layer (``MarketDataLoader``) and return Polars frames
that the API layer can serialize directly. Price paths and executions come from OKX, the venue whose
order book is recorded; flow (CVD) is global across OKX, Binance and Bybit.
"""

import logging
from dataclasses import dataclass, field
from typing import Dict, Optional, Sequence, Tuple

import polars as pl

from .cache import BOOK_FLOOR_USD
from .catalog import TimeRange
from .config import OKX, contract_value, duration_ms
from .loader import MarketDataLoader, MarketLike

logger = logging.getLogger("analyzer.features")

WALL_STATUSES = ("ABSORBED", "BROKEN", "FADED_AT_TOUCH", "SPOOFED", "CANCELLED", "ACTIVE", "OUT_OF_VIEW")
WALL_SCHEMA = {
    "wall_id": pl.String,
    "side": pl.String,
    "role": pl.String,
    "px": pl.Float64,
    "status": pl.String,
    "start_ts": pl.Int64,
    "last_seen_ts": pl.Int64,
    "end_ts": pl.Int64,
    "duration_s": pl.Float64,
    "peak_usd": pl.Float64,
    "avg_usd": pl.Float64,
    "observations": pl.Int64,
    "sources": pl.String,
    "min_distance_bps": pl.Float64,
    "touched": pl.Boolean,
    "executed_usd": pl.Float64,
    "fill_ratio": pl.Float64,
    "crossed": pl.Boolean,
    "reaction_1m_bps": pl.Float64,
    "reaction_5m_bps": pl.Float64,
}


def divergence_schema(config: "DivergenceConfig") -> Dict[str, pl.DataType]:
    utc = pl.Datetime("ms", "UTC")
    schema = {
        "kind": pl.String,
        "time_1": utc,
        "time_2": utc,
        "confirm_time": utc,
        "price_1": pl.Float64,
        "price_2": pl.Float64,
        "price_change_bps": pl.Float64,
        "cvd_1": pl.Float64,
        "cvd_2": pl.Float64,
        "cvd_change_usd": pl.Float64,
        "cvd_change_share": pl.Float64,
        "bars_apart": pl.Int64,
        "venues_diverging": pl.String,
    }
    for n in config.forward_bars:
        schema[f"fwd_{n}_bps"] = pl.Float64
        schema[f"fwd_{n}_aligned_bps"] = pl.Float64
    return schema


def _to_time(col: str) -> pl.Expr:
    return pl.col(col).cast(pl.Datetime("ms")).dt.replace_time_zone("UTC").alias(col.replace("_ts", "_time") if col.endswith("_ts") else col)


@dataclass(frozen=True)
class WallConfig:
    """Wall detection and fate classification parameters.

    A wall is an order book level worth at least ``min_usd``. It stays alive while the level keeps at
    least ``keep_ratio * min_usd`` in every snapshot that can see its price, and ends at the first
    snapshot that shows it smaller or gone. Fate (``WALL_STATUSES``), checked in this order:

    * ``ACTIVE``         still standing at the end of the data.
    * ``OUT_OF_VIEW``    price moved so far that no snapshot covers the level any more.
    * ``BROKEN``         at least ``min_fill`` of the peak was executed at the wall price and price then
                          traded ``break_bps`` through it within ``break_window_s``.
    * ``ABSORBED``       at least ``min_fill`` executed at the wall price and price held (potential pivot).
    * ``FADED_AT_TOUCH`` price reached the wall but it was withdrawn with little execution.
    * ``SPOOFED``        withdrawn with little execution once price came within ``approach_bps``.
    * ``CANCELLED``      withdrawn while price was far away (no signal).

    ``reaction_*_bps`` is the OKX price move after the wall ended, measured from the price at that
    moment and signed in the wall's defending direction (support: up is positive; resistance: down
    is positive). ``fill_ratio`` above 1 means the wall was replenished while being hit (iceberg).
    """

    min_usd: float = 1_500_000.0
    keep_ratio: float = 0.5
    min_observations: int = 2
    min_life_s: float = 10.0
    max_gap_s: float = 900.0
    close_search_s: float = 300.0
    min_fill: float = 0.25
    approach_bps: float = 5.0
    break_bps: float = 2.0
    break_window_s: float = 60.0
    lookback_s: float = 3600.0
    sources: Tuple[str, ...] = ("depth", "book_full")

    def __post_init__(self) -> None:
        if self.min_usd * self.keep_ratio < BOOK_FLOOR_USD:
            raise ValueError(f"min_usd * keep_ratio must be >= the cached book floor {BOOK_FLOOR_USD:,.0f} USD")


@dataclass(frozen=True)
class NewsConfig:
    """News event study parameters; ``anchor`` is ``pub`` (publication) or ``seen`` (collector time)."""

    impacts: Tuple[str, ...] = ("HIGH", "MEDIUM")
    sentiments: Optional[Tuple[str, ...]] = ("BULLISH", "BEARISH")
    horizons: Tuple[str, ...] = ("5m", "15m", "1h", "4h")
    reference: str = "15m"
    flat_bps: float = 10.0
    anchor: str = "pub"
    include_backfill: bool = False
    max_price_gap_s: float = 120.0


@dataclass(frozen=True)
class DivergenceConfig:
    """CVD divergence parameters, in bars of the requested interval.

    A pivot high is the highest high of ``pivot_bars`` bars on each side; it is confirmed only after
    those bars close, so ``confirm_time`` is the earliest moment the signal was knowable.
    """

    pivot_bars: int = 3
    min_gap_bars: int = 4
    max_gap_bars: int = 80
    min_price_bps: float = 2.0
    forward_bars: Tuple[int, ...] = (3, 12)


@dataclass
class FeatureEngine:
    """Feature layer over a ``MarketDataLoader``."""

    loader: MarketDataLoader = field(default_factory=MarketDataLoader)

    def _price_path(self, inst: str, time_range: TimeRange) -> pl.DataFrame:
        """1-second OKX trade path of ``inst``: bucket, high, low, close."""
        return (
            self.loader.cache.scan("trades", time_range, [(OKX, inst)])
            .select("bucket", "high", "low", "close")
            .sort("bucket")
            .collect()
        )

    def walls(self, market: MarketLike, time_range: TimeRange, config: WallConfig = WallConfig()) -> pl.DataFrame:
        """Liquidity wall episodes on the OKX book overlapping ``time_range`` (``WALL_SCHEMA``)."""
        m = self.loader.market(market, ["okx"])
        inst = m.okx_inst
        scan = TimeRange(max(time_range.start_ms - int(config.lookback_s * 1000), 0), time_range.end_ms)
        keep_usd = config.min_usd * config.keep_ratio
        levels = pl.concat(
            [
                self.loader.cache.scan(f"{s}_levels", scan, [(OKX, inst)]).with_columns(pl.lit(s).alias("source"))
                for s in config.sources
            ],
            how="vertical",
        ).filter(pl.col("usd") >= keep_usd).select("ts", "side", "px", "usd", "source").collect()
        views = pl.concat(
            [
                self.loader.cache.scan(f"{s}_views", scan, [(OKX, inst)]).with_columns(pl.lit(s).alias("source"))
                for s in config.sources
            ],
            how="vertical",
        ).select("ts", "source", "best_bid", "best_ask", "bid_far", "ask_far").sort("ts").collect()
        if levels.is_empty() or views.is_empty():
            return pl.DataFrame(schema=WALL_SCHEMA)
        data_end = int(views["ts"].max())
        gap_ms = int(config.max_gap_s * 1000)
        clusters = (
            levels.sort("side", "px", "ts")
            .with_columns(
                ((pl.col("ts") - pl.col("ts").shift(1).over("side", "px")).fill_null(gap_ms + 1) > gap_ms)
                .cast(pl.Int32)
                .cum_sum()
                .over("side", "px")
                .alias("cluster")
            )
            .group_by("side", "px", "cluster")
            .agg(pl.col("ts").min().alias("t_first"), pl.col("ts").max().alias("t_last"), pl.col("usd").max().alias("cluster_peak"))
            .filter(pl.col("cluster_peak") >= config.min_usd)
            .with_columns((pl.col("t_last") + int(config.close_search_s * 1000)).alias("t_search"))
        )
        if clusters.is_empty():
            return pl.DataFrame(schema=WALL_SCHEMA)
        covering = []
        views_cover = {"bid": pl.col("bid_far") <= pl.col("px"), "ask": pl.col("ask_far") >= pl.col("px")}
        for side, coverage in views_cover.items():
            side_clusters = clusters.filter(pl.col("side") == side)
            if side_clusters.is_empty():
                continue
            covering.append(
                side_clusters.join_where(
                    views,
                    pl.col("ts") >= pl.col("t_first"),
                    pl.col("ts") <= pl.col("t_search"),
                    coverage,
                ).select("side", "px", "cluster", "ts", "source")
            )
        obs = (
            pl.concat(covering, how="vertical")
            .join(levels, on=["side", "px", "ts", "source"], how="left")
            .with_columns(pl.col("usd").is_not_null().alias("present"))
            .sort("side", "px", "cluster", "ts")
            .with_columns(
                (pl.col("present") & ~pl.col("present").shift(1).over("side", "px", "cluster").fill_null(False)).alias("starts")
            )
            .with_columns(pl.col("starts").cast(pl.Int32).cum_sum().over("side", "px", "cluster").alias("run"))
            .filter(pl.col("run") > 0)
        )
        episodes = (
            obs.group_by("side", "px", "cluster", "run")
            .agg(
                pl.col("ts").filter(pl.col("present")).min().alias("start_ts"),
                pl.col("ts").filter(pl.col("present")).max().alias("last_seen_ts"),
                pl.col("ts").filter(~pl.col("present")).min().alias("end_ts"),
                pl.col("usd").max().alias("peak_usd"),
                pl.col("usd").mean().alias("avg_usd"),
                pl.col("present").sum().cast(pl.Int64).alias("observations"),
                pl.col("source").filter(pl.col("present")).unique().sort().str.join(",").alias("sources"),
            )
            .filter(
                (pl.col("peak_usd") >= config.min_usd)
                & (pl.col("observations") >= config.min_observations)
                & ((pl.col("last_seen_ts") - pl.col("start_ts")) >= int(config.min_life_s * 1000))
            )
            .with_columns(pl.coalesce("end_ts", "last_seen_ts").alias("eff_end"))
            .filter((pl.col("start_ts") < time_range.end_ms) & (pl.col("eff_end") >= time_range.start_ms))
        )
        if episodes.is_empty():
            return pl.DataFrame(schema=WALL_SCHEMA)
        episodes = episodes.with_columns(
            (pl.col("side") + ":" + pl.col("px").cast(pl.String) + ":" + pl.col("start_ts").cast(pl.String)).alias("wall_id")
        )
        reach = self._wall_price_context(inst, episodes, scan, config)
        executed = self._wall_executions(inst, episodes, scan)
        frame = episodes.join(reach, on="wall_id", how="left").join(executed, on="wall_id", how="left").with_columns(
            pl.col("executed_usd").fill_null(0.0)
        )
        frame = frame.with_columns(
            (pl.col("executed_usd") / pl.col("peak_usd")).alias("fill_ratio"),
            ((pl.col("min_distance_bps") <= 0) | (pl.col("executed_usd") > 0)).fill_null(False).alias("touched"),
            pl.col("crossed").fill_null(False),
        )
        filled = pl.col("fill_ratio") >= config.min_fill
        status = (
            pl.when(pl.col("end_ts").is_null() & (pl.col("last_seen_ts") + int(config.close_search_s * 1000) >= data_end))
            .then(pl.lit("ACTIVE"))
            .when(pl.col("end_ts").is_null())
            .then(pl.lit("OUT_OF_VIEW"))
            .when(filled & pl.col("crossed"))
            .then(pl.lit("BROKEN"))
            .when(filled)
            .then(pl.lit("ABSORBED"))
            .when(pl.col("touched"))
            .then(pl.lit("FADED_AT_TOUCH"))
            .when(pl.col("min_distance_bps") <= config.approach_bps)
            .then(pl.lit("SPOOFED"))
            .otherwise(pl.lit("CANCELLED"))
        )
        frame = frame.with_columns(
            status.alias("status"),
            pl.when(pl.col("side") == "bid").then(pl.lit("support")).otherwise(pl.lit("resistance")).alias("role"),
            ((pl.col("eff_end") - pl.col("start_ts")) / 1000).alias("duration_s"),
        )
        return frame.select([pl.col(c).cast(t) for c, t in WALL_SCHEMA.items()]).sort("start_ts")

    def _wall_price_context(self, inst: str, episodes: pl.DataFrame, scan: TimeRange, config: WallConfig) -> pl.DataFrame:
        """Closest approach during the wall's life, break-through after it, and post-end reaction."""
        horizon = int(max(config.break_window_s, 300) * 1000) + 1000
        path = self._price_path(inst, TimeRange(scan.start_ms, scan.end_ms + horizon))
        out = episodes.select("wall_id", "side", "px", "start_ts", "last_seen_ts", "eff_end")
        if path.is_empty():
            return out.select("wall_id").with_columns(
                pl.lit(None, pl.Float64).alias("min_distance_bps"),
                pl.lit(None, pl.Boolean).alias("crossed"),
                pl.lit(None, pl.Float64).alias("reaction_1m_bps"),
                pl.lit(None, pl.Float64).alias("reaction_5m_bps"),
            )
        is_bid = pl.col("side") == "bid"
        during = out.join_where(path, pl.col("bucket") >= pl.col("start_ts") - 1000, pl.col("bucket") <= pl.col("eff_end")).group_by("wall_id").agg(
            pl.when(is_bid)
            .then((pl.col("low") - pl.col("px")) / pl.col("px") * 1e4)
            .otherwise((pl.col("px") - pl.col("high")) / pl.col("px") * 1e4)
            .min()
            .alias("min_distance_bps")
        )
        break_ms = int(config.break_window_s * 1000)
        through = 1 + config.break_bps / 1e4
        after = out.join_where(
            path, pl.col("bucket") >= pl.col("last_seen_ts"), pl.col("bucket") <= pl.col("eff_end") + break_ms
        ).group_by("wall_id").agg(
            pl.when(is_bid)
            .then(pl.col("low") <= pl.col("px") / through)
            .otherwise(pl.col("high") >= pl.col("px") * through)
            .any()
            .alias("crossed")
        )
        closes = path.select("bucket", "close")
        last_bucket = int(path["bucket"].max())
        reactions = (
            out.select("wall_id", "side", "eff_end")
            .sort("eff_end")
            .join_asof(closes.rename({"close": "end_close"}), left_on="eff_end", right_on="bucket", strategy="backward", tolerance=60_000)
            .drop("bucket")
        )
        defend = pl.when(pl.col("side") == "bid").then(1.0).otherwise(-1.0)
        for label, delay in (("reaction_1m_bps", 60_000), ("reaction_5m_bps", 300_000)):
            probe = reactions.select("wall_id", (pl.col("eff_end") + delay).alias("probe")).sort("probe")
            hit = probe.join_asof(closes, left_on="probe", right_on="bucket", strategy="backward", tolerance=60_000)
            reactions = reactions.join(hit.select("wall_id", "probe", pl.col("close").alias("_later")), on="wall_id", how="left").with_columns(
                pl.when(pl.col("probe") <= last_bucket).then((pl.col("_later") / pl.col("end_close") - 1) * 1e4 * defend).alias(label)
            ).drop("probe", "_later")
        return out.select("wall_id").join(during, on="wall_id", how="left").join(after, on="wall_id", how="left").join(
            reactions.select("wall_id", "reaction_1m_bps", "reaction_5m_bps"), on="wall_id", how="left"
        )

    def _wall_executions(self, inst: str, episodes: pl.DataFrame, scan: TimeRange) -> pl.DataFrame:
        """USD executed at exactly the wall price by takers hitting the wall during its life."""
        prices = episodes["px"].unique().to_list()
        ct = contract_value(inst, self.loader.data_dir)
        trades = (
            self.loader.catalog.scan("trades", TimeRange(scan.start_ms, scan.end_ms + 5_000), ["instId", "px", "sz", "side", "ts"])
            .filter((pl.col("instId") == inst) & pl.col("px").is_in(prices))
            .select("ts", "px", "side", (pl.col("px") * pl.col("sz") * ct).alias("usd"))
            .collect()
        )
        if trades.is_empty():
            return pl.DataFrame(schema={"wall_id": pl.String, "executed_usd": pl.Float64})
        hitting = pl.when(pl.col("side") == "bid").then(pl.lit("sell")).otherwise(pl.lit("buy"))
        windows = episodes.select("wall_id", "px", "start_ts", "eff_end", hitting.alias("taker_side"))
        return (
            windows.join(trades, on="px", how="inner")
            .filter(
                (pl.col("side") == pl.col("taker_side"))
                & (pl.col("ts") >= pl.col("start_ts") - 5_000)
                & (pl.col("ts") <= pl.col("eff_end") + 1_000)
            )
            .group_by("wall_id")
            .agg(pl.col("usd").sum().alias("executed_usd"))
        )

    def wall_summary(self, walls: pl.DataFrame) -> pl.DataFrame:
        """Counts and average reactions per (role, status)."""
        if walls.is_empty():
            return pl.DataFrame(schema={"role": pl.String, "status": pl.String, "walls": pl.UInt32})
        return (
            walls.group_by("role", "status")
            .agg(
                pl.len().alias("walls"),
                pl.col("peak_usd").median().alias("median_peak_usd"),
                pl.col("duration_s").median().alias("median_life_s"),
                pl.col("fill_ratio").median().alias("median_fill"),
                pl.col("reaction_1m_bps").mean().alias("avg_reaction_1m_bps"),
                pl.col("reaction_5m_bps").mean().alias("avg_reaction_5m_bps"),
            )
            .sort("role", "walls", descending=[False, True])
        )

    def news_events(
        self,
        market: MarketLike,
        time_range: TimeRange,
        interval: str = "5m",
        config: NewsConfig = NewsConfig(),
    ) -> pl.DataFrame:
        """News mapped to the bar of their anchor time with price drift and global flow after them.

        Columns: ``ts`` (anchor), ``bar_time`` (open of the bar containing it), headline fields,
        ``data_ok`` (every venue was recorded in that bar, so the CVD columns are truly global),
        ``direction`` (+1 bullish / -1 bearish / 0 neutral), ``price``, ``drift_<h>_bps`` and
        ``aligned_<h>_bps`` (drift times direction), ``cvd_<h>_usd`` (Global CVD change),
        ``volume_ratio_<reference>`` (volume after vs the hour before, per equal window) and
        ``reaction`` at the reference horizon: WITH_SENTIMENT / AGAINST_SENTIMENT / FLAT
        (UP / DOWN / FLAT for neutral items). Horizons that extend past the data are null.
        """
        m = self.loader.market(market)
        every = duration_ms(interval)
        horizons = [(h, duration_ms(h)) for h in config.horizons]
        max_h = max(ms for _, ms in horizons)
        news = self.loader.news(time_range, asset=m.base, include_backfill=config.include_backfill)
        news = news.filter(pl.col("impact").is_in(list(config.impacts)))
        if config.sentiments:
            news = news.filter(pl.col("sentiment").is_in(list(config.sentiments)))
        if config.anchor == "seen":
            news = news.with_columns(pl.col("first_seen_ts").alias("ts"))
        elif config.anchor != "pub":
            raise ValueError("anchor must be 'pub' or 'seen'")
        news = news.with_columns(
            (pl.col("ts") // every * every).cast(pl.Datetime("ms")).dt.replace_time_zone("UTC").alias("bar_time"),
            pl.when(pl.col("sentiment") == "BULLISH").then(1).when(pl.col("sentiment") == "BEARISH").then(-1).otherwise(0).cast(pl.Int8).alias("direction"),
        ).sort("ts")
        span = TimeRange(max(time_range.start_ms - 3_600_000, 0), time_range.end_ms + max_h + 1000)
        path = self._price_path(m.okx_inst, span).select("bucket", "close")
        flow = self._global_flow(m, span)
        tol = int(config.max_price_gap_s * 1000)
        last_bucket = int(path["bucket"].max()) if path.height else -1
        frame = news.join_asof(path.rename({"close": "price"}), left_on="ts", right_on="bucket", strategy="backward", tolerance=tol).drop("bucket")
        frame = frame.join_asof(flow.rename({"cvd": "cvd0", "vol": "vol0"}), left_on="ts", right_on="bucket", strategy="backward").drop("bucket")
        for label, ms in horizons:
            probe = f"_t_{label}"
            frame = frame.with_columns((pl.col("ts") + ms).alias(probe)).sort(probe)
            frame = frame.join_asof(path.rename({"close": f"_p_{label}"}), left_on=probe, right_on="bucket", strategy="backward", tolerance=tol).drop("bucket")
            frame = frame.join_asof(flow.select("bucket", pl.col("cvd").alias(f"_c_{label}")), left_on=probe, right_on="bucket", strategy="backward").drop("bucket")
            valid = pl.col(probe) <= last_bucket
            frame = frame.with_columns(
                pl.when(valid).then((pl.col(f"_p_{label}") / pl.col("price") - 1) * 1e4).alias(f"drift_{label}_bps"),
                pl.when(valid).then(pl.col(f"_c_{label}") - pl.col("cvd0")).alias(f"cvd_{label}_usd"),
            ).with_columns((pl.col(f"drift_{label}_bps") * pl.col("direction")).alias(f"aligned_{label}_bps"))
        ref = config.reference
        ref_ms = duration_ms(ref)
        frame = frame.sort("ts")
        frame = frame.with_columns((pl.col("ts") + ref_ms).alias("_t_ref"), (pl.col("ts") - 3_600_000).alias("_t_pre"))
        frame = frame.sort("_t_ref").join_asof(flow.select("bucket", pl.col("vol").alias("_v_ref")), left_on="_t_ref", right_on="bucket", strategy="backward").drop("bucket")
        frame = frame.sort("_t_pre").join_asof(flow.select("bucket", pl.col("vol").alias("_v_pre")), left_on="_t_pre", right_on="bucket", strategy="backward").drop("bucket")
        windows_per_hour = 3_600_000 / ref_ms
        drift = pl.col(f"drift_{ref}_bps")
        aligned = pl.col(f"aligned_{ref}_bps")
        frame = frame.with_columns(
            pl.when((pl.col("_t_ref") <= last_bucket) & ((pl.col("vol0") - pl.col("_v_pre")) > 0))
            .then((pl.col("_v_ref") - pl.col("vol0")) / ((pl.col("vol0") - pl.col("_v_pre")) / windows_per_hour))
            .alias(f"volume_ratio_{ref}"),
            pl.when(drift.is_null())
            .then(pl.lit(None, pl.String))
            .when(pl.col("direction") != 0)
            .then(
                pl.when(aligned >= config.flat_bps)
                .then(pl.lit("WITH_SENTIMENT"))
                .when(aligned <= -config.flat_bps)
                .then(pl.lit("AGAINST_SENTIMENT"))
                .otherwise(pl.lit("FLAT"))
            )
            .otherwise(pl.when(drift >= config.flat_bps).then(pl.lit("UP")).when(drift <= -config.flat_bps).then(pl.lit("DOWN")).otherwise(pl.lit("FLAT")))
            .alias("reaction"),
        )
        quality = self.loader.trade_bars(m, interval, time_range).select(pl.col("time").alias("bar_time"), "data_ok")
        frame = frame.join(quality, on="bar_time", how="left").with_columns(pl.col("data_ok").fill_null(False))
        keep = ["ts", "bar_time", "source", "title", "impact", "sentiment", "scope", "backfilled", "data_ok", "direction", "price"]
        keep += [f"{kind}_{label}_{unit}" for label, _ in horizons for kind, unit in (("drift", "bps"), ("aligned", "bps"), ("cvd", "usd"))]
        keep += [f"volume_ratio_{ref}", "reaction", "link"]
        return frame.sort("ts").select(keep)

    def _global_flow(self, m, span: TimeRange) -> pl.DataFrame:
        """Per-second cumulative Global CVD and cumulative volume (USD) across all legs."""
        parts = []
        if OKX in m.legs:
            parts.append(self.loader.cache.scan("trades", span, [(OKX, m.okx_inst)]))
        external = [(v, m.symbol(v)) for v in m.venues if v != OKX]
        if external:
            parts.append(self.loader.cache.scan("x_trades", span, external))
        return (
            pl.concat(parts, how="vertical")
            .group_by("bucket")
            .agg((pl.col("buy_usd") - pl.col("sell_usd")).sum().alias("delta"), (pl.col("buy_usd") + pl.col("sell_usd")).sum().alias("volume"))
            .sort("bucket")
            .select("bucket", pl.col("delta").cum_sum().alias("cvd"), pl.col("volume").cum_sum().alias("vol"))
            .collect()
        )

    def cvd_divergences(
        self,
        market: MarketLike,
        interval: str,
        time_range: TimeRange,
        config: DivergenceConfig = DivergenceConfig(),
        venues: Optional[Sequence[str]] = None,
    ) -> pl.DataFrame:
        """Price vs Global CVD divergences between consecutive confirmed pivots.

        ``BEARISH``: price makes a higher high but Global CVD at that pivot is lower (buying is not
        backing the move). ``BULLISH``: price makes a lower low while CVD makes a higher low.
        Pivot pairs spanning a bar with missing data (``data_ok`` false) are skipped. Columns include
        both pivots, ``confirm_time``, price change (bps), CVD change (USD and as a share of the volume
        traded between the pivots), ``venues_diverging`` (venues whose own CVD diverges too) and forward
        returns from the confirmation bar, raw and aligned with the expected direction.
        """
        m = self.loader.market(market, venues)
        bars = self.loader.trade_bars(m, interval, time_range).with_row_index("i")
        k = config.pivot_bars
        win = 2 * k + 1
        usable = pl.col("closed") & pl.col("data_ok") & pl.col("high").is_not_null()
        bars = bars.with_columns(
            usable.alias("usable"),
            (~usable).cast(pl.Int32).cum_sum().alias("bad_cum"),
            pl.col("volume_usd").cum_sum().alias("vol_cum"),
        )
        window_usable = pl.col("usable").cast(pl.Int8).rolling_min(win, center=True) == 1
        bars = bars.with_columns(
            (
                (pl.col("high") == pl.col("high").rolling_max(win, center=True))
                & (pl.col("high") > pl.col("high").shift(1).rolling_max(k))
                & window_usable
            ).fill_null(False).alias("pivot_high"),
            (
                (pl.col("low") == pl.col("low").rolling_min(win, center=True))
                & (pl.col("low") < pl.col("low").shift(1).rolling_min(k))
                & window_usable
            ).fill_null(False).alias("pivot_low"),
        )
        results = []
        for kind, flag, price_col, sign in (("BEARISH", "pivot_high", "high", 1), ("BULLISH", "pivot_low", "low", -1)):
            piv = bars.filter(pl.col(flag)).select(
                "i", "time", pl.col(price_col).alias("price"), "cvd_usd", "bad_cum", "vol_cum", *[f"cvd_usd_{v}" for v in m.venues]
            )
            prev = piv.select(pl.all().shift(1).name.prefix("p1_"))
            pairs = pl.concat([prev, piv], how="horizontal").drop_nulls("p1_i")
            gap = pl.col("i") - pl.col("p1_i")
            price_bps = (pl.col("price") / pl.col("p1_price") - 1) * 1e4
            cvd_change = pl.col("cvd_usd") - pl.col("p1_cvd_usd")
            pairs = pairs.filter(
                (gap >= config.min_gap_bars)
                & (gap <= config.max_gap_bars)
                & (pl.col("bad_cum") == pl.col("p1_bad_cum"))
                & (price_bps * sign >= config.min_price_bps)
                & (cvd_change * sign < 0)
            )
            if pairs.is_empty():
                continue
            diverging = [
                pl.when((pl.col(f"cvd_usd_{v}") - pl.col(f"p1_cvd_usd_{v}")) * sign < 0).then(pl.lit(v)) for v in m.venues
            ]
            pairs = pairs.with_columns(
                pl.lit(kind).alias("kind"),
                price_bps.alias("price_change_bps"),
                cvd_change.alias("cvd_change_usd"),
                (cvd_change / (pl.col("vol_cum") - pl.col("p1_vol_cum"))).alias("cvd_change_share"),
                gap.alias("bars_apart"),
                (pl.col("i") + k).alias("confirm_i"),
                pl.concat_str(diverging, separator=",", ignore_nulls=True).alias("venues_diverging"),
            )
            results.append(pairs)
        if not results:
            return pl.DataFrame(schema=divergence_schema(config))
        found = pl.concat(results, how="diagonal_relaxed")
        closes = bars.select("i", "time", "close")
        found = found.join(closes.select(pl.col("i").alias("confirm_i"), pl.col("time").alias("confirm_time"), pl.col("close").alias("confirm_close")), on="confirm_i", how="inner")
        expected = pl.when(pl.col("kind") == "BEARISH").then(-1).otherwise(1)
        for n in config.forward_bars:
            found = found.join(
                closes.select((pl.col("i") - n).alias("confirm_i"), pl.col("close").alias(f"_c{n}")), on="confirm_i", how="left"
            ).with_columns(((pl.col(f"_c{n}") / pl.col("confirm_close") - 1) * 1e4).alias(f"fwd_{n}_bps")).with_columns(
                (pl.col(f"fwd_{n}_bps") * expected).alias(f"fwd_{n}_aligned_bps")
            )
        out = found.select(
            "kind",
            pl.col("p1_time").alias("time_1"),
            pl.col("time").alias("time_2"),
            "confirm_time",
            pl.col("p1_price").alias("price_1"),
            pl.col("price").alias("price_2"),
            "price_change_bps",
            pl.col("p1_cvd_usd").alias("cvd_1"),
            pl.col("cvd_usd").alias("cvd_2"),
            "cvd_change_usd",
            "cvd_change_share",
            "bars_apart",
            "venues_diverging",
            *[c for n in config.forward_bars for c in (f"fwd_{n}_bps", f"fwd_{n}_aligned_bps")],
        )
        schema = divergence_schema(config)
        return out.select([pl.col(c).cast(t) for c, t in schema.items()]).sort("confirm_time")

    def divergence_summary(self, divergences: pl.DataFrame, config: DivergenceConfig = DivergenceConfig()) -> pl.DataFrame:
        """Hit rate and mean aligned forward return per kind (positive = moved as the divergence implied)."""
        if divergences.is_empty():
            return pl.DataFrame(schema={"kind": pl.String, "signals": pl.UInt32})
        aggs = [pl.len().alias("signals")]
        for n in config.forward_bars:
            col = pl.col(f"fwd_{n}_aligned_bps")
            aggs += [
                col.mean().alias(f"avg_fwd_{n}_aligned_bps"),
                (col > 0).sum().truediv(col.is_not_null().sum()).alias(f"hit_rate_{n}"),
            ]
        return divergences.group_by("kind").agg(aggs).sort("kind")


def wall_bands(walls: pl.DataFrame) -> pl.DataFrame:
    """Chart-ready wall bands: price, time span (ms) and status, one row per wall."""
    return walls.select(
        "wall_id",
        "role",
        "status",
        "px",
        "start_ts",
        pl.coalesce("end_ts", "last_seen_ts").alias("end_ts"),
        "peak_usd",
        "fill_ratio",
    )


def walls_to_time(walls: pl.DataFrame, columns: Sequence[str] = ("start_ts", "last_seen_ts", "end_ts")) -> pl.DataFrame:
    """Readable copy with ``*_ts`` epoch-ms columns converted to UTC datetimes."""
    return walls.with_columns([_to_time(c) for c in columns if c in walls.columns]).drop([c for c in columns if c in walls.columns])
