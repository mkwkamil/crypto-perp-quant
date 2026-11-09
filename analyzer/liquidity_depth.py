"""Deep Graph Engine: L2 depth reconstruction, liquidity heatmaps and liquidity-wall lifecycle analysis.

Every orderbook row written by the collector holds the full top-N book (``[price, size, _, orders]``
per level), so the book state at any moment is available without replaying deltas. Snapshots are
down-sampled to a fixed cadence (``sample``) before exploding levels, which keeps a full day of BTC
depth at a few million rows.

Wall lifecycle outcomes:

* ``ABSORBED``            price reached the wall, aggressive flow traded into it, price did not cross it.
* ``BROKEN``              aggressive flow consumed the wall and price traded through the level.
* ``PULLED_THEN_CROSSED`` the wall vanished with little execution right before price crossed it.
* ``FADED_AT_TOUCH``      the wall sat at the best quote and was withdrawn with little execution (quote fade).
* ``SPOOF_SUSPECT``       the wall never reached the best quote and was cancelled once price came within
                          ``approach_levels`` of it, with little execution.
* ``CANCELLED``           the wall was cancelled while price was still far away.
* ``OUT_OF_VIEW``         price moved away and the level left the visible top-N window.
* ``DECAYED``             the level shrank below the wall threshold but stayed in the book.
* ``ACTIVE_AT_END``       no later snapshot inside the analysed range.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Sequence

import polars as pl

from analyzer.config import contract_value, duration_ms
from analyzer.loader import MarketDataLoader, TimeRange, bucket_expr, ts_to_time

_PRICE_KEY_SCALE = 1e8


@dataclass(frozen=True)
class DepthConfig:
    """Wall = level whose notional is in the top ``1 - wall_quantile`` of all visible levels in the range,
    at least ``wall_multiple`` times the mean level size of its side in that snapshot and above ``min_wall_usd``."""

    sample: str = "1s"
    wall_quantile: float = 0.995
    wall_multiple: float = 4.0
    min_wall_usd: float = 100_000.0
    gap_tolerance: str = "3s"
    min_lifetime: str = "10s"
    approach_levels: int = 3
    absorb_fill_ratio: float = 0.25
    spoof_fill_max: float = 0.10
    pull_ratio_min: float = 0.6
    outcome_horizon: str = "60s"


def _nice_step(raw: float) -> float:
    if raw <= 0 or not math.isfinite(raw):
        return 1.0
    exponent = math.floor(math.log10(raw))
    for mult in (1.0, 2.0, 2.5, 5.0, 10.0):
        step = mult * 10**exponent
        if step >= raw:
            return step
    return 10 ** (exponent + 1)


def _price_key(col: str) -> pl.Expr:
    return (pl.col(col) * _PRICE_KEY_SCALE).round(0).cast(pl.Int64)


class LiquidityDepthEngine:
    def __init__(self, loader: MarketDataLoader, config: DepthConfig = DepthConfig()) -> None:
        self.loader = loader
        self.cfg = config

    def snapshots(self, inst_id: str, tr: TimeRange, sample: Optional[str] = None) -> pl.LazyFrame:
        """Last full book per ``sample`` bucket, with the visible depth window (floor/ceiling prices)."""
        step = duration_ms(sample or self.cfg.sample)
        return (
            self.loader.scan("orderbook", tr, [inst_id])
            .select("ts", "midPrice", "bestBid", "bestAsk", "bids", "asks")
            .with_columns(bucket_expr(step).alias("bucket"))
            .group_by("bucket")
            .agg(pl.all().sort_by("ts").last())
            .with_columns(
                pl.col("bids").list.last().list.get(0).cast(pl.Float64).alias("bid_floor"),
                pl.col("asks").list.last().list.get(0).cast(pl.Float64).alias("ask_ceiling"),
            )
            .sort("bucket")
        )

    def levels(self, inst_id: str, tr: TimeRange, sample: Optional[str] = None) -> pl.LazyFrame:
        """Long format book: one row per (bucket, side, level) with base-currency size and distance to mid."""
        ct = contract_value(inst_id)
        snaps = self.snapshots(inst_id, tr, sample)

        def side_frame(column: str, side: str) -> pl.LazyFrame:
            return (
                snaps.select(
                    "bucket",
                    "midPrice",
                    pl.col(column).alias("lv"),
                    pl.int_ranges(0, pl.col(column).list.len()).alias("level"),
                )
                .explode(["lv", "level"])
                .with_columns(
                    pl.lit(side).alias("side"),
                    pl.col("lv").list.get(0).cast(pl.Float64).alias("price"),
                    (pl.col("lv").list.get(1).cast(pl.Float64) * ct).alias("qty"),
                    pl.col("lv").list.get(3, null_on_oob=True).cast(pl.Int64, strict=False).alias("orders"),
                )
                .drop("lv")
            )

        return (
            pl.concat([side_frame("bids", "bid"), side_frame("asks", "ask")])
            .filter(pl.col("qty") > 0)
            .with_columns(
                (pl.col("price") * pl.col("qty")).alias("notional"),
                ((pl.col("price") - pl.col("midPrice")).abs() / pl.col("midPrice") * 1e4).alias("dist_bps"),
                pl.col("level").cast(pl.Int32),
            )
        )

    def auto_price_step(self, inst_id: str, tr: TimeRange, target_bins: int = 24) -> float:
        span = (
            self.snapshots(inst_id, tr, "1m")
            .select((pl.col("ask_ceiling") - pl.col("bid_floor")).median())
            .collect()
            .item()
        )
        return _nice_step((span or 0.0) / target_bins)

    def heatmap(
        self,
        inst_id: str,
        tr: TimeRange,
        time_step: str = "1m",
        price_step: Optional[float] = None,
        sample: Optional[str] = None,
    ) -> pl.DataFrame:
        """Time-averaged resting liquidity per (time bucket, price bin, side), Bookmap-style."""
        t_ms = duration_ms(time_step)
        step = price_step or self.auto_price_step(inst_id, tr)
        lv = self.levels(inst_id, tr, sample).with_columns(
            bucket_expr(t_ms, "bucket").alias("ts"),
            ((pl.col("price") / step).floor() * step).alias("price_bin"),
        )
        n_snaps = lv.group_by("ts").agg(pl.col("bucket").n_unique().alias("n_snaps"))
        return (
            lv.group_by("ts", "side", "price_bin")
            .agg(
                pl.col("qty").sum().alias("qty_sum"),
                pl.col("qty").max().alias("max_qty"),
                pl.col("orders").sum().alias("orders_sum"),
            )
            .join(n_snaps, on="ts")
            .with_columns(
                (pl.col("qty_sum") / pl.col("n_snaps")).alias("avg_qty"),
                (pl.col("orders_sum") / pl.col("n_snaps")).alias("avg_orders"),
            )
            .with_columns((pl.col("avg_qty") * pl.col("price_bin")).alias("avg_usd"), ts_to_time())
            .select("ts", "time", "side", "price_bin", "avg_qty", "avg_usd", "max_qty", "avg_orders")
            .sort("ts", "price_bin")
            .collect()
        )

    def depth_profile(
        self,
        inst_id: str,
        tr: TimeRange,
        interval: str = "1m",
        bands_bps: Sequence[float] = (1, 2, 5, 10, 25),
        sample: Optional[str] = None,
    ) -> pl.DataFrame:
        """Cumulative bid/ask depth within distance bands from mid, plus band imbalance and visible book span."""
        t_ms = duration_ms(interval)
        per_snap = []
        for band in bands_bps:
            tag = f"{band:g}bp"
            in_band = pl.col("dist_bps") <= band
            per_snap.append(pl.col("qty").filter(in_band & (pl.col("side") == "bid")).sum().alias(f"bid_{tag}"))
            per_snap.append(pl.col("qty").filter(in_band & (pl.col("side") == "ask")).sum().alias(f"ask_{tag}"))
        per_snap.append(pl.col("dist_bps").filter(pl.col("side") == "bid").max().alias("bid_span_bps"))
        per_snap.append(pl.col("dist_bps").filter(pl.col("side") == "ask").max().alias("ask_span_bps"))
        snaps = self.levels(inst_id, tr, sample).group_by("bucket").agg(per_snap)
        value_cols = [c for c in snaps.collect_schema().names() if c != "bucket"]
        out = (
            snaps.with_columns(bucket_expr(t_ms, "bucket").alias("ts"))
            .group_by("ts")
            .agg(pl.col(value_cols).mean())
            .sort("ts")
        )
        imbalance = []
        for band in bands_bps:
            tag = f"{band:g}bp"
            b, a = pl.col(f"bid_{tag}"), pl.col(f"ask_{tag}")
            imbalance.append(((b - a) / (b + a)).alias(f"imb_{tag}"))
        return out.with_columns(*imbalance, ts_to_time()).collect()

    def _wall_episodes(self, inst_id: str, tr: TimeRange) -> pl.LazyFrame:
        cfg = self.cfg
        gap = duration_ms(cfg.gap_tolerance)
        step = duration_ms(cfg.sample)
        candidates = (
            self.levels(inst_id, tr)
            .with_columns(
                (pl.col("qty") / pl.col("qty").mean().over("bucket", "side")).alias("rel_size"),
                pl.col("notional").quantile(cfg.wall_quantile).over("side").alias("wall_floor_usd"),
            )
            .filter(
                (pl.col("rel_size") >= cfg.wall_multiple)
                & (pl.col("notional") >= pl.max_horizontal(pl.col("wall_floor_usd"), pl.lit(cfg.min_wall_usd)))
            )
            .sort("side", "price", "bucket")
            .with_columns(
                (pl.col("bucket").diff().over("side", "price").fill_null(gap + 1) > gap).cum_sum().alias("wall_id")
            )
        )
        return (
            candidates.group_by("wall_id")
            .agg(
                pl.col("side").first(),
                pl.col("price").first(),
                pl.col("bucket").min().alias("start_ts"),
                pl.col("bucket").max().alias("last_ts"),
                pl.len().alias("n_obs"),
                pl.col("qty").first().alias("first_qty"),
                pl.col("qty").max().alias("peak_qty"),
                pl.col("qty").last().alias("last_qty"),
                pl.col("notional").max().alias("peak_usd"),
                pl.col("rel_size").max().alias("peak_rel_size"),
                pl.col("orders").max().alias("peak_orders"),
                pl.col("level").first().alias("start_level"),
                pl.col("level").min().alias("min_level"),
                pl.col("level").last().alias("last_level"),
                pl.col("dist_bps").first().alias("start_dist_bps"),
                pl.col("dist_bps").min().alias("min_dist_bps"),
                pl.col("midPrice").last().alias("mid_end"),
                pl.col("bucket").filter(pl.col("level") == 0).min().alias("first_touch_ts"),
            )
            .with_columns((pl.col("last_ts") - pl.col("start_ts") + step).alias("lifetime_ms"))
            .filter(pl.col("lifetime_ms") >= duration_ms(cfg.min_lifetime))
        )

    def walls(self, inst_id: str, tr: TimeRange) -> pl.DataFrame:
        """Detects liquidity walls and classifies how each one ended (absorption, break, spoof, ...)."""
        cfg = self.cfg
        step = duration_ms(cfg.sample)
        gap = duration_ms(cfg.gap_tolerance)
        horizon = duration_ms(cfg.outcome_horizon)
        episodes = self._wall_episodes(inst_id, tr).collect()
        tob = (
            self.snapshots(inst_id, tr.expand(after_ms=horizon + gap))
            .select("bucket", "midPrice", "bestBid", "bestAsk", "bid_floor", "ask_ceiling")
            .collect()
        )
        nxt = (
            episodes.select("wall_id", (pl.col("last_ts") + step).alias("probe_ts"))
            .sort("probe_ts")
            .join_asof(
                tob.rename({"bucket": "next_ts", "midPrice": "next_mid", "bestBid": "next_bid", "bestAsk": "next_ask"}),
                left_on="probe_ts",
                right_on="next_ts",
                strategy="forward",
                tolerance=gap,
            )
            .drop("probe_ts")
        )
        after = (
            episodes.select("wall_id", (pl.col("last_ts") + horizon).alias("probe_ts"))
            .sort("probe_ts")
            .join_asof(
                tob.select(pl.col("bucket").alias("after_ts"), pl.col("midPrice").alias("mid_after")),
                left_on="probe_ts",
                right_on="after_ts",
                strategy="backward",
                tolerance=gap,
            )
            .select("wall_id", "mid_after")
        )

        residual = (
            self.levels(inst_id, tr.expand(after_ms=gap))
            .select(pl.col("bucket").alias("next_ts"), "side", _price_key("price").alias("pkey"), pl.col("qty").alias("residual_qty"))
            .join(
                nxt.lazy().select("wall_id", "next_ts").join(episodes.lazy().select("wall_id", "side", _price_key("price").alias("pkey")), on="wall_id"),
                on=["next_ts", "side", "pkey"],
                how="inner",
            )
            .select("wall_id", "residual_qty")
            .collect()
        )

        hits = (
            self.loader.trades(inst_id, tr.expand(after_ms=gap))
            .select("ts", "qty", "side", _price_key("px").alias("pkey"))
            .join(
                episodes.lazy().select(
                    "wall_id",
                    "start_ts",
                    "last_ts",
                    pl.when(pl.col("side") == "bid").then(pl.lit("sell")).otherwise(pl.lit("buy")).alias("side"),
                    _price_key("price").alias("pkey"),
                ),
                on=["side", "pkey"],
                how="inner",
            )
            .filter(pl.col("ts").is_between(pl.col("start_ts") - step, pl.col("last_ts") + 2 * step))
            .group_by("wall_id")
            .agg(pl.col("qty").sum().alias("traded_qty"), pl.len().alias("hit_trades"))
            .collect()
        )

        is_bid = pl.col("side") == "bid"
        crossed = pl.when(is_bid).then(pl.col("next_bid") < pl.col("price")).otherwise(pl.col("next_ask") > pl.col("price"))
        in_view = pl.when(is_bid).then(pl.col("price") >= pl.col("bid_floor")).otherwise(pl.col("price") <= pl.col("ask_ceiling"))
        away = pl.when(is_bid).then(1.0).otherwise(-1.0)
        outcome = (
            pl.when(pl.col("next_ts").is_null()).then(pl.lit("ACTIVE_AT_END"))
            .when(pl.col("crossed") & (pl.col("fill_ratio") >= cfg.absorb_fill_ratio)).then(pl.lit("BROKEN"))
            .when(pl.col("crossed")).then(pl.lit("PULLED_THEN_CROSSED"))
            .when(pl.col("touched") & (pl.col("fill_ratio") >= cfg.absorb_fill_ratio)).then(pl.lit("ABSORBED"))
            .when(~pl.col("in_view")).then(pl.lit("OUT_OF_VIEW"))
            .when(
                (pl.col("pull_ratio") >= cfg.pull_ratio_min)
                & pl.col("touched")
                & (pl.col("fill_ratio") < cfg.spoof_fill_max)
            )
            .then(pl.lit("FADED_AT_TOUCH"))
            .when(
                (pl.col("pull_ratio") >= cfg.pull_ratio_min)
                & (pl.col("last_level") <= cfg.approach_levels)
                & (pl.col("fill_ratio") < cfg.spoof_fill_max)
            )
            .then(pl.lit("SPOOF_SUSPECT"))
            .when(pl.col("pull_ratio") >= cfg.pull_ratio_min).then(pl.lit("CANCELLED"))
            .otherwise(pl.lit("DECAYED"))
        )
        return (
            episodes.join(nxt, on="wall_id", how="left")
            .join(after, on="wall_id", how="left")
            .join(residual, on="wall_id", how="left")
            .join(hits, on="wall_id", how="left")
            .with_columns(
                pl.col("traded_qty").fill_null(0.0),
                pl.col("hit_trades").fill_null(0),
                pl.col("residual_qty").fill_null(0.0),
                crossed.fill_null(False).alias("crossed"),
                in_view.fill_null(True).alias("in_view"),
                ((pl.col("min_level") == 0) | (pl.col("hit_trades").fill_null(0) > 0)).alias("touched"),
            )
            .with_columns(
                (pl.col("traded_qty") / pl.col("peak_qty")).alias("fill_ratio"),
                ((pl.col("peak_qty") - pl.col("traded_qty") - pl.col("residual_qty")) / pl.col("peak_qty"))
                .clip(0.0, 1.0)
                .alias("pull_ratio"),
                ((pl.col("first_touch_ts") - pl.col("start_ts")) / 1000).alias("time_to_touch_s"),
                ((pl.col("mid_after") / pl.col("mid_end") - 1) * 1e4 * away).alias("post_move_bps"),
                (pl.col("start_dist_bps") - pl.col("min_dist_bps")).alias("approach_bps"),
            )
            .with_columns(outcome.alias("outcome"), pl.lit(inst_id).alias("instId"), ts_to_time("start_ts"))
            .select(
                "instId", "wall_id", "time", "side", "price", "outcome", "lifetime_ms", "peak_qty", "peak_usd",
                "peak_rel_size", "peak_orders", "traded_qty", "fill_ratio", "pull_ratio", "residual_qty",
                "start_level", "min_level", "last_level", "start_dist_bps", "min_dist_bps", "approach_bps",
                "touched", "time_to_touch_s", "crossed", "in_view", "post_move_bps", "hit_trades",
                "start_ts", "last_ts", "mid_end", "mid_after",
            )
            .sort("start_ts")
        )

    @staticmethod
    def wall_summary(walls: pl.DataFrame) -> pl.DataFrame:
        """Outcome statistics per side: frequency, execution share, attraction and post-event price response."""
        if walls.is_empty():
            return walls
        return (
            walls.group_by("side", "outcome")
            .agg(
                pl.len().alias("n"),
                (pl.col("lifetime_ms").median() / 1000).alias("median_life_s"),
                pl.col("peak_usd").median().alias("median_peak_usd"),
                pl.col("fill_ratio").mean().alias("mean_fill_ratio"),
                pl.col("pull_ratio").mean().alias("mean_pull_ratio"),
                pl.col("touched").mean().alias("touch_rate"),
                (pl.col("approach_bps") > 0).mean().alias("approach_rate"),
                pl.col("post_move_bps").mean().alias("mean_post_move_bps"),
                (pl.col("post_move_bps") > 0).mean().alias("held_rate"),
            )
            .with_columns((pl.col("n") / pl.col("n").sum().over("side")).alias("share"))
            .sort("side", "n", descending=[False, True])
        )


def absorption_bars(frame: pl.DataFrame, window: int = 60, delta_z: float = 2.0, max_ret_z: float = 0.5) -> pl.DataFrame:
    """Flags bars where aggressive delta was extreme but price barely moved (passive absorption).

    ``SELL_ABSORBED`` (heavy market selling, price held) is a bullish tell, ``BUY_ABSORBED`` a bearish one.
    Expects a ``MarketDataLoader.market_frame`` output.
    """
    ret = (pl.col("close") / pl.col("open") - 1) * 1e4
    dz = (pl.col("delta") - pl.col("delta").rolling_mean(window, min_samples=window // 2)) / pl.col("delta").rolling_std(
        window, min_samples=window // 2
    )
    rz = pl.col("ret_bps") / pl.col("ret_bps").rolling_std(window, min_samples=window // 2)
    return (
        frame.sort("ts")
        .with_columns(ret.alias("ret_bps"))
        .with_columns(dz.alias("delta_z"), rz.alias("ret_z"))
        .with_columns(
            pl.when((pl.col("delta_z").abs() >= delta_z) & (pl.col("ret_z").abs() <= max_ret_z))
            .then(pl.when(pl.col("delta") < 0).then(pl.lit("SELL_ABSORBED")).otherwise(pl.lit("BUY_ABSORBED")))
            .otherwise(None)
            .alias("absorption")
        )
    )
