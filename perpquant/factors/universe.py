"""Ex-ante dynamic universe eligibility filter (zero survivorship & zero look-ahead)."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class UniverseConfig:
    """Eligibility rules applied strictly backward at each bar's ``close_ts``."""

    bars_per_day: int = 6  # 6 for 4h panel, 1 for 1d panel
    warmup_days: int = 30
    min_daily_volume_usd: float = 5_000_000.0
    require_funding_covered: bool = True
    min_cross_section_size: int = 6

    @property
    def warmup_bars(self) -> int:
        return self.warmup_days * self.bars_per_day


def apply_universe_mask(df: pl.DataFrame, cfg: UniverseConfig) -> pl.DataFrame:
    """Attach strictly causal ``is_eligible`` and ``cs_eligible_count`` columns.

    An asset is eligible at ``close_ts = t`` iff:
    1. ``bar_complete == True`` and ``close > 0``.
    2. It has at least ``warmup_days`` of completed bars on OKX.
    3. Its 30-day rolling median daily quote volume (computed strictly backward)
       meets ``min_daily_volume_usd``.
    4. ``funding_covered == True`` (when ``require_funding_covered`` is enabled).
    """
    if df.is_empty():
        return df.with_columns(
            pl.lit(False).alias("is_eligible"),
            pl.lit(0, dtype=pl.UInt32).alias("cs_eligible_count"),
            pl.lit(None, dtype=pl.Float64).alias("rolling_daily_vol_med_30d"),
        )

    warmup_bars = cfg.warmup_bars
    sorted_df = df.sort(["symbol", "open_ts"])

    # Approximate 24h rolling quote volume (for 4h: sum of last 6 bars; for 1d: 1 bar)
    daily_vol_expr = (
        pl.col("volume_quote")
        .rolling_sum(window_size=cfg.bars_per_day, min_samples=cfg.bars_per_day)
        .over("symbol")
        if cfg.bars_per_day > 1
        else pl.col("volume_quote")
    )

    out = sorted_df.with_columns(
        pl.int_range(pl.len()).over("symbol").alias("_sym_bar_idx"),
        daily_vol_expr.alias("_daily_vol_quote"),
    ).with_columns(
        pl.col("_daily_vol_quote")
        .rolling_median(window_size=warmup_bars, min_samples=warmup_bars)
        .over("symbol")
        .alias("rolling_daily_vol_med_30d")
    )

    cond = (
        pl.col("bar_complete").fill_null(False)
        & pl.col("close").is_not_null()
        & (pl.col("close") > 0.0)
        & (pl.col("_sym_bar_idx") >= warmup_bars)
        & pl.col("rolling_daily_vol_med_30d").is_not_null()
        & (pl.col("rolling_daily_vol_med_30d") >= cfg.min_daily_volume_usd)
    )
    if cfg.require_funding_covered and "funding_covered" in out.columns:
        cond = cond & pl.col("funding_covered").fill_null(False)

    out = (
        out.with_columns(cond.alias("is_eligible"))
        .with_columns(
            pl.col("is_eligible").sum().over("close_ts").alias("cs_eligible_count")
        )
        .drop(["_sym_bar_idx", "_daily_vol_quote"])
    )
    return out
