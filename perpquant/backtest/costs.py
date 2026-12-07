"""Execution cost models (flat & ex-ante liquidity-tiered) and funding basis haircut."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl


@dataclass(frozen=True)
class CostModel:
    """Transaction cost and funding haircut configuration.

    - ``mode="flat"`` applies ``flat_rt_bps / 2`` one-way to every trade.
    - ``mode="liquidity_tiered"`` assigns ex-ante one-way costs by cross-sectional
      tertiles of 30-day rolling median OKX daily quote volume:
        * Top 1/3 liquid pairs: ``tier_top_rt_bps / 2`` (default 5.0 bps one-way / 10 bps RT)
        * Mid 1/3 pairs: ``tier_mid_rt_bps / 2`` (default 7.5 bps one-way / 15 bps RT)
        * Bottom 1/3 pairs: ``tier_bot_rt_bps / 2`` (default 13.75 bps one-way / 27.5 bps RT)
    - ``funding_haircut`` applies a conservative basis penalty (e.g. ``0.20`` = -20% on
      positive funding receipts and +20% on funding payments).
    """

    name: str = "flat_15bps"
    mode: str = "flat"  # "flat" or "liquidity_tiered"
    flat_rt_bps: float = 15.0
    tier_top_rt_bps: float = 10.0
    tier_mid_rt_bps: float = 15.0
    tier_bot_rt_bps: float = 27.5
    funding_haircut: float = 0.0

    def apply_funding_haircut(self, funding_pnl: float) -> float:
        """Conservatively penalize funding cashflow for cross-venue basis uncertainty."""
        if self.funding_haircut <= 0.0:
            return funding_pnl
        if funding_pnl >= 0.0:
            return funding_pnl * (1.0 - self.funding_haircut)
        return funding_pnl * (1.0 + self.funding_haircut)


COST_FLAT_15BPS = CostModel(name="flat_15bps", mode="flat", flat_rt_bps=15.0)
COST_FLAT_10BPS = CostModel(name="flat_10bps", mode="flat", flat_rt_bps=10.0)
COST_LIQUIDITY_TIERED = CostModel(
    name="liquidity_tiered",
    mode="liquidity_tiered",
    tier_top_rt_bps=10.0,
    tier_mid_rt_bps=15.0,
    tier_bot_rt_bps=27.5,
)
COST_FUNDING_HAIRCUT_20 = CostModel(
    name="flat_15bps_fund_hc20",
    mode="flat",
    flat_rt_bps=15.0,
    funding_haircut=0.20,
)
COST_STRESS_COMBINED = CostModel(
    name="tiered_plus_fund_hc20",
    mode="liquidity_tiered",
    tier_top_rt_bps=10.0,
    tier_mid_rt_bps=15.0,
    tier_bot_rt_bps=27.5,
    funding_haircut=0.20,
)


def attach_one_way_cost_bps(df: pl.DataFrame, cost_model: CostModel) -> pl.DataFrame:
    """Attach strictly ex-ante ``one_way_cost_bps`` column to an eligibility-masked panel."""
    if df.is_empty():
        return df.with_columns(pl.lit(None, dtype=pl.Float64).alias("one_way_cost_bps"))

    if cost_model.mode == "flat":
        return df.with_columns(
            pl.lit(cost_model.flat_rt_bps / 2.0, dtype=pl.Float64).alias("one_way_cost_bps")
        )

    if cost_model.mode != "liquidity_tiered":
        raise ValueError(f"Unsupported CostModel mode: {cost_model.mode!r}")

    # Rank ex-ante 30d median daily OKX quote volume descending within eligible cross-section
    vol_valid = (
        pl.when(
            pl.col("is_eligible").fill_null(False)
            & pl.col("rolling_daily_vol_med_30d").is_finite().fill_null(False)
        )
        .then(pl.col("rolling_daily_vol_med_30d"))
        .otherwise(None)
    )
    n_valid = vol_valid.is_not_null().sum().over("close_ts")
    rk_desc = vol_valid.rank(method="average", descending=True).over("close_ts")
    pct_desc = rk_desc / n_valid

    one_way_expr = (
        pl.when(vol_valid.is_null() | (n_valid < 3))
        .then(pl.lit(cost_model.tier_bot_rt_bps / 2.0))
        .when(pct_desc <= (1.0 / 3.0))
        .then(pl.lit(cost_model.tier_top_rt_bps / 2.0))
        .when(pct_desc <= (2.0 / 3.0))
        .then(pl.lit(cost_model.tier_mid_rt_bps / 2.0))
        .otherwise(pl.lit(cost_model.tier_bot_rt_bps / 2.0))
        .cast(pl.Float64)
        .alias("one_way_cost_bps")
    )
    return df.with_columns(one_way_expr)
