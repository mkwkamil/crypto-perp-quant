"""Pre-declared leak-free factor library (14 factors across 4 economic families).

Every factor declares its ``expected_sign`` (+1 or -1) BEFORE empirical testing
to prevent post-hoc sign flipping and multiple-testing inflation.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, Tuple

import polars as pl

from .transforms import add_rolling_btc_beta_and_vol, cs_rank_expr, ts_zscore_expr


@dataclass(frozen=True)
class FactorSpec:
    """Metadata and pre-declared economic hypothesis for a single factor."""

    name: str
    family: str
    expected_sign: int  # +1 (higher raw value = bullish) or -1 (higher raw value = bearish)
    hypothesis: str


FACTOR_SPECS: Tuple[FactorSpec, ...] = (
    FactorSpec(
        "mom_3d",
        "momentum",
        +1,
        "3-day cross-sectional momentum persists over multi-hour to multi-day horizons.",
    ),
    FactorSpec(
        "mom_7d",
        "momentum",
        +1,
        "7-day cross-sectional momentum captures weekly trend continuation.",
    ),
    FactorSpec(
        "mom_14d",
        "momentum",
        +1,
        "14-day medium-term trend continuation across liquid perpetuals.",
    ),
    FactorSpec(
        "mom_30d",
        "momentum",
        +1,
        "30-day monthly momentum in cross-sectional crypto leaders.",
    ),
    FactorSpec(
        "mom_7d_vol_adj",
        "momentum",
        +1,
        "Volatility-adjusted 7-day momentum favors steady trends over erratic high-beta spikes.",
    ),
    FactorSpec(
        "short_rev_24h",
        "momentum",
        +1,
        "Negative 24h return (-log_ret_24h) captures short-term cross-sectional overreaction reversal.",
    ),
    FactorSpec(
        "funding_carry_3d",
        "carry_basis",
        -1,
        "High 3-day cumulative funding signals crowded longs; shorting harvests carry and fades crowding.",
    ),
    FactorSpec(
        "funding_carry_7d",
        "carry_basis",
        -1,
        "Sustained 7-day elevated funding reflects persistent leverage crowding; shorting harvests carry.",
    ),
    FactorSpec(
        "basis_z_7d",
        "carry_basis",
        -1,
        "Stretched positive mark-vs-index basis reverts downward relative to the cross-section.",
    ),
    FactorSpec(
        "taker_imb_24h",
        "order_flow",
        +1,
        "24h net taker buy imbalance (Binance delta/volume) indicates aggressive directional inflow.",
    ),
    FactorSpec(
        "taker_imb_3d",
        "order_flow",
        +1,
        "3-day net taker buy imbalance reflects sustained aggressive accumulation.",
    ),
    FactorSpec(
        "flow_price_div_3d",
        "order_flow",
        +1,
        "Strong 3-day taker buying relative to 3-day price rank signals absorption before breakout.",
    ),
    FactorSpec(
        "rv_7d",
        "vol_liquidity",
        -1,
        "Low-volatility anomaly: calmer assets outperform overheated high-volatility alts risk-adjusted.",
    ),
    FactorSpec(
        "vol_shock_7d",
        "vol_liquidity",
        +1,
        "24h quote volume surge relative to 30d median signals fresh liquidity and attention inflow.",
    ),
)

FACTOR_SPEC_MAP: Dict[str, FactorSpec] = {spec.name: spec for spec in FACTOR_SPECS}


def compute_factors(df: pl.DataFrame, bars_per_day: int) -> pl.DataFrame:
    """Compute all 14 leak-free factors, rolling BTC beta/vol, and [-0.5, +0.5] ranks.

    Expects ``is_eligible`` to already be attached via ``apply_universe_mask``.
    """
    if df.is_empty():
        return df

    b1d = bars_per_day
    b3d = 3 * bars_per_day
    b7d = 7 * bars_per_day
    b14d = 14 * bars_per_day
    b30d = 30 * bars_per_day
    ann_factor = math.sqrt(365.0 * bars_per_day)

    out = add_rolling_btc_beta_and_vol(df, bars_per_day=bars_per_day, window_days=30)
    out = out.sort(["symbol", "open_ts"])

    # Step 1: Strictly backward per-symbol building blocks
    out = out.with_columns(
        (pl.col("close") / pl.col("close").shift(b1d).over("symbol")).log().alias("_log_ret_1d"),
        (pl.col("close") / pl.col("close").shift(b3d).over("symbol")).log().alias("mom_3d"),
        (pl.col("close") / pl.col("close").shift(b7d).over("symbol")).log().alias("mom_7d"),
        (pl.col("close") / pl.col("close").shift(b14d).over("symbol")).log().alias("mom_14d"),
        (pl.col("close") / pl.col("close").shift(b30d).over("symbol")).log().alias("mom_30d"),
        (
            pl.col("log_ret_1bar")
            .rolling_std(window_size=b7d, min_samples=max(4, b7d // 2))
            .over("symbol")
            * ann_factor
        ).alias("rv_7d"),
        pl.col("realized_funding_event")
        .rolling_sum(window_size=b3d, min_samples=b3d)
        .over("symbol")
        .alias("funding_carry_3d"),
        pl.col("realized_funding_event")
        .rolling_sum(window_size=b7d, min_samples=b7d)
        .over("symbol")
        .alias("funding_carry_7d"),
        ts_zscore_expr("mark_index_basis_bps", window=b7d, alias="basis_z_7d"),
        pl.col("binance_delta_quote")
        .rolling_sum(window_size=b1d, min_samples=b1d)
        .over("symbol")
        .alias("_b_delta_1d"),
        pl.col("binance_volume_quote")
        .rolling_sum(window_size=b1d, min_samples=b1d)
        .over("symbol")
        .alias("_b_vol_1d"),
        pl.col("binance_delta_quote")
        .rolling_sum(window_size=b3d, min_samples=b3d)
        .over("symbol")
        .alias("_b_delta_3d"),
        pl.col("binance_volume_quote")
        .rolling_sum(window_size=b3d, min_samples=b3d)
        .over("symbol")
        .alias("_b_vol_3d"),
        (
            pl.col("volume_quote").rolling_sum(window_size=b1d, min_samples=b1d).over("symbol")
            if b1d > 1
            else pl.col("volume_quote")
        ).alias("_vol_24h"),
    )

    out = out.with_columns(
        (-pl.col("_log_ret_1d")).alias("short_rev_24h"),
        pl.when(pl.col("rv_7d").is_not_null() & (pl.col("rv_7d") > 1e-8))
        .then(pl.col("mom_7d") / pl.col("rv_7d"))
        .otherwise(None)
        .alias("mom_7d_vol_adj"),
        pl.when(pl.col("_b_vol_1d").is_not_null() & (pl.col("_b_vol_1d") > 0.0))
        .then(pl.col("_b_delta_1d") / pl.col("_b_vol_1d"))
        .otherwise(None)
        .alias("taker_imb_24h"),
        pl.when(pl.col("_b_vol_3d").is_not_null() & (pl.col("_b_vol_3d") > 0.0))
        .then(pl.col("_b_delta_3d") / pl.col("_b_vol_3d"))
        .otherwise(None)
        .alias("taker_imb_3d"),
        pl.when(
            pl.col("_vol_24h").is_not_null()
            & (pl.col("_vol_24h") > 0.0)
            & pl.col("rolling_daily_vol_med_30d").is_not_null()
            & (pl.col("rolling_daily_vol_med_30d") > 0.0)
        )
        .then((pl.col("_vol_24h") / pl.col("rolling_daily_vol_med_30d")).log())
        .otherwise(None)
        .alias("vol_shock_7d"),
    ).drop(["_log_ret_1d", "_b_delta_1d", "_b_vol_1d", "_b_delta_3d", "_b_vol_3d", "_vol_24h"])

    # Step 2: Cross-sectional ranks for base factors (needed for flow_price_div_3d)
    base_rank_names = [s.name for s in FACTOR_SPECS if s.name != "flow_price_div_3d"]
    out = out.with_columns([cs_rank_expr(name) for name in base_rank_names])

    # Step 3: Cross-sectional divergence factor + its rank
    out = out.with_columns(
        (pl.col("rank_taker_imb_3d") - pl.col("rank_mom_3d")).alias("flow_price_div_3d")
    ).with_columns(cs_rank_expr("flow_price_div_3d"))

    return out
