"""Ex-ante market regime classifier (strictly backward from BTC returns)."""

from __future__ import annotations

import polars as pl


def add_btc_regime(
    df: pl.DataFrame,
    bars_per_day: int,
    lookback_days: int = 30,
    threshold: float = 0.10,
) -> pl.DataFrame:
    """Attach strictly causal ``btc_regime`` ('Bull', 'Bear', 'Sideways') at ``close_ts``."""
    if df.is_empty():
        return df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("btc_regime"))

    lb = lookback_days * bars_per_day
    btc = (
        df.filter(pl.col("symbol") == "BTC")
        .sort("open_ts")
        .select(
            pl.col("close_ts"),
            (pl.col("close") / pl.col("close").shift(lb) - 1.0).alias("_btc_ret_lb"),
        )
        .with_columns(
            pl.when(pl.col("_btc_ret_lb").is_null())
            .then(None)
            .when(pl.col("_btc_ret_lb") > threshold)
            .then(pl.lit("Bull"))
            .when(pl.col("_btc_ret_lb") < -threshold)
            .then(pl.lit("Bear"))
            .otherwise(pl.lit("Sideways"))
            .alias("btc_regime")
        )
        .select(["close_ts", "btc_regime"])
        .unique(subset=["close_ts"], keep="last")
    )
    return df.join(btc, on="close_ts", how="left")
