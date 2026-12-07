"""Leak-free cross-sectional & time-series Polars transforms and rolling BTC beta."""

from __future__ import annotations

import math

import polars as pl


def cs_rank_expr(
    col_name: str,
    eligible_col: str = "is_eligible",
    group_col: str = "close_ts",
    alias: str | None = None,
) -> pl.Expr:
    """Cross-sectional rank over eligible assets scaled to [-0.5, +0.5]."""
    masked = pl.when(pl.col(eligible_col)).then(pl.col(col_name)).otherwise(None)
    n_valid = masked.is_not_null().sum().over(group_col)
    rk = masked.rank(method="average").over(group_col)
    expr = (
        pl.when(masked.is_not_null() & (n_valid >= 2))
        .then(((rk - 1.0) / (n_valid - 1.0)) - 0.5)
        .otherwise(None)
    )
    return expr.alias(alias or f"rank_{col_name}")


def cs_zscore_expr(
    col_name: str,
    clip: float = 3.0,
    eligible_col: str = "is_eligible",
    group_col: str = "close_ts",
    alias: str | None = None,
) -> pl.Expr:
    """Cross-sectional z-score over eligible assets, clipped to [-clip, +clip]."""
    masked = pl.when(pl.col(eligible_col)).then(pl.col(col_name)).otherwise(None)
    mu = masked.mean().over(group_col)
    sd = masked.std().over(group_col)
    expr = (
        pl.when(masked.is_not_null() & sd.is_not_null() & (sd > 1e-12))
        .then(((masked - mu) / sd).clip(-clip, clip))
        .otherwise(None)
    )
    return expr.alias(alias or f"z_{col_name}")


def ts_zscore_expr(
    col_name: str,
    window: int,
    min_samples: int | None = None,
    clip: float = 4.0,
    alias: str | None = None,
) -> pl.Expr:
    """Strictly backward per-symbol rolling z-score."""
    ms = min_samples if min_samples is not None else max(4, window // 2)
    mu = pl.col(col_name).rolling_mean(window_size=window, min_samples=ms).over("symbol")
    sd = pl.col(col_name).rolling_std(window_size=window, min_samples=ms).over("symbol")
    expr = (
        pl.when(pl.col(col_name).is_not_null() & sd.is_not_null() & (sd > 1e-12))
        .then(((pl.col(col_name) - mu) / sd).clip(-clip, clip))
        .otherwise(None)
    )
    return expr.alias(alias or f"ts_z_{col_name}")


def add_rolling_btc_beta_and_vol(
    df: pl.DataFrame,
    bars_per_day: int,
    window_days: int = 30,
) -> pl.DataFrame:
    """Add strictly backward ``rolling_beta_btc`` and ``rolling_vol_30d``.

    ``rolling_beta_btc`` is computed from 1-bar simple returns over a trailing
    ``window_days`` window: ``cov(r_i, r_btc) / var(r_btc)``, clipped to
    ``[-3.0, 5.0]``. Uses ONLY information at ``<= close_ts``.
    """
    if df.is_empty():
        return df.with_columns(
            pl.lit(None, dtype=pl.Float64).alias("ret_1bar"),
            pl.lit(None, dtype=pl.Float64).alias("log_ret_1bar"),
            pl.lit(None, dtype=pl.Float64).alias("btc_ret_1bar"),
            pl.lit(None, dtype=pl.Float64).alias("rolling_beta_btc"),
            pl.lit(None, dtype=pl.Float64).alias("rolling_vol_30d"),
        )

    win = window_days * bars_per_day
    min_obs = max(10, win // 2)
    ann_factor = math.sqrt(365.0 * bars_per_day)

    base = df.sort(["symbol", "open_ts"]).with_columns(
        (pl.col("close") / pl.col("close").shift(1).over("symbol") - 1.0).alias("ret_1bar"),
        (pl.col("close") / pl.col("close").shift(1).over("symbol")).log().alias("log_ret_1bar"),
    )

    btc_series = (
        base.filter(pl.col("symbol") == "BTC")
        .select(
            pl.col("close_ts"),
            pl.col("ret_1bar").alias("btc_ret_1bar"),
        )
        .unique(subset=["close_ts"], keep="last")
    )

    joined = base.join(btc_series, on="close_ts", how="left").sort(["symbol", "open_ts"])

    # Compute rolling cov(r_i, r_btc) / var(r_btc) strictly backward per symbol
    joined = joined.with_columns(
        (pl.col("ret_1bar") * pl.col("btc_ret_1bar")).alias("_xy"),
        (pl.col("btc_ret_1bar") * pl.col("btc_ret_1bar")).alias("_bb"),
    ).with_columns(
        pl.col("ret_1bar").rolling_mean(win, min_samples=min_obs).over("symbol").alias("_mx"),
        pl.col("btc_ret_1bar").rolling_mean(win, min_samples=min_obs).over("symbol").alias("_mb"),
        pl.col("_xy").rolling_mean(win, min_samples=min_obs).over("symbol").alias("_mxy"),
        pl.col("_bb").rolling_mean(win, min_samples=min_obs).over("symbol").alias("_mbb"),
        (
            pl.col("log_ret_1bar").rolling_std(win, min_samples=min_obs).over("symbol")
            * ann_factor
        ).alias("rolling_vol_30d"),
    )

    cov_expr = pl.col("_mxy") - (pl.col("_mx") * pl.col("_mb"))
    var_expr = pl.col("_mbb") - (pl.col("_mb") * pl.col("_mb"))

    beta_expr = (
        pl.when(pl.col("symbol") == "BTC")
        .then(pl.when(pl.col("_mb").is_not_null()).then(pl.lit(1.0)).otherwise(None))
        .when(var_expr.is_not_null() & (var_expr > 1e-12) & cov_expr.is_not_null())
        .then((cov_expr / var_expr).clip(-3.0, 5.0))
        .otherwise(None)
        .alias("rolling_beta_btc")
    )

    return joined.with_columns(beta_expr).drop(["_xy", "_bb", "_mx", "_mb", "_mxy", "_mbb"])
