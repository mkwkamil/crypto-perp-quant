"""Leak-free normalization of raw exchange streams into 1h, 4h, and 1d Polars panels.

Anti-look-ahead & funding integrity invariants:
- Every bar carries explicit ``open_ts`` and ``close_ts`` (UTC epoch ms).
- Funding settlements are spliced with OKX as primary (``funding_source="okx"``)
  and Binance Vision archives as pre-retention fallback
  (``funding_source="binance_archive"``).
- Settlements join strictly on ``close_ts == funding_ts`` so an 08:00 UTC
  settlement attaches ONLY to the bar closing at 08:00 UTC.
- Missing funding data is NEVER masked as ``0.0``: ``funding_covered`` is True
  only when ``is_funding_bar`` is True or a valid prior settlement exists within
  ``< 8h``; otherwise ``funding_rate_event`` and ``realized_funding_event`` are
  ``null``.
- 1h -> 4h and 1h -> 1d aggregations align to UTC boundaries and flag
  ``bar_complete = (n_sub_bars == 4)`` / ``(n_sub_bars == 24)``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional, Sequence, Tuple

import polars as pl

from .config import DAY_MS, EIGHT_HOUR_MS, FOUR_HOUR_MS, HOUR_MS, IngestConfig
from .fetchers import (
    BINANCE_FUNDING_SCHEMA,
    BINANCE_KLINES_SCHEMA,
    COINBASE_SPOT_SCHEMA,
    OKX_FUNDING_SCHEMA,
    OKX_INDEX_SCHEMA,
    OKX_MARK_SCHEMA,
    OKX_OHLCV_SCHEMA,
)
from .storage import empty_frame, raw_stream_path, write_parquet_atomic

SPLICED_FUNDING_SCHEMA: Dict[str, pl.DataType] = {
    "funding_ts": pl.Int64,
    "funding_rate": pl.Float64,
    "realized_rate": pl.Float64,
    "funding_source": pl.Utf8,
}


def _read_or_empty(
    path: Path, schema: Dict[str, pl.DataType], ts_col: str
) -> pl.DataFrame:
    if not path.exists():
        return empty_frame(schema)
    df = pl.read_parquet(path)
    if df.is_empty():
        return empty_frame(schema)
    exprs = [
        pl.col(c).cast(dt, strict=False).alias(c)
        if c in df.columns
        else pl.lit(None, dtype=dt).alias(c)
        for c, dt in schema.items()
    ]
    return df.select(exprs).unique(subset=[ts_col], keep="last").sort(ts_col)


def _null_preserving_sum(col_name: str) -> pl.Expr:
    return (
        pl.when(pl.col(col_name).is_not_null().any())
        .then(pl.col(col_name).sum())
        .otherwise(None)
        .alias(col_name)
    )


def build_spliced_funding(
    okx_funding: pl.DataFrame, binance_funding: pl.DataFrame
) -> pl.DataFrame:
    """Combine OKX funding (primary) with Binance Vision funding (historical fallback)."""
    frames = []
    if not binance_funding.is_empty():
        frames.append(
            binance_funding.select(
                (
                    ((pl.col("funding_ts") + (HOUR_MS // 2)) // HOUR_MS) * HOUR_MS
                ).alias("funding_ts"),
                pl.col("funding_rate").cast(pl.Float64),
                pl.col("funding_rate").cast(pl.Float64).alias("realized_rate"),
                pl.lit("binance_archive").alias("funding_source"),
                pl.lit(0, dtype=pl.Int8).alias("_prio"),
            )
        )
    if not okx_funding.is_empty():
        frames.append(
            okx_funding.select(
                (
                    ((pl.col("funding_ts") + (HOUR_MS // 2)) // HOUR_MS) * HOUR_MS
                ).alias("funding_ts"),
                pl.col("funding_rate").cast(pl.Float64),
                pl.col("realized_rate").cast(pl.Float64),
                pl.lit("okx").alias("funding_source"),
                pl.lit(1, dtype=pl.Int8).alias("_prio"),
            )
        )
    if not frames:
        return empty_frame(SPLICED_FUNDING_SCHEMA)

    return (
        pl.concat(frames, how="vertical")
        .sort(["funding_ts", "_prio"])
        .unique(subset=["funding_ts"], keep="last")
        .drop("_prio")
        .sort("funding_ts")
    )


def build_symbol_panel_1h(
    raw_dir: Path,
    symbol: str,
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
) -> pl.DataFrame:
    """Build a normalized, leak-free 1h Polars DataFrame for a single symbol."""
    sym = symbol.upper()
    ohlcv = _read_or_empty(
        raw_stream_path(raw_dir, "okx", "ohlcv_1h", sym), OKX_OHLCV_SCHEMA, "open_ts"
    )
    if ohlcv.is_empty():
        return pl.DataFrame()

    if start_ms is not None:
        ohlcv = ohlcv.filter(pl.col("open_ts") >= start_ms)
    if end_ms is not None:
        ohlcv = ohlcv.filter(pl.col("open_ts") <= end_ms)
    if ohlcv.is_empty():
        return pl.DataFrame()

    mark = _read_or_empty(
        raw_stream_path(raw_dir, "okx", "mark_1h", sym), OKX_MARK_SCHEMA, "open_ts"
    ).drop("close_ts")
    index = _read_or_empty(
        raw_stream_path(raw_dir, "okx", "index_1h", sym), OKX_INDEX_SCHEMA, "open_ts"
    ).drop("close_ts")
    okx_funding = _read_or_empty(
        raw_stream_path(raw_dir, "okx", "funding_8h", sym),
        OKX_FUNDING_SCHEMA,
        "funding_ts",
    )
    bin_funding = _read_or_empty(
        raw_stream_path(raw_dir, "binance", "funding", sym),
        BINANCE_FUNDING_SCHEMA,
        "funding_ts",
    )
    funding = build_spliced_funding(okx_funding, bin_funding)

    binance = _read_or_empty(
        raw_stream_path(raw_dir, "binance", "klines_1h", sym),
        BINANCE_KLINES_SCHEMA,
        "open_ts",
    ).drop("close_ts")
    coinbase = _read_or_empty(
        raw_stream_path(raw_dir, "coinbase", "spot_1h", sym),
        COINBASE_SPOT_SCHEMA,
        "open_ts",
    ).drop("close_ts")

    df = (
        ohlcv.with_columns((pl.col("open_ts") + HOUR_MS).alias("close_ts"))
        .sort("open_ts")
        .join(mark, on="open_ts", how="left")
        .join(index, on="open_ts", how="left")
        .join(binance, on="open_ts", how="left")
        .join(coinbase, on="open_ts", how="left")
    )

    # Exact settlement alignment: attaches ONLY to the bar closing at funding_ts
    funding_exact = funding.select(
        pl.col("funding_ts"),
        pl.col("funding_rate").alias("_fr_exact"),
        pl.col("realized_rate").alias("_rr_exact"),
        pl.col("funding_source").alias("funding_source"),
    )
    df = df.join(funding_exact, left_on="close_ts", right_on="funding_ts", how="left")

    # Backward-only last settled funding rate + causal coverage check (< 8h since last settlement)
    if not funding.is_empty():
        funding_asof = funding.select(
            pl.col("funding_ts").alias("_prev_funding_ts"),
            pl.col("funding_rate").alias("last_funding_rate"),
            pl.col("funding_source").alias("last_funding_source"),
        ).sort("_prev_funding_ts")
        df = df.sort("close_ts").join_asof(
            funding_asof,
            left_on="close_ts",
            right_on="_prev_funding_ts",
            strategy="backward",
        )
    else:
        df = df.with_columns(
            pl.lit(None, dtype=pl.Int64).alias("_prev_funding_ts"),
            pl.lit(None, dtype=pl.Float64).alias("last_funding_rate"),
            pl.lit(None, dtype=pl.Utf8).alias("last_funding_source"),
        )

    is_settlement = pl.col("_fr_exact").is_not_null()
    is_covered = is_settlement | (
        pl.col("_prev_funding_ts").is_not_null()
        & ((pl.col("close_ts") - pl.col("_prev_funding_ts")) < EIGHT_HOUR_MS)
    )

    df = df.with_columns(
        pl.lit(sym).alias("symbol"),
        pl.from_epoch(pl.col("open_ts"), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("open_dt"),
        pl.from_epoch(pl.col("close_ts"), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("close_dt"),
        is_settlement.alias("is_funding_bar"),
        is_covered.alias("funding_covered"),
        pl.when(is_settlement).then(1).otherwise(0).cast(pl.Int32).alias("funding_count"),
        pl.when(is_settlement)
        .then(pl.col("_fr_exact"))
        .when(is_covered)
        .then(pl.lit(0.0))
        .otherwise(None)
        .alias("funding_rate_event"),
        pl.when(is_settlement)
        .then(pl.col("_rr_exact"))
        .when(is_covered)
        .then(pl.lit(0.0))
        .otherwise(None)
        .alias("realized_funding_event"),
        (pl.col("binance_volume_base") - pl.col("binance_taker_buy_base")).alias(
            "binance_taker_sell_base"
        ),
        (pl.col("binance_volume_quote") - pl.col("binance_taker_buy_quote")).alias(
            "binance_taker_sell_quote"
        ),
        (2.0 * pl.col("binance_taker_buy_base") - pl.col("binance_volume_base")).alias(
            "binance_delta_base"
        ),
        (2.0 * pl.col("binance_taker_buy_quote") - pl.col("binance_volume_quote")).alias(
            "binance_delta_quote"
        ),
        pl.when(pl.col("index_close") > 0)
        .then(((pl.col("mark_close") / pl.col("index_close")) - 1.0) * 10_000.0)
        .otherwise(None)
        .alias("mark_index_basis_bps"),
        pl.when(pl.col("index_close") > 0)
        .then(((pl.col("cb_close") / pl.col("index_close")) - 1.0) * 10_000.0)
        .otherwise(None)
        .alias("cb_premium_bps"),
        pl.lit(1, dtype=pl.Int32).alias("n_sub_bars"),
        pl.lit(True, dtype=pl.Boolean).alias("bar_complete"),
    ).drop(["_fr_exact", "_rr_exact", "_prev_funding_ts"])

    return df.select(_PANEL_COLUMNS).sort("open_ts")


_PANEL_COLUMNS = [
    "symbol",
    "open_ts",
    "close_ts",
    "open_dt",
    "close_dt",
    "open",
    "high",
    "low",
    "close",
    "volume_contracts",
    "volume_base",
    "volume_quote",
    "mark_open",
    "mark_high",
    "mark_low",
    "mark_close",
    "index_open",
    "index_high",
    "index_low",
    "index_close",
    "mark_index_basis_bps",
    "funding_covered",
    "is_funding_bar",
    "funding_count",
    "funding_rate_event",
    "realized_funding_event",
    "funding_source",
    "last_funding_rate",
    "last_funding_source",
    "binance_open",
    "binance_high",
    "binance_low",
    "binance_close",
    "binance_volume_base",
    "binance_volume_quote",
    "binance_trade_count",
    "binance_taker_buy_base",
    "binance_taker_buy_quote",
    "binance_taker_sell_base",
    "binance_taker_sell_quote",
    "binance_delta_base",
    "binance_delta_quote",
    "cb_open",
    "cb_high",
    "cb_low",
    "cb_close",
    "cb_volume_base",
    "cb_premium_bps",
    "n_sub_bars",
    "bar_complete",
]


def build_panel_1h(
    raw_dir: Path,
    symbols: Sequence[str],
    start_ms: Optional[int] = None,
    end_ms: Optional[int] = None,
) -> pl.DataFrame:
    """Build the multi-asset 1h panel for all available symbols in ``raw_dir``."""
    frames = []
    for sym in symbols:
        df = build_symbol_panel_1h(raw_dir, sym, start_ms=start_ms, end_ms=end_ms)
        if not df.is_empty():
            frames.append(df)
    if not frames:
        return pl.DataFrame()
    return (
        pl.concat(frames, how="vertical")
        .unique(subset=["symbol", "open_ts"], keep="last")
        .sort(["symbol", "open_ts"])
    )


def _aggregate_1h_to_higher(
    panel_1h: pl.DataFrame, interval_ms: int, expected_sub_bars: int
) -> pl.DataFrame:
    """Aggregate a normalized 1h panel into a leak-free higher-timeframe UTC panel."""
    if panel_1h.is_empty():
        return panel_1h.clone()

    clean_1h = (
        panel_1h.unique(subset=["symbol", "open_ts"], keep="last")
        .sort(["symbol", "open_ts"])
        .with_columns(
            ((pl.col("open_ts") // interval_ms) * interval_ms).alias("_bucket_open_ts")
        )
    )

    agg = (
        clean_1h.group_by(["symbol", "_bucket_open_ts"], maintain_order=True)
        .agg(
            pl.col("open").first().alias("open"),
            pl.col("high").max().alias("high"),
            pl.col("low").min().alias("low"),
            pl.col("close").last().alias("close"),
            pl.col("volume_contracts").sum().alias("volume_contracts"),
            pl.col("volume_base").sum().alias("volume_base"),
            pl.col("volume_quote").sum().alias("volume_quote"),
            pl.col("mark_open").drop_nulls().first().alias("mark_open"),
            pl.col("mark_high").max().alias("mark_high"),
            pl.col("mark_low").min().alias("mark_low"),
            pl.col("mark_close").drop_nulls().last().alias("mark_close"),
            pl.col("index_open").drop_nulls().first().alias("index_open"),
            pl.col("index_high").max().alias("index_high"),
            pl.col("index_low").min().alias("index_low"),
            pl.col("index_close").drop_nulls().last().alias("index_close"),
            pl.col("funding_covered").all().alias("funding_covered"),
            pl.col("is_funding_bar").any().alias("is_funding_bar"),
            pl.col("funding_count").sum().cast(pl.Int32).alias("funding_count"),
            pl.col("funding_rate_event").sum().alias("_fr_sum"),
            pl.col("realized_funding_event").sum().alias("_rr_sum"),
            pl.col("funding_source").drop_nulls().n_unique().alias("_n_src"),
            pl.col("funding_source").drop_nulls().first().alias("_first_src"),
            pl.col("last_funding_rate").drop_nulls().last().alias("last_funding_rate"),
            pl.col("last_funding_source")
            .drop_nulls()
            .last()
            .alias("last_funding_source"),
            pl.col("binance_open").drop_nulls().first().alias("binance_open"),
            pl.col("binance_high").max().alias("binance_high"),
            pl.col("binance_low").min().alias("binance_low"),
            pl.col("binance_close").drop_nulls().last().alias("binance_close"),
            _null_preserving_sum("binance_volume_base"),
            _null_preserving_sum("binance_volume_quote"),
            _null_preserving_sum("binance_trade_count"),
            _null_preserving_sum("binance_taker_buy_base"),
            _null_preserving_sum("binance_taker_buy_quote"),
            _null_preserving_sum("binance_taker_sell_base"),
            _null_preserving_sum("binance_taker_sell_quote"),
            _null_preserving_sum("binance_delta_base"),
            _null_preserving_sum("binance_delta_quote"),
            pl.col("cb_open").drop_nulls().first().alias("cb_open"),
            pl.col("cb_high").max().alias("cb_high"),
            pl.col("cb_low").min().alias("cb_low"),
            pl.col("cb_close").drop_nulls().last().alias("cb_close"),
            _null_preserving_sum("cb_volume_base"),
            pl.len().cast(pl.Int32).alias("n_sub_bars"),
            (pl.len() == expected_sub_bars).alias("bar_complete"),
        )
        .rename({"_bucket_open_ts": "open_ts"})
        .with_columns(
            (pl.col("open_ts") + interval_ms).alias("close_ts"),
        )
        .with_columns(
            pl.from_epoch(pl.col("open_ts"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("open_dt"),
            pl.from_epoch(pl.col("close_ts"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("close_dt"),
            pl.when(pl.col("funding_covered") | pl.col("is_funding_bar"))
            .then(pl.col("_fr_sum"))
            .otherwise(None)
            .alias("funding_rate_event"),
            pl.when(pl.col("funding_covered") | pl.col("is_funding_bar"))
            .then(pl.col("_rr_sum"))
            .otherwise(None)
            .alias("realized_funding_event"),
            pl.when(pl.col("_n_src") == 0)
            .then(None)
            .when(pl.col("_n_src") == 1)
            .then(pl.col("_first_src"))
            .otherwise(pl.lit("mixed"))
            .alias("funding_source"),
            pl.when(pl.col("index_close") > 0)
            .then(((pl.col("mark_close") / pl.col("index_close")) - 1.0) * 10_000.0)
            .otherwise(None)
            .alias("mark_index_basis_bps"),
            pl.when(pl.col("index_close") > 0)
            .then(((pl.col("cb_close") / pl.col("index_close")) - 1.0) * 10_000.0)
            .otherwise(None)
            .alias("cb_premium_bps"),
        )
        .drop(["_fr_sum", "_rr_sum", "_n_src", "_first_src"])
        .select(_PANEL_COLUMNS)
        .sort(["symbol", "open_ts"])
    )
    return agg


def aggregate_1h_to_4h(panel_1h: pl.DataFrame) -> pl.DataFrame:
    """Aggregate a normalized 1h panel into a leak-free 4h UTC-aligned panel."""
    return _aggregate_1h_to_higher(panel_1h, FOUR_HOUR_MS, expected_sub_bars=4)


def aggregate_1h_to_1d(panel_1h: pl.DataFrame) -> pl.DataFrame:
    """Aggregate a normalized 1h panel into a leak-free 1d (00:00 UTC) panel."""
    return _aggregate_1h_to_higher(panel_1h, DAY_MS, expected_sub_bars=24)


def normalize_and_save(
    cfg: IngestConfig,
) -> Tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Build and persist ``panel_1h.parquet``, ``panel_4h.parquet``, and ``panel_1d.parquet``."""
    panel_1h = build_panel_1h(
        cfg.raw_dir, cfg.symbols, start_ms=cfg.start_ms, end_ms=cfg.end_ms
    )
    panel_4h = aggregate_1h_to_4h(panel_1h)
    panel_1d = aggregate_1h_to_1d(panel_1h)

    if not panel_1h.is_empty():
        write_parquet_atomic(panel_1h, cfg.processed_dir / "panel_1h.parquet")
    if not panel_4h.is_empty():
        write_parquet_atomic(panel_4h, cfg.processed_dir / "panel_4h.parquet")
    if not panel_1d.is_empty():
        write_parquet_atomic(panel_1d, cfg.processed_dir / "panel_1d.parquet")
    return panel_1h, panel_4h, panel_1d
