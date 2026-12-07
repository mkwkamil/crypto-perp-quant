"""Parquet storage helpers with zstd compression and idempotent incremental merges."""

from __future__ import annotations

from pathlib import Path
from typing import Dict, Optional, Tuple

import polars as pl


def raw_stream_path(raw_dir: Path, source: str, stream: str, symbol: str) -> Path:
    """Canonical path: data/raw/<source>/<stream>/<SYMBOL>.parquet."""
    return raw_dir / source / stream / f"{symbol.upper()}.parquet"


def existing_time_bounds(path: Path, ts_col: str) -> Optional[Tuple[int, int]]:
    """Return (min_ts, max_ts) from an existing Parquet file, or None if missing/empty."""
    if not path.exists():
        return None
    stats = (
        pl.scan_parquet(path)
        .select(
            pl.col(ts_col).min().alias("min_ts"),
            pl.col(ts_col).max().alias("max_ts"),
        )
        .collect()
    )
    if stats.is_empty():
        return None
    min_ts = stats["min_ts"][0]
    max_ts = stats["max_ts"][0]
    if min_ts is None or max_ts is None:
        return None
    return int(min_ts), int(max_ts)


def write_parquet_atomic(df: pl.DataFrame, path: Path) -> Path:
    """Atomically write a Polars DataFrame to zstd-compressed Parquet."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    df.write_parquet(tmp_path, compression="zstd")
    tmp_path.replace(path)
    return path


def merge_and_write_parquet(
    new_df: pl.DataFrame,
    path: Path,
    ts_col: str,
    schema: Dict[str, pl.DataType],
) -> pl.DataFrame:
    """Merge ``new_df`` with any existing file at ``path``, deduplicate on ``ts_col``, and save."""
    frames: list[pl.DataFrame] = []
    if path.exists():
        existing = pl.read_parquet(path)
        if not existing.is_empty():
            frames.append(_align_schema(existing, schema))
    if not new_df.is_empty():
        frames.append(_align_schema(new_df, schema))

    if not frames:
        merged = empty_frame(schema)
    elif len(frames) == 1:
        merged = frames[0]
    else:
        merged = pl.concat(frames, how="vertical")

    merged = merged.unique(subset=[ts_col], keep="last").sort(ts_col)
    if not merged.is_empty():
        write_parquet_atomic(merged, path)
    return merged


def empty_frame(schema: Dict[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


def _align_schema(df: pl.DataFrame, schema: Dict[str, pl.DataType]) -> pl.DataFrame:
    exprs = []
    for col, dtype in schema.items():
        if col in df.columns:
            exprs.append(pl.col(col).cast(dtype, strict=False).alias(col))
        else:
            exprs.append(pl.lit(None, dtype=dtype).alias(col))
    return df.select(exprs)
