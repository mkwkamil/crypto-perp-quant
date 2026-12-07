"""Built-in data quality & funding-overlap auditing for 1h, 4h, and 1d panels."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Sequence

import polars as pl

from .config import HOUR_MS
from .fetchers import BINANCE_FUNDING_SCHEMA, OKX_FUNDING_SCHEMA
from .storage import raw_stream_path

PRICE_COLUMNS = (
    "open",
    "high",
    "low",
    "close",
    "mark_open",
    "mark_high",
    "mark_low",
    "mark_close",
    "index_open",
    "index_high",
    "index_low",
    "index_close",
    "binance_close",
    "cb_close",
)

QUALITY_SCHEMA: Dict[str, pl.DataType] = {
    "symbol": pl.Utf8,
    "first_ts": pl.Int64,
    "first_utc": pl.Utf8,
    "last_ts": pl.Int64,
    "last_utc": pl.Utf8,
    "row_count": pl.Int64,
    "expected_bars": pl.Int64,
    "missing_bars": pl.Int64,
    "gap_count": pl.Int64,
    "duplicate_ts_count": pl.Int64,
    "non_positive_price_rows": pl.Int64,
    "nan_or_inf_rows": pl.Int64,
    "incomplete_bars": pl.Int64,
    "funding_events": pl.Int64,
    "unfunded_bars": pl.Int64,
    "cb_missing_bars": pl.Int64,
}

OVERLAP_SCHEMA: Dict[str, pl.DataType] = {
    "symbol": pl.Utf8,
    "okx_rows": pl.Int64,
    "binance_rows": pl.Int64,
    "overlap_matched": pl.Int64,
    "okx_in_window": pl.Int64,
    "ts_match_pct": pl.Float64,
    "mode_interval_h": pl.Int64,
    "okx_mean_bps": pl.Float64,
    "binance_mean_bps": pl.Float64,
    "mae_bps": pl.Float64,
    "pearson_corr": pl.Float64,
}


def _fmt_utc(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime(
        "%Y-%m-%d %H:%M"
    )


def build_quality_report(panel_df: pl.DataFrame, interval_ms: int) -> pl.DataFrame:
    """Audit gaps, duplicates, invalid prices (<= 0), NaN/Inf, funding coverage, and listing ts."""
    if panel_df.is_empty():
        return pl.DataFrame(schema=QUALITY_SCHEMA)

    present_price_cols = [c for c in PRICE_COLUMNS if c in panel_df.columns]
    float_cols = [
        c for c, dt in panel_df.schema.items() if dt in (pl.Float32, pl.Float64)
    ]

    rows: List[Dict[str, object]] = []
    symbols = panel_df["symbol"].unique().sort().to_list()

    for sym in symbols:
        sub = panel_df.filter(pl.col("symbol") == sym)
        row_count = sub.height
        unique_ts = sub["open_ts"].unique().sort()
        n_unique = unique_ts.len()
        dup_count = row_count - n_unique

        first_ts = int(unique_ts[0])
        last_ts = int(unique_ts[-1])
        expected_bars = ((last_ts - first_ts) // interval_ms) + 1
        missing_bars = max(0, expected_bars - n_unique)

        diffs = unique_ts.diff().drop_nulls()
        gap_count = int((diffs > interval_ms).sum()) if diffs.len() > 0 else 0

        if present_price_cols:
            non_pos_expr = pl.any_horizontal(
                [(pl.col(c).is_not_null() & (pl.col(c) <= 0.0)) for c in present_price_cols]
            )
            non_pos_rows = int(sub.select(non_pos_expr.sum()).item() or 0)
        else:
            non_pos_rows = 0

        if float_cols:
            nan_inf_expr = pl.any_horizontal(
                [(pl.col(c).is_nan() | pl.col(c).is_infinite()) for c in float_cols]
            )
            nan_inf_rows = int(sub.select(nan_inf_expr.sum()).item() or 0)
        else:
            nan_inf_rows = 0

        incomplete_bars = (
            int(sub.filter(~pl.col("bar_complete")).height)
            if "bar_complete" in sub.columns
            else 0
        )
        funding_events = (
            int(sub["funding_count"].sum())
            if "funding_count" in sub.columns
            else (
                int(sub.filter(pl.col("is_funding_bar")).height)
                if "is_funding_bar" in sub.columns
                else 0
            )
        )
        unfunded_bars = (
            int(sub.filter(~pl.col("funding_covered")).height)
            if "funding_covered" in sub.columns
            else 0
        )
        cb_missing_bars = (
            int(sub.filter(pl.col("cb_close").is_null()).height)
            if "cb_close" in sub.columns and sub["cb_close"].is_not_null().any()
            else 0
        )

        rows.append(
            {
                "symbol": sym,
                "first_ts": first_ts,
                "first_utc": _fmt_utc(first_ts),
                "last_ts": last_ts,
                "last_utc": _fmt_utc(last_ts),
                "row_count": row_count,
                "expected_bars": expected_bars,
                "missing_bars": missing_bars,
                "gap_count": gap_count,
                "duplicate_ts_count": dup_count,
                "non_positive_price_rows": non_pos_rows,
                "nan_or_inf_rows": nan_inf_rows,
                "incomplete_bars": incomplete_bars,
                "funding_events": funding_events,
                "unfunded_bars": unfunded_bars,
                "cb_missing_bars": cb_missing_bars,
            }
        )

    return pl.DataFrame(rows, schema=QUALITY_SCHEMA)


def format_quality_report(
    report_df: pl.DataFrame, title: str = "Data Quality Report"
) -> str:
    """Format a quality report DataFrame into a concise terminal/Markdown table."""
    if report_df.is_empty():
        return f"=== {title} ===\n(empty panel)"

    lines = [
        f"=== {title} ===",
        f"{'SYM':<6} {'FIRST_UTC':<16} {'LAST_UTC':<16} {'ROWS':>7} {'MISS':>5} {'GAPS':>4} {'DUPS':>4} {'<=0':>4} {'NaN':>4} {'INC':>4} {'FUND':>6} {'UNFUND':>6} {'CB_GAP':>6}",
        "-" * 106,
    ]
    for r in report_df.iter_rows(named=True):
        lines.append(
            f"{r['symbol']:<6} {r['first_utc']:<16} {r['last_utc']:<16} "
            f"{r['row_count']:>7} {r['missing_bars']:>5} {r['gap_count']:>4} "
            f"{r['duplicate_ts_count']:>4} {r['non_positive_price_rows']:>4} "
            f"{r['nan_or_inf_rows']:>4} {r['incomplete_bars']:>4} "
            f"{r['funding_events']:>6} {r['unfunded_bars']:>6} {r['cb_missing_bars']:>6}"
        )
    return "\n".join(lines)


def audit_funding_overlap(raw_dir: Path, symbols: Sequence[str]) -> pl.DataFrame:
    """Compare OKX vs Binance funding timestamps and distribution over their overlap window."""
    rows: List[Dict[str, object]] = []
    for sym in symbols:
        p_okx = raw_stream_path(raw_dir, "okx", "funding_8h", sym)
        p_bin = raw_stream_path(raw_dir, "binance", "funding", sym)
        if not p_okx.exists() or not p_bin.exists():
            continue

        df_okx = pl.read_parquet(p_okx)
        df_bin = pl.read_parquet(p_bin)
        if df_okx.is_empty() or df_bin.is_empty():
            continue

        df_okx = (
            df_okx.with_columns(
                (((pl.col("funding_ts") + (HOUR_MS // 2)) // HOUR_MS) * HOUR_MS).alias(
                    "funding_ts"
                )
            )
            .unique("funding_ts")
            .sort("funding_ts")
        )
        df_bin = (
            df_bin.with_columns(
                (((pl.col("funding_ts") + (HOUR_MS // 2)) // HOUR_MS) * HOUR_MS).alias(
                    "funding_ts"
                )
            )
            .unique("funding_ts")
            .sort("funding_ts")
        )

        win_start = max(int(df_okx["funding_ts"].min()), int(df_bin["funding_ts"].min()))
        win_end = min(int(df_okx["funding_ts"].max()), int(df_bin["funding_ts"].max()))
        if win_start > win_end:
            continue

        okx_w = df_okx.filter(
            (pl.col("funding_ts") >= win_start) & (pl.col("funding_ts") <= win_end)
        )
        bin_w = df_bin.filter(
            (pl.col("funding_ts") >= win_start) & (pl.col("funding_ts") <= win_end)
        )
        joined = okx_w.join(
            bin_w.select(
                pl.col("funding_ts"), pl.col("funding_rate").alias("bin_rate")
            ),
            on="funding_ts",
            how="inner",
        )

        diffs = okx_w["funding_ts"].diff().drop_nulls() // HOUR_MS
        mode_h = int(diffs.mode()[0]) if diffs.len() > 0 else 8
        match_pct = (
            (joined.height / okx_w.height) * 100.0 if okx_w.height > 0 else 0.0
        )
        okx_mean = float(joined["realized_rate"].mean() * 1e4) if joined.height > 0 else 0.0
        bin_mean = float(joined["bin_rate"].mean() * 1e4) if joined.height > 0 else 0.0
        mae = (
            float((joined["realized_rate"] - joined["bin_rate"]).abs().mean() * 1e4)
            if joined.height > 0
            else 0.0
        )
        corr = (
            float(joined.select(pl.corr("realized_rate", "bin_rate")).item() or 0.0)
            if joined.height > 2
            else 0.0
        )

        rows.append(
            {
                "symbol": sym.upper(),
                "okx_rows": df_okx.height,
                "binance_rows": df_bin.height,
                "overlap_matched": joined.height,
                "okx_in_window": okx_w.height,
                "ts_match_pct": match_pct,
                "mode_interval_h": mode_h,
                "okx_mean_bps": okx_mean,
                "binance_mean_bps": bin_mean,
                "mae_bps": mae,
                "pearson_corr": corr,
            }
        )

    return (
        pl.DataFrame(rows, schema=OVERLAP_SCHEMA)
        if rows
        else pl.DataFrame(schema=OVERLAP_SCHEMA)
    )


def format_funding_overlap_report(df: pl.DataFrame) -> str:
    if df.is_empty():
        return "=== Funding Overlap Audit (OKX vs Binance) ===\n(no overlapping funding streams)"
    lines = [
        "=== Funding Overlap Audit (OKX vs Binance) ===",
        f"{'SYM':<6} {'OKX_N':>6} {'BIN_N':>7} {'MATCH':>9} {'TS_%':>7} {'INT_H':>5} {'OKX_BPS':>8} {'BIN_BPS':>8} {'MAE_BPS':>8} {'CORR':>6}",
        "-" * 82,
    ]
    for r in df.iter_rows(named=True):
        match_str = f"{r['overlap_matched']}/{r['okx_in_window']}"
        lines.append(
            f"{r['symbol']:<6} {r['okx_rows']:>6} {r['binance_rows']:>7} "
            f"{match_str:>9} {r['ts_match_pct']:>6.1f}% {r['mode_interval_h']:>5} "
            f"{r['okx_mean_bps']:>+8.2f} {r['binance_mean_bps']:>+8.2f} "
            f"{r['mae_bps']:>8.2f} {r['pearson_corr']:>6.3f}"
        )
    return "\n".join(lines)
