"""Public historical data fetchers for OKX, Binance Futures, and Coinbase Spot.

All raw streams are persisted as zstd-compressed Parquet under ``data/raw/``
with idempotent incremental resume, zero duplicate timestamps, live progress
logging, and concurrent per-symbol stream fetching.
"""

from __future__ import annotations

import io
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, List, Optional, Tuple

import polars as pl

from .config import (
    EIGHT_HOUR_MS,
    HOUR_MS,
    IngestConfig,
    binance_futures_symbol,
    coinbase_spot_id,
    okx_index_id,
    okx_swap_id,
)
from .http_client import HttpNotFoundError, PublicHttpClient
from .storage import (
    empty_frame,
    existing_time_bounds,
    merge_and_write_parquet,
    raw_stream_path,
)

_PRINT_LOCK = threading.Lock()


def _log(msg: str) -> None:
    with _PRINT_LOCK:
        print(msg, flush=True)


def _fmt_day(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


OKX_OHLCV_SCHEMA: Dict[str, pl.DataType] = {
    "open_ts": pl.Int64,
    "close_ts": pl.Int64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume_contracts": pl.Float64,
    "volume_base": pl.Float64,
    "volume_quote": pl.Float64,
}

OKX_MARK_SCHEMA: Dict[str, pl.DataType] = {
    "open_ts": pl.Int64,
    "close_ts": pl.Int64,
    "mark_open": pl.Float64,
    "mark_high": pl.Float64,
    "mark_low": pl.Float64,
    "mark_close": pl.Float64,
}

OKX_INDEX_SCHEMA: Dict[str, pl.DataType] = {
    "open_ts": pl.Int64,
    "close_ts": pl.Int64,
    "index_open": pl.Float64,
    "index_high": pl.Float64,
    "index_low": pl.Float64,
    "index_close": pl.Float64,
}

OKX_FUNDING_SCHEMA: Dict[str, pl.DataType] = {
    "funding_ts": pl.Int64,
    "funding_rate": pl.Float64,
    "realized_rate": pl.Float64,
}

BINANCE_FUNDING_SCHEMA: Dict[str, pl.DataType] = {
    "funding_ts": pl.Int64,
    "funding_interval_h": pl.Int32,
    "funding_rate": pl.Float64,
}

BINANCE_KLINES_SCHEMA: Dict[str, pl.DataType] = {
    "open_ts": pl.Int64,
    "close_ts": pl.Int64,
    "binance_open": pl.Float64,
    "binance_high": pl.Float64,
    "binance_low": pl.Float64,
    "binance_close": pl.Float64,
    "binance_volume_base": pl.Float64,
    "binance_volume_quote": pl.Float64,
    "binance_trade_count": pl.Int64,
    "binance_taker_buy_base": pl.Float64,
    "binance_taker_buy_quote": pl.Float64,
}

COINBASE_SPOT_SCHEMA: Dict[str, pl.DataType] = {
    "open_ts": pl.Int64,
    "close_ts": pl.Int64,
    "cb_open": pl.Float64,
    "cb_high": pl.Float64,
    "cb_low": pl.Float64,
    "cb_close": pl.Float64,
    "cb_volume_base": pl.Float64,
}


def round_to_hour_ms(ts_ms: int) -> int:
    """Snap settlement timestamps with millisecond engine jitter (e.g. +9ms) to exact UTC hour."""
    return ((ts_ms + (HOUR_MS // 2)) // HOUR_MS) * HOUR_MS


def _funding_query_end_ms(end_ms: int) -> int:
    """Extend funding upper bound to cover the close_ts of the last 1h candle."""
    return ((end_ms // HOUR_MS) + 1) * HOUR_MS


def _missing_windows(
    start_ms: int,
    end_ms: int,
    bounds: Optional[Tuple[int, int]],
    step_ms: int,
) -> List[Tuple[int, int]]:
    """Compute missing [start, end] windows relative to already-stored bounds."""
    if bounds is None:
        return [(start_ms, end_ms)]
    min_ts, max_ts = bounds
    windows: List[Tuple[int, int]] = []
    if start_ms + step_ms <= min_ts:
        windows.append((start_ms, min_ts - 1))
    if end_ms - step_ms >= max_ts:
        windows.append((max_ts + 1, end_ms))
    return windows


# ---------------------------------------------------------------------------
# OKX Perpetuals (OHLCV 1h, Mark 1h, Index 1h, Funding 8h/4h)
# ---------------------------------------------------------------------------


def _fetch_okx_paginated(
    client: PublicHttpClient,
    url: str,
    inst_id: str,
    start_ms: int,
    end_ms: int,
    sleep_s: float,
    extra_params: Optional[Dict[str, str]] = None,
    ts_extractor=lambda row: int(row[0]),
    progress_label: Optional[str] = None,
) -> List[object]:
    """Walk OKX history endpoints backward using ``after=<cursor_ms>``."""
    collected: List[object] = []
    cursor_ms = end_ms + 1
    pages = 0

    while cursor_ms > start_ms:
        params: Dict[str, object] = {
            "instId": inst_id,
            "after": str(cursor_ms),
            "limit": "100",
        }
        if extra_params:
            params.update(extra_params)

        payload = client.get_json(url, params=params)
        if not isinstance(payload, dict) or payload.get("code") not in ("0", 0):
            msg = payload.get("msg") if isinstance(payload, dict) else str(payload)
            raise RuntimeError(f"OKX API error for {inst_id} ({url}): {msg}")

        rows = payload.get("data") or []
        if not rows:
            break

        oldest_ts: Optional[int] = None
        for row in rows:
            ts = ts_extractor(row)
            if oldest_ts is None or ts < oldest_ts:
                oldest_ts = ts
            if start_ms <= ts <= end_ms:
                collected.append(row)

        pages += 1
        if progress_label and pages % 50 == 0 and oldest_ts is not None:
            _log(f"    [{progress_label}] <- {_fmt_day(oldest_ts)} ({len(collected):,} rows)")

        if oldest_ts is None or oldest_ts >= cursor_ms or oldest_ts <= start_ms:
            break
        cursor_ms = oldest_ts
        if sleep_s > 0:
            time.sleep(sleep_s)

    return collected


def fetch_okx_ohlcv_1h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    path = raw_stream_path(cfg.raw_dir, "okx", "ohlcv_1h", symbol)
    windows = _missing_windows(
        cfg.start_ms, cfg.end_ms, existing_time_bounds(path, "open_ts"), HOUR_MS
    )
    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} okx_ohlcv_1h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    inst = okx_swap_id(symbol)
    url = f"{cfg.okx_base_url}/api/v5/market/history-candles"
    records: List[Dict[str, object]] = []
    for w_start, w_end in windows:
        raw_rows = _fetch_okx_paginated(
            client,
            url,
            inst,
            w_start,
            w_end,
            cfg.okx_rate_sleep_s,
            {"bar": "1H"},
            progress_label=f"{symbol} okx_ohlcv_1h",
        )
        for r in raw_rows:
            if len(r) >= 9 and str(r[8]) != "1":
                continue
            open_ts = int(r[0])
            records.append(
                {
                    "open_ts": open_ts,
                    "close_ts": open_ts + HOUR_MS,
                    "open": float(r[1]),
                    "high": float(r[2]),
                    "low": float(r[3]),
                    "close": float(r[4]),
                    "volume_contracts": float(r[5]),
                    "volume_base": float(r[6]),
                    "volume_quote": float(r[7]),
                }
            )

    new_df = (
        pl.DataFrame(records, schema=OKX_OHLCV_SCHEMA)
        if records
        else empty_frame(OKX_OHLCV_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "open_ts", OKX_OHLCV_SCHEMA)
    _log(f"    [{symbol} okx_ohlcv_1h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


def fetch_okx_mark_1h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    path = raw_stream_path(cfg.raw_dir, "okx", "mark_1h", symbol)
    windows = _missing_windows(
        cfg.start_ms, cfg.end_ms, existing_time_bounds(path, "open_ts"), HOUR_MS
    )
    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} okx_mark_1h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    inst = okx_swap_id(symbol)
    url = f"{cfg.okx_base_url}/api/v5/market/history-mark-price-candles"
    records: List[Dict[str, object]] = []
    for w_start, w_end in windows:
        raw_rows = _fetch_okx_paginated(
            client,
            url,
            inst,
            w_start,
            w_end,
            cfg.okx_rate_sleep_s,
            {"bar": "1H"},
            progress_label=f"{symbol} okx_mark_1h",
        )
        for r in raw_rows:
            if len(r) >= 6 and str(r[5]) != "1":
                continue
            open_ts = int(r[0])
            records.append(
                {
                    "open_ts": open_ts,
                    "close_ts": open_ts + HOUR_MS,
                    "mark_open": float(r[1]),
                    "mark_high": float(r[2]),
                    "mark_low": float(r[3]),
                    "mark_close": float(r[4]),
                }
            )

    new_df = (
        pl.DataFrame(records, schema=OKX_MARK_SCHEMA)
        if records
        else empty_frame(OKX_MARK_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "open_ts", OKX_MARK_SCHEMA)
    _log(f"    [{symbol} okx_mark_1h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


def fetch_okx_index_1h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    path = raw_stream_path(cfg.raw_dir, "okx", "index_1h", symbol)
    windows = _missing_windows(
        cfg.start_ms, cfg.end_ms, existing_time_bounds(path, "open_ts"), HOUR_MS
    )
    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} okx_index_1h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    inst = okx_index_id(symbol)
    url = f"{cfg.okx_base_url}/api/v5/market/history-index-candles"
    records: List[Dict[str, object]] = []
    for w_start, w_end in windows:
        raw_rows = _fetch_okx_paginated(
            client,
            url,
            inst,
            w_start,
            w_end,
            cfg.okx_rate_sleep_s,
            {"bar": "1H"},
            progress_label=f"{symbol} okx_index_1h",
        )
        for r in raw_rows:
            if len(r) >= 6 and str(r[5]) != "1":
                continue
            open_ts = int(r[0])
            records.append(
                {
                    "open_ts": open_ts,
                    "close_ts": open_ts + HOUR_MS,
                    "index_open": float(r[1]),
                    "index_high": float(r[2]),
                    "index_low": float(r[3]),
                    "index_close": float(r[4]),
                }
            )

    new_df = (
        pl.DataFrame(records, schema=OKX_INDEX_SCHEMA)
        if records
        else empty_frame(OKX_INDEX_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "open_ts", OKX_INDEX_SCHEMA)
    _log(f"    [{symbol} okx_index_1h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


def fetch_okx_funding_8h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    """Fetch available OKX funding history (~95-100 days rolling retention on OKX V5)."""
    path = raw_stream_path(cfg.raw_dir, "okx", "funding_8h", symbol)
    f_start_ms = cfg.start_ms - EIGHT_HOUR_MS
    f_end_ms = _funding_query_end_ms(cfg.end_ms)
    bounds = existing_time_bounds(path, "funding_ts")
    if bounds is None:
        windows = [(f_start_ms, f_end_ms)]
    else:
        windows = []
        # OKX V5 retains ~95 days (~285+ settlements). If a prior short smoke test
        # cached fewer than 250 rows and f_start_ms is earlier, backfill once.
        existing_n = pl.scan_parquet(path).select(pl.len()).collect().item()
        if existing_n < 250 and f_start_ms + EIGHT_HOUR_MS <= bounds[0]:
            windows.append((f_start_ms, bounds[0] - 1))
        if f_end_ms - HOUR_MS >= bounds[1]:
            windows.append((bounds[1] + 1, f_end_ms))

    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} okx_funding_8h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    inst = okx_swap_id(symbol)
    url = f"{cfg.okx_base_url}/api/v5/public/funding-rate-history"
    records: List[Dict[str, object]] = []
    for w_start, w_end in windows:
        raw_rows = _fetch_okx_paginated(
            client,
            url,
            inst,
            w_start,
            w_end,
            cfg.okx_rate_sleep_s,
            ts_extractor=lambda row: round_to_hour_ms(int(row["fundingTime"])),
        )
        for r in raw_rows:
            fr = float(r["fundingRate"])
            rr_raw = r.get("realizedRate")
            rr = float(rr_raw) if rr_raw not in (None, "") else fr
            records.append(
                {
                    "funding_ts": round_to_hour_ms(int(r["fundingTime"])),
                    "funding_rate": fr,
                    "realized_rate": rr,
                }
            )

    new_df = (
        pl.DataFrame(records, schema=OKX_FUNDING_SCHEMA)
        if records
        else empty_frame(OKX_FUNDING_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "funding_ts", OKX_FUNDING_SCHEMA)
    _log(f"    [{symbol} okx_funding_8h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


# ---------------------------------------------------------------------------
# Binance USDT-M Futures (klines 1h + historical fundingRate 2022-2026)
# ---------------------------------------------------------------------------


def parse_binance_kline_csv(csv_bytes: bytes) -> pl.DataFrame:
    """Parse a Binance Futures 1h kline CSV (handles both headered and headerless files)."""
    first_line = csv_bytes.splitlines()[0].decode("utf-8", errors="ignore").strip()
    has_header = not first_line[:1].isdigit()

    raw = pl.read_csv(
        io.BytesIO(csv_bytes),
        has_header=has_header,
        new_columns=[
            "open_ts",
            "binance_open",
            "binance_high",
            "binance_low",
            "binance_close",
            "binance_volume_base",
            "raw_close_ts",
            "binance_volume_quote",
            "binance_trade_count",
            "binance_taker_buy_base",
            "binance_taker_buy_quote",
            "ignore",
        ],
        infer_schema_length=0,
    )
    return raw.select(
        pl.col("open_ts").cast(pl.Int64),
        (pl.col("open_ts").cast(pl.Int64) + HOUR_MS).alias("close_ts"),
        pl.col("binance_open").cast(pl.Float64),
        pl.col("binance_high").cast(pl.Float64),
        pl.col("binance_low").cast(pl.Float64),
        pl.col("binance_close").cast(pl.Float64),
        pl.col("binance_volume_base").cast(pl.Float64),
        pl.col("binance_volume_quote").cast(pl.Float64),
        pl.col("binance_trade_count").cast(pl.Int64),
        pl.col("binance_taker_buy_base").cast(pl.Float64),
        pl.col("binance_taker_buy_quote").cast(pl.Float64),
    )


def parse_binance_funding_csv(csv_bytes: bytes) -> pl.DataFrame:
    """Parse a Binance Vision fundingRate CSV and snap millisecond jitter to exact UTC hour."""
    lines = csv_bytes.splitlines()
    if not lines:
        return empty_frame(BINANCE_FUNDING_SCHEMA)
    first_line = lines[0].decode("utf-8", errors="ignore").strip()
    has_header = not first_line[:1].isdigit()

    raw = pl.read_csv(
        io.BytesIO(csv_bytes),
        has_header=has_header,
        new_columns=["calc_time", "funding_interval_h", "funding_rate"],
        infer_schema_length=0,
    )
    return raw.select(
        (
            ((pl.col("calc_time").cast(pl.Int64) + (HOUR_MS // 2)) // HOUR_MS)
            * HOUR_MS
        ).alias("funding_ts"),
        pl.col("funding_interval_h").cast(pl.Int32),
        pl.col("funding_rate").cast(pl.Float64),
    )


def _extract_csv_from_zip(
    zip_bytes: bytes,
    parser_fn=parse_binance_kline_csv,
    schema=BINANCE_KLINES_SCHEMA,
) -> pl.DataFrame:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_names:
            return empty_frame(schema)
        return parser_fn(zf.read(csv_names[0]))


def _iter_months(start_ms: int, end_ms: int) -> List[Tuple[int, int]]:
    cur = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    end_dt = datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc)
    months: List[Tuple[int, int]] = []
    while (cur.year, cur.month) <= (end_dt.year, end_dt.month):
        months.append((cur.year, cur.month))
        if cur.month == 12:
            cur = cur.replace(year=cur.year + 1, month=1)
        else:
            cur = cur.replace(month=cur.month + 1)
    return months


def _fetch_binance_rest_tail(
    client: PublicHttpClient,
    cfg: IngestConfig,
    bf_sym: str,
    start_ms: int,
    end_ms: int,
) -> pl.DataFrame:
    url = f"{cfg.binance_fapi_base_url}/fapi/v1/klines"
    records: List[Dict[str, object]] = []
    cursor = start_ms
    while cursor <= end_ms:
        rows = client.get_json(
            url,
            params={
                "symbol": bf_sym,
                "interval": "1h",
                "startTime": str(cursor),
                "endTime": str(end_ms),
                "limit": "1500",
            },
        )
        if not rows:
            break
        for r in rows:
            open_ts = int(r[0])
            if start_ms <= open_ts <= end_ms:
                records.append(
                    {
                        "open_ts": open_ts,
                        "close_ts": open_ts + HOUR_MS,
                        "binance_open": float(r[1]),
                        "binance_high": float(r[2]),
                        "binance_low": float(r[3]),
                        "binance_close": float(r[4]),
                        "binance_volume_base": float(r[5]),
                        "binance_volume_quote": float(r[7]),
                        "binance_trade_count": int(r[8]),
                        "binance_taker_buy_base": float(r[9]),
                        "binance_taker_buy_quote": float(r[10]),
                    }
                )
        last_open = int(rows[-1][0])
        if last_open < cursor:
            break
        cursor = last_open + HOUR_MS
        if cfg.binance_rate_sleep_s > 0:
            time.sleep(cfg.binance_rate_sleep_s)

    return (
        pl.DataFrame(records, schema=BINANCE_KLINES_SCHEMA)
        if records
        else empty_frame(BINANCE_KLINES_SCHEMA)
    )


def fetch_binance_futures_1h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    path = raw_stream_path(cfg.raw_dir, "binance", "klines_1h", symbol)
    bounds = existing_time_bounds(path, "open_ts")
    windows = _missing_windows(cfg.start_ms, cfg.end_ms, bounds, HOUR_MS)
    interior_gaps: List[Tuple[int, int]] = []
    # Detect & heal known interior holes in historical Binance Vision monthly ZIPs (e.g. Feb/Apr 2022) via REST
    if path.exists() and bounds is not None and cfg.binance_rest_fallback:
        existing_ts = pl.read_parquet(path)["open_ts"].unique().sort()
        diffs = existing_ts.diff().drop_nulls()
        if diffs.len() > 0 and bool((diffs > HOUR_MS).any()):
            for idx in range(1, existing_ts.len()):
                prev_t = int(existing_ts[idx - 1])
                curr_t = int(existing_ts[idx])
                if curr_t - prev_t > HOUR_MS:
                    interior_gaps.append((prev_t + HOUR_MS, curr_t - HOUR_MS))
    if not windows and not interior_gaps:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} binance_klines_1h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    bf_sym = binance_futures_symbol(symbol)
    frames: List[pl.DataFrame] = []

    for w_start, w_end in windows:
        w_frames: List[pl.DataFrame] = []
        months = _iter_months(w_start, w_end)
        for m_idx, (year, month) in enumerate(months, start=1):
            monthly_url = (
                f"{cfg.binance_vision_base_url}/data/futures/um/monthly/klines/"
                f"{bf_sym}/1h/{bf_sym}-1h-{year:04d}-{month:02d}.zip"
            )
            try:
                df_m = _extract_csv_from_zip(client.get_bytes(monthly_url))
                if not df_m.is_empty():
                    w_frames.append(df_m)
                if m_idx % 18 == 0:
                    _log(f"    [{symbol} binance_klines_1h] {year:04d}-{month:02d} ({m_idx}/{len(months)} months)")
                if cfg.binance_rate_sleep_s > 0:
                    time.sleep(cfg.binance_rate_sleep_s)
                continue
            except HttpNotFoundError:
                pass

            # Only try daily ZIPs for the final month of the window (avoids 30x404 pre-listing)
            if (year, month) != months[-1]:
                continue

            month_start = datetime(year, month, 1, tzinfo=timezone.utc)
            next_month = (
                datetime(year + 1, 1, 1, tzinfo=timezone.utc)
                if month == 12
                else datetime(year, month + 1, 1, tzinfo=timezone.utc)
            )
            day = max(
                month_start,
                datetime.fromtimestamp(w_start / 1000, tz=timezone.utc).replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
            )
            end_day = min(
                next_month - timedelta(days=1),
                datetime.fromtimestamp(w_end / 1000, tz=timezone.utc).replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
            )
            while day <= end_day:
                daily_url = (
                    f"{cfg.binance_vision_base_url}/data/futures/um/daily/klines/"
                    f"{bf_sym}/1h/{bf_sym}-1h-{day:%Y-%m-%d}.zip"
                )
                try:
                    df_d = _extract_csv_from_zip(client.get_bytes(daily_url))
                    if not df_d.is_empty():
                        w_frames.append(df_d)
                except HttpNotFoundError:
                    pass
                day += timedelta(days=1)

        if cfg.binance_rest_fallback:
            max_archived = (
                int(pl.concat(w_frames)["open_ts"].max())
                if w_frames
                else w_start - HOUR_MS
            )
            tail_start = max(w_start, max_archived + HOUR_MS)
            if tail_start + HOUR_MS <= w_end:
                tail_df = _fetch_binance_rest_tail(
                    client, cfg, bf_sym, tail_start, w_end
                )
                if not tail_df.is_empty():
                    w_frames.append(tail_df)

        frames.extend(w_frames)

    for g_start, g_end in interior_gaps:
        gap_df = _fetch_binance_rest_tail(client, cfg, bf_sym, g_start, g_end)
        if not gap_df.is_empty():
            frames.append(gap_df)

    new_df = (
        pl.concat(frames, how="vertical").filter(
            (pl.col("open_ts") >= cfg.start_ms) & (pl.col("open_ts") <= cfg.end_ms)
        )
        if frames
        else empty_frame(BINANCE_KLINES_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "open_ts", BINANCE_KLINES_SCHEMA)
    _log(f"    [{symbol} binance_klines_1h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


def _fetch_binance_funding_rest_tail(
    client: PublicHttpClient,
    cfg: IngestConfig,
    bf_sym: str,
    start_ms: int,
    end_ms: int,
) -> pl.DataFrame:
    url = f"{cfg.binance_fapi_base_url}/fapi/v1/fundingRate"
    records: List[Dict[str, object]] = []
    cursor = start_ms
    while cursor <= end_ms:
        rows = client.get_json(
            url,
            params={
                "symbol": bf_sym,
                "startTime": str(cursor),
                "endTime": str(end_ms),
                "limit": "1000",
            },
        )
        if not rows:
            break
        prev_ts: Optional[int] = None
        for r in rows:
            ts = round_to_hour_ms(int(r["fundingTime"]))
            interval_h = (
                int((ts - prev_ts) // HOUR_MS)
                if prev_ts is not None and ts > prev_ts
                else 8
            )
            prev_ts = ts
            if start_ms <= ts <= end_ms:
                records.append(
                    {
                        "funding_ts": ts,
                        "funding_interval_h": interval_h,
                        "funding_rate": float(r["fundingRate"]),
                    }
                )
        last_raw = round_to_hour_ms(int(rows[-1]["fundingTime"]))
        if last_raw < cursor:
            break
        cursor = last_raw + HOUR_MS
        if cfg.binance_rate_sleep_s > 0:
            time.sleep(cfg.binance_rate_sleep_s)

    return (
        pl.DataFrame(records, schema=BINANCE_FUNDING_SCHEMA)
        if records
        else empty_frame(BINANCE_FUNDING_SCHEMA)
    )


def fetch_binance_funding(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    """Fetch 2022-2026 Binance Vision monthly fundingRate archives + REST tail."""
    path = raw_stream_path(cfg.raw_dir, "binance", "funding", symbol)
    f_start_ms = cfg.start_ms - EIGHT_HOUR_MS
    f_end_ms = _funding_query_end_ms(cfg.end_ms)
    windows = _missing_windows(
        f_start_ms,
        f_end_ms,
        existing_time_bounds(path, "funding_ts"),
        EIGHT_HOUR_MS,
    )
    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} binance_funding] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    bf_sym = binance_futures_symbol(symbol)
    frames: List[pl.DataFrame] = []

    for w_start, w_end in windows:
        w_frames: List[pl.DataFrame] = []
        for year, month in _iter_months(w_start, w_end):
            monthly_url = (
                f"{cfg.binance_vision_base_url}/data/futures/um/monthly/fundingRate/"
                f"{bf_sym}/{bf_sym}-fundingRate-{year:04d}-{month:02d}.zip"
            )
            try:
                df_m = _extract_csv_from_zip(
                    client.get_bytes(monthly_url),
                    parser_fn=parse_binance_funding_csv,
                    schema=BINANCE_FUNDING_SCHEMA,
                )
                if not df_m.is_empty():
                    w_frames.append(df_m)
                if cfg.binance_rate_sleep_s > 0:
                    time.sleep(cfg.binance_rate_sleep_s)
            except HttpNotFoundError:
                pass

        if cfg.binance_rest_fallback:
            max_archived = (
                int(pl.concat(w_frames)["funding_ts"].max())
                if w_frames
                else w_start - HOUR_MS
            )
            tail_start = max(w_start, max_archived + HOUR_MS)
            if tail_start <= w_end:
                tail_df = _fetch_binance_funding_rest_tail(
                    client, cfg, bf_sym, tail_start, w_end
                )
                if not tail_df.is_empty():
                    w_frames.append(tail_df)

        frames.extend(w_frames)

    new_df = (
        pl.concat(frames, how="vertical").filter(
            (pl.col("funding_ts") >= f_start_ms) & (pl.col("funding_ts") <= f_end_ms)
        )
        if frames
        else empty_frame(BINANCE_FUNDING_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "funding_ts", BINANCE_FUNDING_SCHEMA)
    _log(f"    [{symbol} binance_funding] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


# ---------------------------------------------------------------------------
# Coinbase Spot (1h candles for BTC-USD, ETH-USD, SOL-USD)
# ---------------------------------------------------------------------------


def fetch_coinbase_spot_1h(
    client: PublicHttpClient, cfg: IngestConfig, symbol: str
) -> pl.DataFrame:
    if symbol.upper() not in {s.upper() for s in cfg.coinbase_symbols}:
        return empty_frame(COINBASE_SPOT_SCHEMA)

    path = raw_stream_path(cfg.raw_dir, "coinbase", "spot_1h", symbol)
    bounds = existing_time_bounds(path, "open_ts")
    windows = _missing_windows(cfg.start_ms, cfg.end_ms, bounds, HOUR_MS)
    if path.exists() and bounds is not None:
        existing_ts = pl.read_parquet(path)["open_ts"].unique().sort()
        diffs = existing_ts.diff().drop_nulls()
        if diffs.len() > 0 and bool((diffs > HOUR_MS).any()):
            for idx in range(1, existing_ts.len()):
                prev_t = int(existing_ts[idx - 1])
                curr_t = int(existing_ts[idx])
                if curr_t - prev_t > HOUR_MS:
                    windows.append((prev_t + HOUR_MS, curr_t - HOUR_MS))
    if not windows:
        df = pl.read_parquet(path)
        _log(f"    [{symbol} coinbase_spot_1h] cached ({df.height:,} rows)")
        return df

    t0 = time.monotonic()
    product = coinbase_spot_id(symbol)
    url = f"{cfg.coinbase_base_url}/products/{product}/candles"
    chunk_ms = 290 * HOUR_MS
    records: List[Dict[str, object]] = []
    chunks = 0

    for w_start, w_end in windows:
        aligned_start = (w_start // HOUR_MS) * HOUR_MS
        aligned_end = (w_end // HOUR_MS) * HOUR_MS
        cursor = aligned_start
        while cursor <= aligned_end:
            chunk_end = min(aligned_end, cursor + chunk_ms)
            start_iso = datetime.fromtimestamp(cursor / 1000, tz=timezone.utc).isoformat()
            end_iso = datetime.fromtimestamp(chunk_end / 1000, tz=timezone.utc).isoformat()
            try:
                rows = client.get_json(
                    url,
                    params={
                        "granularity": "3600",
                        "start": start_iso,
                        "end": end_iso,
                    },
                )
            except HttpNotFoundError:
                break

            if isinstance(rows, list):
                for r in rows:
                    open_ts = int(r[0]) * 1000
                    if aligned_start <= open_ts <= aligned_end:
                        records.append(
                            {
                                "open_ts": open_ts,
                                "close_ts": open_ts + HOUR_MS,
                                "cb_low": float(r[1]),
                                "cb_high": float(r[2]),
                                "cb_open": float(r[3]),
                                "cb_close": float(r[4]),
                                "cb_volume_base": float(r[5]),
                            }
                        )
            chunks += 1
            if chunks % 25 == 0:
                _log(f"    [{symbol} coinbase_spot_1h] -> {_fmt_day(chunk_end)} ({len(records):,} rows)")
            if chunk_end >= aligned_end:
                break
            cursor = chunk_end
            if cfg.coinbase_rate_sleep_s > 0:
                time.sleep(cfg.coinbase_rate_sleep_s)

    new_df = (
        pl.DataFrame(records, schema=COINBASE_SPOT_SCHEMA)
        if records
        else empty_frame(COINBASE_SPOT_SCHEMA)
    )
    merged = merge_and_write_parquet(new_df, path, "open_ts", COINBASE_SPOT_SCHEMA)
    _log(f"    [{symbol} coinbase_spot_1h] done {merged.height:,} rows ({time.monotonic() - t0:.1f}s)")
    return merged


# ---------------------------------------------------------------------------
# Concurrent Orchestrator
# ---------------------------------------------------------------------------


def _run_stream_with_own_client(
    cfg: IngestConfig,
    fn: Callable[[PublicHttpClient, IngestConfig, str], pl.DataFrame],
    symbol: str,
) -> int:
    with PublicHttpClient(
        timeout_s=cfg.request_timeout_s, max_retries=cfg.max_retries
    ) as client:
        return fn(client, cfg, symbol).height


def ingest_symbol(
    client: Optional[PublicHttpClient],
    cfg: IngestConfig,
    symbol: str,
    include_binance: bool = True,
    include_coinbase: bool = True,
    parallel: bool = True,
) -> Dict[str, int]:
    """Fetch all configured raw streams for a single symbol (concurrently by default)."""
    tasks: List[Tuple[str, Callable[[PublicHttpClient, IngestConfig, str], pl.DataFrame]]] = [
        ("okx_ohlcv_1h", fetch_okx_ohlcv_1h),
        ("okx_mark_1h", fetch_okx_mark_1h),
        ("okx_index_1h", fetch_okx_index_1h),
        ("okx_funding_8h", fetch_okx_funding_8h),
    ]
    if include_binance:
        tasks.append(("binance_klines_1h", fetch_binance_futures_1h))
        tasks.append(("binance_funding", fetch_binance_funding))
    if include_coinbase and symbol.upper() in {s.upper() for s in cfg.coinbase_symbols}:
        tasks.append(("coinbase_spot_1h", fetch_coinbase_spot_1h))

    counts: Dict[str, int] = {}
    if not parallel and client is not None:
        for name, fn in tasks:
            counts[name] = fn(client, cfg, symbol).height
        return counts

    with ThreadPoolExecutor(max_workers=len(tasks)) as pool:
        future_map = {
            pool.submit(_run_stream_with_own_client, cfg, fn, symbol): name
            for name, fn in tasks
        }
        for fut in as_completed(future_map):
            name = future_map[fut]
            counts[name] = fut.result()

    return counts


def ingest_universe(
    cfg: IngestConfig,
    include_binance: bool = True,
    include_coinbase: bool = True,
) -> Dict[str, Dict[str, int]]:
    """Fetch all configured streams across the full symbol universe."""
    summary: Dict[str, Dict[str, int]] = {}
    t_all = time.monotonic()
    for idx, sym in enumerate(cfg.symbols, start=1):
        t_sym = time.monotonic()
        _log(f"[{idx}/{len(cfg.symbols)}] Ingesting {sym}...")
        counts = ingest_symbol(
            None,
            cfg,
            sym,
            include_binance=include_binance,
            include_coinbase=include_coinbase,
            parallel=True,
        )
        summary[sym] = counts
        parts = ", ".join(f"{k}={v:,}" for k, v in sorted(counts.items()))
        _log(f"  -> {sym} done in {time.monotonic() - t_sym:.1f}s ({parts})")

    _log(f"Universe ingest complete in {(time.monotonic() - t_all) / 60:.1f} min.")
    return summary
