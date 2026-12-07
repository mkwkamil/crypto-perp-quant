"""CLI entry point for v2.0 historical ingestion, normalization (1h/4h/1d), and QA.

Examples:
    python -m perpquant.ingest run --symbols BTC,ETH,SOL --days 30 --end 2026-12-06T23:59:59Z
    python -m perpquant.ingest overlap --symbols BTC,ETH,SOL
    python -m perpquant.ingest normalize
    python -m perpquant.ingest quality
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional, Tuple

import polars as pl

from .config import (
    DAY_MS,
    DEFAULT_END_ISO,
    DEFAULT_PROCESSED_DIR,
    DEFAULT_RAW_DIR,
    DEFAULT_START_ISO,
    FOUR_HOUR_MS,
    HOUR_MS,
    UNIVERSE_SYMBOLS,
    IngestConfig,
    parse_utc_ms,
)
from .fetchers import ingest_universe
from .normalize import normalize_and_save
from .quality import (
    audit_funding_overlap,
    build_quality_report,
    format_funding_overlap_report,
    format_quality_report,
)


def _parse_symbols(raw: Optional[str]) -> Tuple[str, ...]:
    if not raw:
        return UNIVERSE_SYMBOLS
    return tuple(s.strip().upper() for s in raw.split(",") if s.strip())


def _resolve_time_bounds(
    start_arg: Optional[str], end_arg: Optional[str], days_arg: Optional[int]
) -> Tuple[int, int]:
    end_ms = parse_utc_ms(end_arg) if end_arg else parse_utc_ms(DEFAULT_END_ISO)
    if days_arg is not None:
        # Floor end to next UTC hour minus N*24h so --days 30 produces exact 720 hourly bars
        end_ceil_hour = ((end_ms // HOUR_MS) + 1) * HOUR_MS
        start_ms = end_ceil_hour - days_arg * DAY_MS
    else:
        start_ms = parse_utc_ms(start_arg) if start_arg else parse_utc_ms(DEFAULT_START_ISO)
    return start_ms, end_ms


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m perpquant.ingest",
        description="v2.0 historical data ingestion, normalization (1h/4h/1d), and QA.",
    )
    parser.add_argument(
        "command",
        choices=["fetch", "normalize", "quality", "overlap", "run"],
        help="Pipeline stage to execute ('run' executes fetch -> normalize -> quality -> overlap).",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated symbols (default: full 28-asset OKX universe).",
    )
    parser.add_argument(
        "--start",
        type=str,
        default=None,
        help=f"UTC start ISO date/timestamp (default: {DEFAULT_START_ISO}).",
    )
    parser.add_argument(
        "--end",
        type=str,
        default=None,
        help=f"UTC end ISO date/timestamp (default: {DEFAULT_END_ISO}).",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Alternative to --start: exact N UTC days ending at --end.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help=f"Raw Parquet directory (default: {DEFAULT_RAW_DIR}).",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=DEFAULT_PROCESSED_DIR,
        help=f"Processed panel directory (default: {DEFAULT_PROCESSED_DIR}).",
    )
    parser.add_argument(
        "--skip-binance",
        action="store_true",
        help="Skip Binance Futures klines & funding archive ingestion.",
    )
    parser.add_argument(
        "--skip-coinbase",
        action="store_true",
        help="Skip Coinbase Spot candles ingestion.",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    start_ms, end_ms = _resolve_time_bounds(args.start, args.end, args.days)
    cfg = IngestConfig(
        symbols=_parse_symbols(args.symbols),
        start_ms=start_ms,
        end_ms=end_ms,
        raw_dir=args.raw_dir,
        processed_dir=args.processed_dir,
    )

    if args.command in ("fetch", "run"):
        ingest_universe(
            cfg,
            include_binance=not args.skip_binance,
            include_coinbase=not args.skip_coinbase,
        )

    panel_1h: Optional[pl.DataFrame] = None
    panel_4h: Optional[pl.DataFrame] = None
    panel_1d: Optional[pl.DataFrame] = None

    if args.command in ("normalize", "run"):
        panel_1h, panel_4h, panel_1d = normalize_and_save(cfg)
        print(
            f"Saved processed panels to {cfg.processed_dir}: "
            f"panel_1h={panel_1h.height} rows, panel_4h={panel_4h.height} rows, "
            f"panel_1d={panel_1d.height} rows"
        )

    if args.command in ("quality", "run"):
        if panel_1h is None:
            p1 = cfg.processed_dir / "panel_1h.parquet"
            panel_1h = pl.read_parquet(p1) if p1.exists() else pl.DataFrame()
        if panel_4h is None:
            p4 = cfg.processed_dir / "panel_4h.parquet"
            panel_4h = pl.read_parquet(p4) if p4.exists() else pl.DataFrame()
        if panel_1d is None:
            pd_path = cfg.processed_dir / "panel_1d.parquet"
            panel_1d = pl.read_parquet(pd_path) if pd_path.exists() else pl.DataFrame()

        print()
        print(format_quality_report(build_quality_report(panel_1h, HOUR_MS), "Panel 1h Quality"))
        print()
        print(format_quality_report(build_quality_report(panel_4h, FOUR_HOUR_MS), "Panel 4h Quality"))
        print()
        print(format_quality_report(build_quality_report(panel_1d, DAY_MS), "Panel 1d Quality"))

    if args.command in ("overlap", "run"):
        print()
        overlap_df = audit_funding_overlap(cfg.raw_dir, cfg.symbols)
        print(format_funding_overlap_report(overlap_df))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
