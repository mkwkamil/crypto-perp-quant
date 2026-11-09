"""Command line entry point: ``python -m analyzer {coverage|frame|news|depth} ...``."""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path
from typing import Optional

import polars as pl

from analyzer.config import DATA_DIR, fmt_ms
from analyzer.liquidity_depth import DepthConfig, LiquidityDepthEngine
from analyzer.loader import MarketDataLoader
from analyzer.news_impact import EventStudyConfig, NewsImpactAnalyzer

TABLE = dict(tbl_rows=40, tbl_cols=-1, tbl_width_chars=220, fmt_str_lengths=70, float_precision=3)


def _export(df: pl.DataFrame, out: Optional[Path]) -> None:
    if out is None or df.is_empty():
        return
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.suffix == ".csv":
        df.with_columns(pl.col(pl.List(pl.String)).list.join(",")).write_csv(out)
    else:
        df.write_parquet(out, compression="zstd")
    print(f"saved {df.height} rows -> {out}")


def _range(loader: MarketDataLoader, args: argparse.Namespace, default: str):
    tr = loader.resolve_range(args.start, args.end, default)
    print(f"range: {fmt_ms(tr.start_ms)} -> {fmt_ms(tr.end_ms)}")
    return tr


def cmd_coverage(loader: MarketDataLoader, args: argparse.Namespace) -> None:
    for stream in args.streams:
        seg = loader.coverage(stream, args.gap)
        with pl.Config(**TABLE):
            print(f"\n=== {stream} (segments split on gaps > {args.gap}) ===")
            if "instId" in seg.columns:
                print(
                    seg.group_by("instId")
                    .agg(pl.len().alias("segments"), pl.col("hours").sum().alias("covered_h"), pl.col("start").min(), pl.col("end").max())
                    .sort("instId")
                )
            else:
                print(seg)


def cmd_frame(loader: MarketDataLoader, args: argparse.Namespace) -> None:
    tr = _range(loader, args, "24h")
    t0 = time.perf_counter()
    frame = loader.market_frame(args.inst, args.interval, tr)
    print(f"{frame.height} bars x {frame.width} cols in {time.perf_counter() - t0:.2f}s")
    with pl.Config(**TABLE):
        print(
            frame.select(
                "time", "open", "high", "low", "close", "volume", "delta", "cvd", "spread_bps",
                "imb10", "liq_long_usd", "liq_short_usd", "funding_rate", "news_count",
            ).tail(args.rows)
        )
    _export(frame, args.out)


def cmd_news(loader: MarketDataLoader, args: argparse.Namespace) -> None:
    tr = loader.resolve_range(args.start, args.end, "3650d") if (args.start or args.end) else None
    cfg = EventStudyConfig(
        horizons=tuple(args.horizons),
        anchor=args.anchor,
        early_horizon=args.early,
        late_horizon=args.late,
        min_events=args.min_events,
        impacts=tuple(args.impact) if args.impact else None,
        sentiments=tuple(args.sentiment) if args.sentiment else None,
    )
    t0 = time.perf_counter()
    result = NewsImpactAnalyzer(loader, cfg).run(args.inst, tr)
    print(result.to_text())
    print(f"\ncomputed in {time.perf_counter() - t0:.2f}s")
    if result.skipped.height:
        print(f"skipped {result.skipped.height} (news x instrument) pairs without market data at t0")
    if args.out:
        _export(result.events, args.out.with_name(args.out.stem + "_events" + args.out.suffix))
        _export(result.reactions, args.out.with_name(args.out.stem + "_reactions" + args.out.suffix))
        _export(result.summary, args.out.with_name(args.out.stem + "_summary" + args.out.suffix))
        _export(result.car, args.out.with_name(args.out.stem + "_car" + args.out.suffix))


def cmd_depth(loader: MarketDataLoader, args: argparse.Namespace) -> None:
    tr = _range(loader, args, "6h")
    cfg = DepthConfig(
        sample=args.sample,
        wall_quantile=args.wall_quantile,
        wall_multiple=args.wall_multiple,
        min_wall_usd=args.min_usd,
        min_lifetime=args.min_life,
    )
    engine = LiquidityDepthEngine(loader, cfg)
    t0 = time.perf_counter()
    walls = engine.walls(args.inst, tr)
    profile = engine.depth_profile(args.inst, tr, args.interval)
    print(f"{walls.height} walls detected in {time.perf_counter() - t0:.2f}s")
    with pl.Config(**TABLE):
        if profile.height:
            span = profile.select(pl.col("bid_span_bps").median(), pl.col("ask_span_bps").median()).row(0)
            print(f"visible book span (median): bid {span[0]:.2f} bps | ask {span[1]:.2f} bps")
        print("\nWALL OUTCOMES")
        print(engine.wall_summary(walls))
        print("\nLARGEST WALLS")
        print(
            walls.sort("peak_usd", descending=True)
            .select(
                "time", "side", "price", "outcome", "lifetime_ms", "peak_usd", "fill_ratio",
                "pull_ratio", "start_level", "min_level", "post_move_bps",
            )
            .head(args.rows)
        )
    _export(walls, args.out)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m analyzer", description="OKX microstructure research toolkit")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    def time_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--start", help="ISO UTC time, epoch ms or lookback like 6h / 2d (anchored at newest data)")
        p.add_argument("--end", help="ISO UTC time, epoch ms or 'now'")
        p.add_argument("--out", type=Path, help="export to .parquet or .csv")
        p.add_argument("--rows", type=int, default=20)

    p = sub.add_parser("coverage", help="continuous data segments per stream and instrument")
    p.add_argument("--streams", nargs="+", default=["orderbook", "trades", "liquidations", "funding"])
    p.add_argument("--gap", default="120s")

    p = sub.add_parser("frame", help="multi-stream bar panel (OHLCV + book + CVD + liquidations + funding + news)")
    p.add_argument("--inst", default="BTC-USDT-SWAP")
    p.add_argument("--interval", default="5m")
    time_args(p)

    p = sub.add_parser("news", help="news event study")
    p.add_argument("--inst", nargs="+", default=["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"])
    p.add_argument("--anchor", choices=["pub", "seen"], default="pub")
    p.add_argument("--horizons", nargs="+", default=["5m", "15m", "1h", "4h"])
    p.add_argument("--early", default="15m")
    p.add_argument("--late", default="4h")
    p.add_argument("--impact", nargs="*", choices=["HIGH", "MEDIUM"])
    p.add_argument("--sentiment", nargs="*", choices=["BULLISH", "BEARISH", "NEUTRAL"])
    p.add_argument("--min-events", type=int, default=8)
    time_args(p)

    p = sub.add_parser("depth", help="liquidity walls: absorption / breaks / spoofing")
    p.add_argument("--inst", default="BTC-USDT-SWAP")
    p.add_argument("--interval", default="5m")
    p.add_argument("--sample", default="1s")
    p.add_argument("--wall-quantile", type=float, default=0.995)
    p.add_argument("--wall-multiple", type=float, default=4.0)
    p.add_argument("--min-usd", type=float, default=100_000.0)
    p.add_argument("--min-life", default="10s")
    time_args(p)
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    loader = MarketDataLoader(args.data_dir)
    handlers = {"coverage": cmd_coverage, "frame": cmd_frame, "news": cmd_news, "depth": cmd_depth}
    handlers[args.command](loader, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
