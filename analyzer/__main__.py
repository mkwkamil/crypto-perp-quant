"""Command line entry: ``python -m analyzer <command>``.

Commands:
    coverage  per-stream inventory of ./data (days, files, size, first/last, outages)
    bars      unified multi-venue bars (OHLCV, delta, Global CVD, liquidations, OI, funding, news)
    venues    per-venue summary for a range: volume share, net delta, liquidations, OI, funding, leadership
    news      deduplicated headlines for an asset
    cache     warm | info | clear the 1-second base cache
"""

import argparse
import logging
import sys
import time
from pathlib import Path

import polars as pl

from .cache import BASE_KINDS
from .catalog import NoDataError
from .config import VENUES, fmt_ms
from .loader import BAR_SECTIONS, MarketDataLoader


def _print(frame: pl.DataFrame, rows: int) -> None:
    with pl.Config(tbl_rows=rows, tbl_cols=-1, tbl_width_chars=240, fmt_str_lengths=80, float_precision=4):
        print(frame)


def _write(frame: pl.DataFrame, out: str) -> None:
    path = Path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.suffix == ".csv":
        frame.write_csv(path)
    else:
        frame.write_parquet(path, compression="zstd")
    print(f"Saved {frame.height} rows x {frame.width} cols -> {path}")


def cmd_coverage(loader: MarketDataLoader, args) -> None:
    _print(loader.coverage(), 50)
    print(f"Base cache: {loader.cache.size_bytes() / 1e6:.1f} MB in {loader.cache.root}")


def cmd_bars(loader: MarketDataLoader, args) -> None:
    tr = loader.resolve_range(args.start, args.end, args.interval)
    started = time.perf_counter()
    frame = loader.bars(args.inst, args.interval, tr, venues=args.venues, sections=args.sections)
    elapsed = (time.perf_counter() - started) * 1000
    print(f"{args.inst} {args.interval} {tr}  ->  {frame.height} bars x {frame.width} cols in {elapsed:.0f} ms")
    if args.out:
        _write(frame, args.out)
    columns = [c for c in args.columns.split(",") if c in frame.columns] if args.columns else frame.columns
    _print(frame.select(columns).tail(args.tail), args.tail)


def cmd_venues(loader: MarketDataLoader, args) -> None:
    tr = loader.resolve_range(args.start, args.end, args.interval)
    m = loader.market(args.inst, args.venues)
    bars = loader.bars(m, args.interval, tr)
    rows = []
    total_volume = bars["volume_usd"].sum() or 1.0
    led = bars["leader"].drop_nulls()
    for v in m.venues:
        rows.append(
            {
                "venue": v,
                "symbol": m.symbol(v),
                "volume_musd": bars[f"volume_usd_{v}"].sum() / 1e6,
                "volume_share": bars[f"volume_usd_{v}"].sum() / total_volume,
                "net_delta_musd": bars[f"delta_usd_{v}"].sum() / 1e6,
                "trades": bars[f"trades_{v}"].sum(),
                "led_bars_share": (led == v).sum() / max(led.len(), 1),
                "liq_long_musd": bars[f"liq_long_usd_{v}"].sum() / 1e6,
                "liq_short_musd": bars[f"liq_short_usd_{v}"].sum() / 1e6,
                "oi_last_busd": (bars[f"oi_usd_{v}"].drop_nulls().tail(1).sum() or 0) / 1e9,
                "oi_change_musd": (bars[f"oi_delta_usd_{v}"].sum() or 0) / 1e6,
                "funding_last_bps": (bars[f"funding_rate_{v}"].drop_nulls().tail(1).sum() or 0) * 1e4,
                "premium_avg_bps": bars[f"premium_bps_{v}"].mean(),
            }
        )
    print(f"{m.okx_inst} ({', '.join(m.venues)})  {tr}  bars={bars.height} x {args.interval}")
    _print(pl.DataFrame(rows), 10)
    print(
        f"Global: volume {total_volume / 1e6:,.1f}M USD | net delta {bars['delta_usd'].sum() / 1e6:+,.2f}M | "
        f"liquidations long {bars['liq_long_usd'].sum() / 1e6:,.2f}M / short {bars['liq_short_usd'].sum() / 1e6:,.2f}M | "
        f"OI change {(bars['oi_delta_usd'].sum() or 0) / 1e6:+,.1f}M"
    )


def cmd_news(loader: MarketDataLoader, args) -> None:
    tr = loader.resolve_range(args.start, args.end)
    frame = loader.news(tr, asset=args.asset, include_backfill=not args.live_only)
    if args.impact:
        frame = frame.filter(pl.col("impact") == args.impact.upper())
    frame = frame.with_columns(pl.col("ts").cast(pl.Datetime("ms")).dt.replace_time_zone("UTC").alias("time"))
    print(f"{frame.height} headlines {tr}")
    _print(frame.select("time", "source", "impact", "sentiment", "scope", "backfilled", "title").tail(args.tail), args.tail)


def cmd_cache(loader: MarketDataLoader, args) -> None:
    if args.action == "clear":
        print(f"Removed {loader.cache.clear()} cache files from {loader.cache.root.parent}")
        return
    if args.action == "warm":
        started = time.perf_counter()
        built = loader.cache.warm(args.kinds)
        print(f"{len(built)} partitions ready in {time.perf_counter() - started:.1f}s")
    print(f"Base cache: {loader.cache.size_bytes() / 1e6:.1f} MB in {loader.cache.root}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m analyzer", description="Quant analysis over the collector dataset.")
    parser.add_argument("--data-dir", default=None, help="Dataset root (default ./data or $OKX_DATA_DIR)")
    parser.add_argument("--no-cache", action="store_true", help="Compute bars straight from raw files")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("coverage", help="Per-stream inventory")

    def ranged(p, interval_default):
        p.add_argument("--inst", default="BTC", help="BTC | BTC-USDT-SWAP | BTC-USDC (spot, OKX only)")
        p.add_argument("--interval", default=interval_default, help="Bar size, e.g. 1m 5m 15m 1h")
        p.add_argument("--start", default="24h", help="all | lookback like 6h | ISO | epoch ms")
        p.add_argument("--end", default=None, help="Default: newest data")
        p.add_argument("--venues", nargs="+", choices=VENUES, default=None)

    bars = sub.add_parser("bars", help="Unified multi-venue bars")
    ranged(bars, "5m")
    bars.add_argument("--sections", nargs="+", choices=BAR_SECTIONS, default=list(BAR_SECTIONS))
    bars.add_argument("--columns", default="time,open,high,low,close,closed,data_ok,volume_usd,delta_usd,cvd_usd,leader,liq_long_usd,liq_short_usd,oi_usd,funding_rate,news_count")
    bars.add_argument("--tail", type=int, default=20)
    bars.add_argument("--out", default=None, help="Write full frame to .parquet or .csv")

    venues = sub.add_parser("venues", help="Per-venue summary")
    ranged(venues, "1m")

    news = sub.add_parser("news", help="Headlines for an asset")
    news.add_argument("--asset", default="BTC")
    news.add_argument("--start", default="24h")
    news.add_argument("--end", default=None)
    news.add_argument("--impact", default=None, choices=["HIGH", "MEDIUM", "LOW", "high", "medium", "low"])
    news.add_argument("--live-only", action="store_true", help="Drop items first seen >1h after publication")
    news.add_argument("--tail", type=int, default=25)

    cache = sub.add_parser("cache", help="Manage the 1-second base cache")
    cache.add_argument("action", choices=["warm", "info", "clear"])
    cache.add_argument("--kinds", nargs="+", choices=list(BASE_KINDS), default=None)
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    kwargs = {"use_cache": not args.no_cache}
    if args.data_dir:
        kwargs["data_dir"] = args.data_dir
    loader = MarketDataLoader(**kwargs)
    handlers = {"coverage": cmd_coverage, "bars": cmd_bars, "venues": cmd_venues, "news": cmd_news, "cache": cmd_cache}
    try:
        handlers[args.command](loader, args)
    except NoDataError as exc:
        print(f"No data: {exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
