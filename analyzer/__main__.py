"""Command line entry: ``python -m analyzer <command>``.

Commands:
    coverage  per-stream inventory of ./data (days, files, size, first/last, outages)
    bars      unified multi-venue bars (OHLCV, delta, Global CVD, liquidations, OI, funding, news)
    venues    per-venue summary for a range: volume share, net delta, liquidations, OI, funding, leadership
    news      deduplicated headlines for an asset
    walls     L2 liquidity walls (>= 1.5M USD) with fate: ABSORBED / BROKEN / FADED_AT_TOUCH / SPOOFED ...
    events    HIGH/MEDIUM bullish/bearish news mapped to bars with drift, flow and reaction
    divergences  price vs Global CVD divergences (HH price / LH CVD and mirror) with forward returns
    cache     warm | info | clear the per-day caches
"""

import argparse
import logging
import sys
import time
from pathlib import Path

import polars as pl

from .cache import BASE_KINDS
from .catalog import NoDataError
from .config import VENUES
from .features import DivergenceConfig, FeatureEngine, NewsConfig, WallConfig, walls_to_time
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


def cmd_walls(loader: MarketDataLoader, args) -> None:
    engine = FeatureEngine(loader)
    tr = loader.resolve_range(args.start, args.end)
    started = time.perf_counter()
    walls = engine.walls(args.inst, tr, WallConfig(min_usd=args.min_usd))
    print(f"{args.inst} walls >= {args.min_usd / 1e6:.2f}M USD  {tr}  ->  {walls.height} in {(time.perf_counter() - started) * 1000:.0f} ms")
    _print(engine.wall_summary(walls), 20)
    shown = walls if args.all else walls.filter(pl.col("status") != "CANCELLED")
    if args.out:
        _write(walls, args.out)
    columns = [
        "side", "px", "status", "start_time", "duration_s", "end_uncertainty_s", "peak_usd", "sources",
        "min_distance_bps", "executed_usd", "fill_ratio", "reaction_1m_bps", "reaction_5m_bps",
    ]
    _print(walls_to_time(shown).select(columns).tail(args.tail), args.tail)


def cmd_events(loader: MarketDataLoader, args) -> None:
    engine = FeatureEngine(loader)
    tr = loader.resolve_range(args.start, args.end)
    config = NewsConfig(
        impacts=tuple(i.upper() for i in args.impacts),
        sentiments=None if args.all_sentiments else ("BULLISH", "BEARISH"),
        anchor=args.anchor,
        include_backfill=args.include_backfill,
    )
    events = engine.news_events(args.inst, tr, args.interval, config)
    print(f"{events.height} news events for {args.inst} ({args.anchor} anchor)  {tr}")
    if args.out:
        _write(events, args.out)
    if events.height:
        _print(events.group_by("reaction").agg(pl.len().alias("events"), pl.col("aligned_15m_bps").mean().alias("avg_aligned_15m_bps")).sort("events", descending=True), 10)
    columns = ["bar_time", "source", "impact", "sentiment", "data_ok", "drift_5m_bps", "drift_15m_bps", "drift_1h_bps", "cvd_15m_usd", "reaction", "title"]
    _print(events.select(columns).tail(args.tail), args.tail)


def cmd_divergences(loader: MarketDataLoader, args) -> None:
    engine = FeatureEngine(loader)
    tr = loader.resolve_range(args.start, args.end, args.interval)
    config = DivergenceConfig(pivot_bars=args.pivot_bars)
    found = engine.cvd_divergences(args.inst, args.interval, tr, config, venues=args.venues)
    print(f"{found.height} CVD divergences for {args.inst} {args.interval}  {tr}")
    _print(engine.divergence_summary(found, config), 5)
    if args.out:
        _write(found, args.out)
    columns = [
        "kind", "time_1", "time_2", "confirm_time", "price_change_bps", "cvd_change_usd", "cvd_change_share",
        "swing_atr", "venues_diverging", "fwd_3_aligned_bps", "fwd_12_aligned_bps",
    ]
    _print(found.select(columns).tail(args.tail), args.tail)


def cmd_cache(loader: MarketDataLoader, args) -> None:
    if args.action == "clear":
        print(f"Removed {loader.cache.clear()} cache files from {loader.cache.root.parent}")
        return
    if args.action == "warm":
        started = time.perf_counter()
        built = loader.cache.warm(args.kinds)
        print(f"{len(built)} partitions ready in {time.perf_counter() - started:.1f}s")
    print(f"Base cache: {loader.cache.size_bytes() / 1e6:.1f} MB in {loader.cache.root}")


def cmd_serve(loader: MarketDataLoader, args) -> None:
    from .server import run_server
    run_server(port=args.port, loader=loader, warm=not args.no_warm, open_browser=args.open)


def cmd_ui(loader: MarketDataLoader, args) -> None:
    from .server import run_server
    run_server(port=args.port, loader=loader, warm=not args.no_warm, open_browser=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m analyzer", description="Quant analysis over the collector dataset.")
    parser.add_argument("--data-dir", default=None, help="Dataset root (default ./data or $OKX_DATA_DIR)")
    parser.add_argument("--cache-dir", default=None, help="Cache root (default ./.cache/analyzer or $OKX_CACHE_DIR)")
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

    walls = sub.add_parser("walls", help="L2 liquidity walls and their fate (OKX book)")
    walls.add_argument("--inst", default="BTC")
    walls.add_argument("--start", default="12h")
    walls.add_argument("--end", default=None)
    walls.add_argument("--min-usd", type=float, default=1_500_000.0)
    walls.add_argument("--all", action="store_true", help="Also list CANCELLED (far, no-signal) walls")
    walls.add_argument("--tail", type=int, default=25)
    walls.add_argument("--out", default=None)

    events = sub.add_parser("events", help="News mapped to bars with drift and flow after publication")
    events.add_argument("--inst", default="BTC")
    events.add_argument("--interval", default="5m")
    events.add_argument("--start", default="all")
    events.add_argument("--end", default=None)
    events.add_argument("--impacts", nargs="+", default=["HIGH", "MEDIUM"])
    events.add_argument("--all-sentiments", action="store_true", help="Include NEUTRAL headlines")
    events.add_argument("--anchor", choices=["pub", "seen"], default="pub")
    events.add_argument("--include-backfill", action="store_true")
    events.add_argument("--tail", type=int, default=25)
    events.add_argument("--out", default=None)

    divergences = sub.add_parser("divergences", help="Price vs Global CVD divergences")
    ranged(divergences, "5m")
    divergences.add_argument("--pivot-bars", type=int, default=3)
    divergences.add_argument("--tail", type=int, default=20)
    divergences.add_argument("--out", default=None)

    cache = sub.add_parser("cache", help="Manage the 1-second base cache")
    cache.add_argument("action", choices=["warm", "info", "clear"])
    cache.add_argument("--kinds", nargs="+", choices=list(BASE_KINDS), default=None)

    serve = sub.add_parser("serve", help="Launch local API server")
    serve.add_argument("--port", type=int, default=8080, help="Port to listen on (default 8080)")
    serve.add_argument("--no-warm", action="store_true", help="Skip background cache warmup")
    serve.add_argument("--open", action="store_true", help="Open UI in default web browser")

    ui = sub.add_parser("ui", help="Launch local API server and open UI in browser")
    ui.add_argument("--port", type=int, default=8080, help="Port to listen on (default 8080)")
    ui.add_argument("--no-warm", action="store_true", help="Skip background cache warmup")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    kwargs = {"use_cache": not args.no_cache}
    if args.data_dir:
        kwargs["data_dir"] = args.data_dir
    if args.cache_dir:
        kwargs["cache_dir"] = args.cache_dir
    loader = MarketDataLoader(**kwargs)
    handlers = {
        "coverage": cmd_coverage,
        "bars": cmd_bars,
        "venues": cmd_venues,
        "news": cmd_news,
        "walls": cmd_walls,
        "events": cmd_events,
        "divergences": cmd_divergences,
        "cache": cmd_cache,
        "serve": cmd_serve,
        "ui": cmd_ui,
    }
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
