"""Badanie #02: Event Studies — Ściany L2 (OKX/Binance/Bybit), Kaskady Likwidacji i Audyt Newsów.

Rygorystyczna analiza zdarzeniowa bez look-ahead bias:
1. Ściany L2 (ABSORBED, BROKEN, SPOOFED, FADED_AT_TOUCH, MOVED) na BTC/ETH/SOL i 3 giełdach,
   z klastrową deduplikacją (cooldown 5m) i konfluencją z cb_premium_z24h oraz newsami.
2. Kaskady likwidacji na 5m (rolling 7d z-score bez przecieku, cooldown 30m) + filtr CB Premia.
3. Audyt 3 184 newsów WYŁĄCZNIE na czasie odbioru (first_seen_ts), z deduplikacją Jaccard,
   filtrem artykułów wtórnych (recap) oraz testem ról: Volatility Kill-Switch, Filtr L2, Drift.
"""

from __future__ import annotations

import json
import math
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analyzer import MarketDataLoader, TimeRange
from analyzer.features import FeatureEngine, WallConfig

ASSETS = ("BTC", "ETH", "SOL")
VENUES = ("okx", "binance", "bybit")
WALL_MIN_USD = {"BTC": 1_500_000.0, "ETH": 1_000_000.0, "SOL": 500_000.0}
LIQ_MIN_USD = {"BTC": 500_000.0, "ETH": 300_000.0, "SOL": 100_000.0}
POOLED_CROSS_ASSET_VIF = 2.70
WALL_STATUSES_FOCUS = ("ABSORBED", "BROKEN", "FADED_AT_TOUCH", "SPOOFED", "MOVED")

STOP_WORDS: Set[str] = {
    "the", "a", "an", "to", "of", "in", "on", "for", "and", "or", "at", "by", "as", "is",
    "are", "was", "were", "be", "with", "from", "that", "this", "it", "its", "has", "have",
    "had", "will", "not", "but", "after", "over", "into", "new", "says", "amid", "as",
}

RECAP_PATTERN = re.compile(
    r"\b("
    r"price analysis|price prediction|why bitcoin|why eth|why sol|why crypto|"
    r"plunges?|crashes?|tumbles?|slides?|sinks?|slumps?|rallies|surges?|soars?|"
    r"rebounds?|bounces?|drops? below|falls? to|hits? \$|eyes? \$|could hit|"
    r"recap|daily digest|weekly wrap|market wrap|what happened|here'?s why"
    r")\b",
    re.IGNORECASE,
)


def _mean_med_wr_t(vals: List[float], vif: float = 1.0) -> Dict[str, Any]:
    n = len(vals)
    if n == 0:
        return {"n": 0, "mean_bps": None, "median_bps": None, "win_rate_pct": None, "t_stat": None}
    mean = sum(vals) / n
    s_vals = sorted(vals)
    mid = n // 2
    med = s_vals[mid] if n % 2 == 1 else 0.5 * (s_vals[mid - 1] + s_vals[mid])
    wr = sum(1 for v in vals if v > 0) / n * 100.0
    if n >= 3:
        var = sum((v - mean) ** 2 for v in vals) / (n - 1)
        se = math.sqrt((var * max(1.0, vif)) / n) if var > 1e-12 else 0.0
        t_val = mean / se if se > 1e-12 else 0.0
    else:
        t_val = 0.0
    return {
        "n": n,
        "mean_bps": round(mean, 2),
        "median_bps": round(med, 2),
        "win_rate_pct": round(wr, 1),
        "t_stat": round(t_val, 2),
    }


def _tokenize_title(title: str) -> Set[str]:
    words = re.findall(r"[a-z0-9]{3,}", (title or "").lower())
    return {w for w in words if w not in STOP_WORDS}


def _jaccard(a: Set[str], b: Set[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    if inter == 0:
        return 0.0
    return inter / float(len(a | b))


def _warm_all_caches(loader: MarketDataLoader) -> None:
    kinds = [
        "trades", "x_trades", "mark_price", "index_price", "funding", "x_ticker",
        "open_interest", "x_open_interest",
        "depth_levels", "depth_views", "book_full_levels", "book_full_views",
        "x_depth_levels", "x_depth_views",
    ]
    for kind in kinds:
        print(f"[Study 02] Warming cache kind={kind}...")
        for attempt in range(8):
            try:
                loader.cache.warm([kind])
                break
            except FileNotFoundError:
                if attempt == 7:
                    raise
                time.sleep(0.5)


def _load_price_1s(loader: MarketDataLoader, inst: str, tr: Any) -> pl.DataFrame:
    m = loader.market(inst, ["okx"])
    return (
        loader.cache.scan("trades", tr, [("okx", m.okx_inst)])
        .select("bucket", "close")
        .sort("bucket")
        .collect()
    )


def _load_cb_prem_15m(loader: MarketDataLoader, inst: str, tr: Any) -> pl.DataFrame:
    bars = loader.bars(inst, "15m", tr).filter(pl.col("closed") & pl.col("close").is_not_null()).sort("time")
    cb = pl.col("coinbase_premium_bps")
    mean = cb.rolling_mean(window_size=96, min_samples=24)
    std = cb.rolling_std(window_size=96, min_samples=24)
    z = pl.when(std > 1e-12).then((cb - mean) / std).otherwise(None)
    return bars.select(
        (pl.col("time").dt.epoch("ms") + 900_000).alias("ready_ts"),
        z.alias("cb_z"),
    ).sort("ready_ts")


def _attach_forward_returns(events: pl.DataFrame, ts_col: str, price_1s: pl.DataFrame, horizons_ms: Dict[str, int]) -> pl.DataFrame:
    if events.is_empty() or price_1s.is_empty():
        out = events
        for h_name in horizons_ms:
            out = out.with_columns(pl.lit(None, dtype=pl.Float64).alias(f"ret_{h_name}_bps"))
        return out

    last_b = int(price_1s["bucket"].max())
    base = (
        events.sort(ts_col)
        .join_asof(
            price_1s.rename({"close": "_p0"}),
            left_on=ts_col,
            right_on="bucket",
            strategy="backward",
            tolerance=60_000,
        )
        .drop("bucket")
    )
    for h_name, delay in horizons_ms.items():
        probe_col = f"_probe_{h_name}"
        p_col = f"_p_{h_name}"
        base = base.with_columns((pl.col(ts_col) + delay).alias(probe_col)).sort(probe_col)
        base = (
            base.join_asof(
                price_1s.rename({"close": p_col}),
                left_on=probe_col,
                right_on="bucket",
                strategy="backward",
                tolerance=60_000,
            )
            .drop("bucket")
            .with_columns(
                pl.when((pl.col(probe_col) <= last_b) & pl.col("_p0").is_not_null() & (pl.col("_p0") > 0))
                .then((pl.col(p_col) / pl.col("_p0") - 1.0) * 1e4)
                .otherwise(None)
                .alias(f"ret_{h_name}_bps")
            )
            .drop(probe_col, p_col)
        )
    return base.drop("_p0").sort(ts_col)


def _audit_news(loader: MarketDataLoader, tr: Any, btc_price_1s: pl.DataFrame) -> Tuple[Dict[str, Any], pl.DataFrame]:
    raw = loader.news(tr, include_backfill=True).sort("first_seen_ts")
    total_raw = raw.height
    live = raw.filter(~pl.col("backfilled") & pl.col("first_seen_ts").is_not_null())
    total_live = live.height

    lags_min = (
        live.select(((pl.col("first_seen_ts") - pl.col("ts")) / 60_000.0).alias("lag"))
        .filter(pl.col("lag").is_not_null() & (pl.col("lag") >= -5.0) & (pl.col("lag") <= 1440.0))["lag"]
        .to_list()
    )
    lag_sorted = sorted(lags_min)
    lag_stats = {
        "count": len(lag_sorted),
        "median_min": round(lag_sorted[len(lag_sorted) // 2], 1) if lag_sorted else None,
        "p75_min": round(lag_sorted[int(0.75 * len(lag_sorted))], 1) if lag_sorted else None,
        "p90_min": round(lag_sorted[int(0.90 * len(lag_sorted))], 1) if lag_sorted else None,
        "pct_over_15m": round(sum(1 for x in lag_sorted if x > 15.0) / len(lag_sorted) * 100.0, 1) if lag_sorted else None,
    }

    rows = live.to_dicts()
    window_ms = 6 * 3600 * 1000
    recent: List[Tuple[int, Set[str]]] = []
    dedup_rows: List[Dict[str, Any]] = []
    dup_count = 0
    recap_title_count = 0

    for row in rows:
        t_seen = int(row["first_seen_ts"])
        title = str(row.get("title") or "")
        tokens = _tokenize_title(title)
        recent = [(t0, tok0) for (t0, tok0) in recent if t_seen - t0 <= window_ms]

        is_dup = any(_jaccard(tokens, tok0) >= 0.40 for (_, tok0) in recent)
        if is_dup:
            dup_count += 1
            continue
        recent.append((t_seen, tokens))

        is_recap_title = bool(RECAP_PATTERN.search(title))
        if is_recap_title:
            recap_title_count += 1
        row["is_recap_title"] = is_recap_title
        row["is_official"] = str(row.get("source") or "") in ("FedReserve", "SEC")
        dedup_rows.append(row)

    clean_df = pl.DataFrame(dedup_rows)
    if clean_df.is_empty():
        return {"total_raw": total_raw, "total_live": total_live}, clean_df

    horizons = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000}
    clean_df = _attach_forward_returns(clean_df, "first_seen_ts", btc_price_1s, horizons)

    pre_probe = (
        clean_df.select("first_seen_ts", (pl.col("first_seen_ts") - 3_600_000).alias("_pre_ts"))
        .sort("first_seen_ts")
        .join_asof(btc_price_1s.rename({"close": "_p_now"}), left_on="first_seen_ts", right_on="bucket", strategy="backward", tolerance=60_000)
        .drop("bucket")
        .sort("_pre_ts")
        .join_asof(btc_price_1s.rename({"close": "_p_pre"}), left_on="_pre_ts", right_on="bucket", strategy="backward", tolerance=60_000)
        .drop("bucket")
        .with_columns(((pl.col("_p_now") / pl.col("_p_pre") - 1.0) * 1e4).abs().alias("pre_1h_abs_bps"))
        .select("first_seen_ts", "pre_1h_abs_bps")
        .unique(subset=["first_seen_ts"], keep="first")
    )
    clean_df = clean_df.join(pre_probe, on="first_seen_ts", how="left")
    clean_df = clean_df.with_columns(
        (pl.col("is_recap_title") | (pl.col("pre_1h_abs_bps").fill_null(0.0) >= 60.0)).alias("is_after_move_or_recap")
    )

    btc_15m = loader.bars("BTC", "15m", tr).filter(pl.col("closed") & pl.col("close").is_not_null())
    baseline_abs_15m = float(((btc_15m["close"] / btc_15m["open"] - 1.0).abs() * 1e4).mean())
    baseline_med_15m = float(((btc_15m["close"] / btc_15m["open"] - 1.0).abs() * 1e4).median())
    btc_1h = loader.bars("BTC", "1h", tr).filter(pl.col("closed") & pl.col("close").is_not_null())
    baseline_abs_1h = float(((btc_1h["close"] / btc_1h["open"] - 1.0).abs() * 1e4).mean())

    def _vol_group(sub: pl.DataFrame) -> Dict[str, Any]:
        v15 = [abs(x) for x in sub["ret_15m_bps"].drop_nulls().to_list()]
        v1h = [abs(x) for x in sub["ret_1h_bps"].drop_nulls().to_list()]
        m15 = sum(v15) / len(v15) if v15 else None
        m1h = sum(v1h) / len(v1h) if v1h else None
        return {
            "n": sub.height,
            "abs_15m_mean_bps": round(m15, 2) if m15 is not None else None,
            "vol_ratio_15m": round(m15 / baseline_abs_15m, 2) if m15 is not None else None,
            "abs_1h_mean_bps": round(m1h, 2) if m1h is not None else None,
            "vol_ratio_1h": round(m1h / baseline_abs_1h, 2) if m1h is not None else None,
        }

    fresh_only = clean_df.filter(~pl.col("is_after_move_or_recap"))
    high_fresh = fresh_only.filter(pl.col("impact") == "HIGH")
    official_df = clean_df.filter(pl.col("is_official"))

    vol_killswitch = {
        "baseline_15m_abs_bps": round(baseline_abs_15m, 2),
        "baseline_15m_med_bps": round(baseline_med_15m, 2),
        "baseline_1h_abs_bps": round(baseline_abs_1h, 2),
        "all_unique": _vol_group(clean_df),
        "fresh_no_recap": _vol_group(fresh_only),
        "high_impact_fresh": _vol_group(high_fresh),
        "official_fed_sec": _vol_group(official_df),
    }

    dir_sub = high_fresh.filter(pl.col("sentiment").is_in(["BULLISH", "BEARISH"])).with_columns(
        pl.when(pl.col("sentiment") == "BULLISH").then(1.0).otherwise(-1.0).alias("dir")
    )
    drift_stats: Dict[str, Any] = {}
    for h in ("15m", "1h", "4h"):
        aligned = (dir_sub[f"ret_{h}_bps"] * dir_sub["dir"]).drop_nulls().to_list()
        drift_stats[h] = _mean_med_wr_t(aligned)

    source_vol: List[Dict[str, Any]] = []
    for src, grp in clean_df.group_by("source"):
        src_name = src[0] if isinstance(src, tuple) else src
        g = _vol_group(grp)
        if g["n"] >= 5:
            fresh_grp = grp.filter(~pl.col("is_after_move_or_recap"))
            fg = _vol_group(fresh_grp)
            source_vol.append({
                "source": src_name,
                **g,
                "fresh_n": fg["n"],
                "fresh_vol_ratio_15m": fg["vol_ratio_15m"],
            })
    source_vol.sort(key=lambda x: x["vol_ratio_15m"] or 0.0, reverse=True)

    summary = {
        "total_raw": total_raw,
        "total_live_no_backfill": total_live,
        "duplicates_removed": dup_count,
        "unique_stories": clean_df.height,
        "recap_title_flagged": recap_title_count,
        "after_move_or_recap_flagged": int(clean_df.filter(pl.col("is_after_move_or_recap")).height),
        "fresh_clean_stories": fresh_only.height,
        "high_impact_fresh_count": high_fresh.height,
        "official_fed_sec_count": official_df.height,
        "lag_published_to_received": lag_stats,
        "volatility_killswitch": vol_killswitch,
        "high_fresh_directional_drift": drift_stats,
        "by_source_volatility": source_vol,
    }
    return summary, clean_df


def _dedup_wall_cluster(df: pl.DataFrame, cooldown_ms: int = 300_000) -> pl.DataFrame:
    if df.is_empty():
        return df
    rows = df.sort("eff_end").to_dicts()
    kept: List[Dict[str, Any]] = []
    last_ts: Dict[Tuple[str, str], int] = {}
    for r in rows:
        key = (str(r["side"]), str(r["status"]))
        t = int(r["eff_end"])
        if key in last_ts and (t - last_ts[key]) < cooldown_ms:
            continue
        last_ts[key] = t
        kept.append(r)
    return pl.DataFrame(kept) if kept else df.head(0)


def _walls_chunked(
    fe: FeatureEngine,
    inst: str,
    tr: TimeRange,
    min_usd: float,
    venue: str,
    chunk_ms: int = 7_200_000,
) -> pl.DataFrame:
    parts: List[pl.DataFrame] = []
    cur = tr.start_ms
    cfg = WallConfig(min_usd=min_usd)
    t0 = time.time()
    n_chunks = 0
    while cur < tr.end_ms:
        nxt = min(cur + chunk_ms, tr.end_ms)
        sub_tr = TimeRange(cur, nxt)
        w = fe.walls(inst, sub_tr, cfg, venue=venue)
        if not w.is_empty():
            w = w.filter(pl.col("status").is_in(list(WALL_STATUSES_FOCUS)) & pl.col("end_ts").is_not_null())
            if not w.is_empty():
                parts.append(w)
        n_chunks += 1
        cur = nxt
    dt = time.time() - t0
    if not parts:
        print(f"    -> {inst}/{venue}: 0 walls ({n_chunks} chunks in {dt:.1f}s)", flush=True)
        return pl.DataFrame()
    out = pl.concat(parts, how="vertical_relaxed").unique(subset=["side", "px", "start_ts"], keep="first")
    print(f"    -> {inst}/{venue}: {out.height:,} raw walls ({n_chunks} chunks in {dt:.1f}s)", flush=True)
    return out


def _study_l2_walls(
    loader: MarketDataLoader,
    fe: FeatureEngine,
    tr: Any,
    price_cache: Dict[str, pl.DataFrame],
    cb_cache: Dict[str, pl.DataFrame],
    news_df: pl.DataFrame,
) -> Dict[str, Any]:
    horizons = {"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000}
    news_ts_df = news_df.select(pl.col("first_seen_ts").alias("news_ts")).sort("news_ts") if not news_df.is_empty() else None

    venue_results: Dict[str, Any] = {}
    all_events_list: List[pl.DataFrame] = []

    for venue in VENUES:
        venue_results[venue] = {}
        for inst in ASSETS:
            min_usd = WALL_MIN_USD[inst]
            print(f"[Study 02] Computing L2 walls (daily chunks): {inst} on {venue} (min_usd=${min_usd:,.0f})...")
            walls = _walls_chunked(fe, inst, tr, min_usd=min_usd, venue=venue)
            if walls.is_empty():
                venue_results[venue][inst] = {"raw_count": 0, "clustered_count": 0, "by_status": {}}
                continue

            walls = walls.with_columns(pl.col("end_ts").alias("eff_end"))
            raw_count = walls.height
            clustered = _dedup_wall_cluster(walls, cooldown_ms=300_000)

            enriched = _attach_forward_returns(clustered, "eff_end", price_cache[inst], horizons)
            enriched = enriched.with_columns(
                pl.lit(inst).alias("asset"),
                pl.lit(venue).alias("venue"),
                pl.when(pl.col("side") == "bid").then(1.0).otherwise(-1.0).alias("defend_sign"),
            )
            for h in horizons:
                enriched = enriched.with_columns((pl.col(f"ret_{h}_bps") * pl.col("defend_sign")).alias(f"def_{h}_bps"))
            enriched = enriched.with_columns(
                (pl.col("def_5m_bps") - pl.col("def_1m_bps")).alias("post_5m_bps"),
                (pl.col("def_15m_bps") - pl.col("def_1m_bps")).alias("post_15m_bps"),
                (pl.col("def_1h_bps") - pl.col("def_1m_bps")).alias("post_1h_bps"),
            )

            enriched = enriched.sort("eff_end").join_asof(
                cb_cache[inst], left_on="eff_end", right_on="ready_ts", strategy="backward", tolerance=1_800_000
            ).drop("ready_ts")

            if news_ts_df is not None and not news_ts_df.is_empty():
                enriched = enriched.sort("eff_end").join_asof(
                    news_ts_df, left_on="eff_end", right_on="news_ts", strategy="backward", tolerance=900_000
                ).with_columns(pl.col("news_ts").is_not_null().alias("news_active_15m")).drop("news_ts")
            else:
                enriched = enriched.with_columns(pl.lit(False).alias("news_active_15m"))

            by_status: Dict[str, Any] = {}
            for st in WALL_STATUSES_FOCUS:
                sub = enriched.filter(pl.col("status") == st)
                if sub.is_empty():
                    continue
                st_out: Dict[str, Any] = {
                    "n": sub.height,
                    "median_peak_usd": round(float(sub["peak_usd"].median()), 0),
                    "median_fill": round(float(sub["fill_ratio"].median()), 2),
                }
                for h in horizons:
                    st_out[h] = _mean_med_wr_t(sub[f"def_{h}_bps"].drop_nulls().to_list())
                for ph in ("5m", "15m", "1h"):
                    st_out[f"post_{ph}"] = _mean_med_wr_t(sub[f"post_{ph}_bps"].drop_nulls().to_list())
                by_status[st] = st_out

            venue_results[venue][inst] = {
                "min_usd": min_usd,
                "raw_count": raw_count,
                "clustered_count": enriched.height,
                "by_status": by_status,
            }
            all_events_list.append(
                enriched.select(
                    "asset", "venue", "side", "status", "eff_end", "peak_usd", "fill_ratio",
                    "defend_sign", "cb_z", "news_active_15m",
                    "def_1m_bps", "def_5m_bps", "def_15m_bps", "def_1h_bps",
                    "post_5m_bps", "post_15m_bps", "post_1h_bps",
                )
            )

    pooled_summary: Dict[str, Any] = {}
    confluence_cb: Dict[str, Any] = {}
    confluence_news: Dict[str, Any] = {}

    if all_events_list:
        all_w = pl.concat(all_events_list, how="vertical")
        for st in WALL_STATUSES_FOCUS:
            sub = all_w.filter(pl.col("status") == st)
            if sub.is_empty():
                continue
            pooled_summary[st] = {
                "n": sub.height,
                "by_venue_n": {v: int(sub.filter(pl.col("venue") == v).height) for v in VENUES},
                "1m": _mean_med_wr_t(sub["def_1m_bps"].drop_nulls().to_list()),
                "5m": _mean_med_wr_t(sub["def_5m_bps"].drop_nulls().to_list()),
                "15m": _mean_med_wr_t(sub["def_15m_bps"].drop_nulls().to_list()),
                "1h": _mean_med_wr_t(sub["def_1h_bps"].drop_nulls().to_list()),
                "post_5m": _mean_med_wr_t(sub["post_5m_bps"].drop_nulls().to_list()),
                "post_15m": _mean_med_wr_t(sub["post_15m_bps"].drop_nulls().to_list()),
                "post_1h": _mean_med_wr_t(sub["post_1h_bps"].drop_nulls().to_list()),
            }

            sub_cb = sub.filter(pl.col("cb_z").is_not_null())
            aligned_cb = sub_cb.filter((pl.col("cb_z") * pl.col("defend_sign")) > 0.5)
            against_cb = sub_cb.filter((pl.col("cb_z") * pl.col("defend_sign")) < -0.5)
            confluence_cb[st] = {
                "cb_aligned_15m": _mean_med_wr_t(aligned_cb["def_15m_bps"].drop_nulls().to_list()),
                "cb_against_15m": _mean_med_wr_t(against_cb["def_15m_bps"].drop_nulls().to_list()),
                "cb_aligned_5m": _mean_med_wr_t(aligned_cb["def_5m_bps"].drop_nulls().to_list()),
                "cb_against_5m": _mean_med_wr_t(against_cb["def_5m_bps"].drop_nulls().to_list()),
                "cb_aligned_post_15m": _mean_med_wr_t(aligned_cb["post_15m_bps"].drop_nulls().to_list()),
                "cb_against_post_15m": _mean_med_wr_t(against_cb["post_15m_bps"].drop_nulls().to_list()),
            }

            quiet = sub.filter(~pl.col("news_active_15m"))
            news_on = sub.filter(pl.col("news_active_15m"))
            confluence_news[st] = {
                "quiet_15m": _mean_med_wr_t(quiet["def_15m_bps"].drop_nulls().to_list()),
                "news_active_15m": _mean_med_wr_t(news_on["def_15m_bps"].drop_nulls().to_list()),
                "quiet_5m": _mean_med_wr_t(quiet["def_5m_bps"].drop_nulls().to_list()),
                "news_active_5m": _mean_med_wr_t(news_on["def_5m_bps"].drop_nulls().to_list()),
                "quiet_post_15m": _mean_med_wr_t(quiet["post_15m_bps"].drop_nulls().to_list()),
                "news_active_post_15m": _mean_med_wr_t(news_on["post_15m_bps"].drop_nulls().to_list()),
            }

    return {
        "by_venue_asset": venue_results,
        "pooled_by_status": pooled_summary,
        "confluence_cb_premium": confluence_cb,
        "confluence_news_15m": confluence_news,
    }


def _study_liquidation_cascades(
    loader: MarketDataLoader,
    tr: Any,
    cb_cache: Dict[str, pl.DataFrame],
) -> Dict[str, Any]:
    all_cascades: List[pl.DataFrame] = []
    per_asset: Dict[str, Any] = {}

    for inst in ASSETS:
        b5 = loader.bars(inst, "5m", tr).filter(pl.col("closed") & pl.col("close").is_not_null()).sort("time")
        win = 2016
        min_s = 288

        b5 = b5.with_columns(
            (pl.col("time").dt.epoch("ms") + 300_000).alias("end_ts"),
            ((pl.col("liq_long_usd") - pl.col("liq_long_usd").rolling_mean(window_size=win, min_samples=min_s).shift(1))
             / (pl.col("liq_long_usd").rolling_std(window_size=win, min_samples=min_s).shift(1) + 1.0)).alias("z_liq_long"),
            ((pl.col("liq_short_usd") - pl.col("liq_short_usd").rolling_mean(window_size=win, min_samples=min_s).shift(1))
             / (pl.col("liq_short_usd").rolling_std(window_size=win, min_samples=min_s).shift(1) + 1.0)).alias("z_liq_short"),
            ((pl.col("close").shift(-1) / pl.col("close") - 1.0) * 1e4).alias("fwd_5m_bps"),
            ((pl.col("close").shift(-3) / pl.col("close") - 1.0) * 1e4).alias("fwd_15m_bps"),
            ((pl.col("close").shift(-12) / pl.col("close") - 1.0) * 1e4).alias("fwd_1h_bps"),
            ((pl.col("close").shift(-48) / pl.col("close") - 1.0) * 1e4).alias("fwd_4h_bps"),
        )
        b5 = b5.sort("end_ts").join_asof(
            cb_cache[inst], left_on="end_ts", right_on="ready_ts", strategy="backward", tolerance=1_800_000
        ).drop("ready_ts")

        events_rows: List[Dict[str, Any]] = []
        last_long_ts = -1
        last_short_ts = -1
        cooldown_ms = 1_800_000
        min_liq = LIQ_MIN_USD[inst]

        for r in b5.iter_rows(named=True):
            t = int(r["end_ts"])
            zl = r["z_liq_long"]
            zs = r["z_liq_short"]
            ll = float(r["liq_long_usd"] or 0.0)
            ls = float(r["liq_short_usd"] or 0.0)

            if zl is not None and zl >= 4.0 and ll >= min_liq and ll > 2.0 * ls and (last_long_ts < 0 or t - last_long_ts >= cooldown_ms):
                last_long_ts = t
                events_rows.append({
                    "asset": inst, "kind": "LONG_CASCADE", "end_ts": t, "liq_usd": ll, "z": float(zl),
                    "cb_z": r["cb_z"],
                    "rev_5m_bps": r["fwd_5m_bps"], "rev_15m_bps": r["fwd_15m_bps"],
                    "rev_1h_bps": r["fwd_1h_bps"], "rev_4h_bps": r["fwd_4h_bps"],
                })
            elif zs is not None and zs >= 4.0 and ls >= min_liq and ls > 2.0 * ll and (last_short_ts < 0 or t - last_short_ts >= cooldown_ms):
                last_short_ts = t
                events_rows.append({
                    "asset": inst, "kind": "SHORT_CASCADE", "end_ts": t, "liq_usd": ls, "z": float(zs),
                    "cb_z": r["cb_z"],
                    "rev_5m_bps": -r["fwd_5m_bps"] if r["fwd_5m_bps"] is not None else None,
                    "rev_15m_bps": -r["fwd_15m_bps"] if r["fwd_15m_bps"] is not None else None,
                    "rev_1h_bps": -r["fwd_1h_bps"] if r["fwd_1h_bps"] is not None else None,
                    "rev_4h_bps": -r["fwd_4h_bps"] if r["fwd_4h_bps"] is not None else None,
                })

        if events_rows:
            edf = pl.DataFrame(events_rows)
            all_cascades.append(edf)
            per_asset[inst] = {}
            for kind in ("LONG_CASCADE", "SHORT_CASCADE"):
                sub = edf.filter(pl.col("kind") == kind)
                per_asset[inst][kind] = {
                    "n": sub.height,
                    "median_liq_usd": round(float(sub["liq_usd"].median()), 0) if sub.height else 0,
                    "5m": _mean_med_wr_t(sub["rev_5m_bps"].drop_nulls().to_list()),
                    "15m": _mean_med_wr_t(sub["rev_15m_bps"].drop_nulls().to_list()),
                    "1h": _mean_med_wr_t(sub["rev_1h_bps"].drop_nulls().to_list()),
                    "4h": _mean_med_wr_t(sub["rev_4h_bps"].drop_nulls().to_list()),
                }

    pooled: Dict[str, Any] = {}
    if all_cascades:
        full = pl.concat(all_cascades, how="vertical")
        for kind in ("LONG_CASCADE", "SHORT_CASCADE"):
            sub = full.filter(pl.col("kind") == kind)
            cb_sign = 1.0 if kind == "LONG_CASCADE" else -1.0
            cb_ok = sub.filter(pl.col("cb_z").is_not_null() & ((pl.col("cb_z") * cb_sign) > 0.5))
            cb_bad = sub.filter(pl.col("cb_z").is_not_null() & ((pl.col("cb_z") * cb_sign) < -0.5))
            pooled[kind] = {
                "n": sub.height,
                "5m": _mean_med_wr_t(sub["rev_5m_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "15m": _mean_med_wr_t(sub["rev_15m_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "1h": _mean_med_wr_t(sub["rev_1h_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "4h": _mean_med_wr_t(sub["rev_4h_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "cb_confirmed_15m": _mean_med_wr_t(cb_ok["rev_15m_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "cb_against_15m": _mean_med_wr_t(cb_bad["rev_15m_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "cb_confirmed_1h": _mean_med_wr_t(cb_ok["rev_1h_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
                "cb_against_1h": _mean_med_wr_t(cb_bad["rev_1h_bps"].drop_nulls().to_list(), vif=POOLED_CROSS_ASSET_VIF),
            }

    return {"per_asset": per_asset, "pooled": pooled}


def _render_html(payload: Dict[str, Any]) -> str:
    data_json = json.dumps(payload, separators=(",", ":"))
    return f"""<!DOCTYPE html>
<html lang="pl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Badanie #02 // Event Studies: Ściany L2, Likwidacje i Newsy</title>
<style>
  :root {{
    --bg: #06080d; --panel: #0b0e15; --surface: #101520; --border: #1b2333;
    --text: #e2e8f0; --sec: #94a3b8; --muted: #64748b;
    --amber: #f59e0b; --cyan: #38bdf8; --green: #10b981; --red: #f43f5e; --purple: #a855f7;
    --mono: 'JetBrains Mono', 'SF Mono', Menlo, Consolas, monospace;
    --sans: -apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', Roboto, sans-serif;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{ background: var(--bg); color: var(--text); font-family: var(--sans); font-size: 13px; line-height: 1.45; padding: 16px 20px 44px; }}
  .header {{
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px;
    padding: 12px 16px; background: var(--panel); border: 1px solid var(--border); border-radius: 4px; margin-bottom: 14px;
  }}
  .brand {{ font-family: var(--mono); font-weight: 700; font-size: 14px; }}
  .brand span {{ color: var(--amber); }}
  .sub {{ color: var(--sec); font-size: 12px; margin-top: 2px; }}
  .btn-grp {{ display: flex; background: var(--surface); border: 1px solid var(--border); border-radius: 3px; overflow: hidden; }}
  .btn {{ background: transparent; border: none; border-right: 1px solid var(--border); color: var(--sec); padding: 5px 10px; font-family: var(--mono); font-size: 11px; font-weight: 600; cursor: pointer; }}
  .btn:last-child {{ border-right: none; }}
  .btn.active {{ background: var(--amber); color: #06080d; font-weight: 700; }}
  .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 4px; padding: 12px 14px; margin-bottom: 14px; }}
  .grid-2 {{ display: grid; grid-template-columns: 1fr 1fr; gap: 14px; margin-bottom: 14px; }}
  .grid-4 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 10px; margin-bottom: 14px; }}
  @media (max-width: 1080px) {{ .grid-2 {{ grid-template-columns: 1fr; }} }}
  .kpi {{ background: var(--panel); border: 1px solid var(--border); border-radius: 4px; padding: 10px 12px; }}
  .kpi-lbl {{ font-family: var(--mono); font-size: 10px; color: var(--amber); text-transform: uppercase; letter-spacing: 0.6px; margin-bottom: 4px; }}
  .kpi-val {{ font-family: var(--mono); font-size: 18px; font-weight: 700; font-variant-numeric: tabular-nums; }}
  .kpi-sub {{ font-family: var(--mono); font-size: 10.5px; color: var(--sec); margin-top: 2px; }}
  .sec-title {{ font-family: var(--mono); font-size: 11px; font-weight: 700; color: var(--amber); text-transform: uppercase; letter-spacing: 0.6px; margin-bottom: 10px; display: flex; justify-content: space-between; }}
  .sec-title small {{ color: var(--sec); font-weight: 500; text-transform: none; }}
  table {{ width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 11px; font-variant-numeric: tabular-nums; }}
  th {{ text-align: left; color: var(--muted); border-bottom: 1px solid var(--border); padding: 6px; font-size: 10px; text-transform: uppercase; }}
  td {{ padding: 6px; border-bottom: 1px solid #121826; }}
  .pos {{ color: var(--green); font-weight: 600; }}
  .neg {{ color: var(--red); font-weight: 600; }}
  .neu {{ color: var(--sec); }}
  svg {{ width: 100%; display: block; }}
</style>
</head>
<body>
  <div class="header">
    <div>
      <div class="brand"><span>■ BADANIE #02 //</span> EVENT STUDIES: ŚCIANY L2, KASKADY LIKWIDACJI I AUDYT NEWSÓW</div>
      <div class="sub">27.33 dób (2026-11-09 → 2026-12-06) • Zero look-ahead (end_ts dla L2, first_seen_ts dla newsów, cooldown klastrowy)</div>
    </div>
    <div class="btn-grp" id="venue-grp">
      <button class="btn active" data-v="POOLED">L2: POOLED</button>
      <button class="btn" data-v="okx">OKX</button>
      <button class="btn" data-v="binance">BINANCE</button>
      <button class="btn" data-v="bybit">BYBIT</button>
    </div>
  </div>

  <div class="grid-4" id="kpi-top"></div>

  <div class="grid-2">
    <div class="card">
      <div class="sec-title">
        <span>01 // REAKCJA PO ŚCIANACH L2 (KIERUNEK OBRONY ŚCIANY, BPS)</span>
        <small id="lbl-venue">POOLED (OKX+BIN+BYB)</small>
      </div>
      <svg id="svg-walls" viewBox="0 0 560 280" height="280"></svg>
      <div id="walls-tbl" style="margin-top:8px;"></div>
    </div>
    <div class="card">
      <div class="sec-title">
        <span>02 // KONFLUENCJA L2: CB PREMIA (TIER 1) ORAZ OKNO NEWSA (1M→15M CLEAN)</span>
        <small>Czysty zwrot post-confirmation (1m→15m) w kierunku obrony ściany (bps)</small>
      </div>
      <div id="conf-tbl"></div>
    </div>
  </div>

  <div class="grid-2">
    <div class="card">
      <div class="sec-title">
        <span>03 // KASKADY LIKWIDACJI (5M, ROLLING 7D SHIFT(1) Z >= 4.0, VIF=2.70)</span>
        <small>Dodatnia wartość = odbicie (mean-reversion); t-stat POOLED po korekcie VIF=2.70</small>
      </div>
      <div id="liq-tbl"></div>
    </div>
    <div class="card">
      <div class="sec-title">
        <span>04 // AUDYT 3 184 NEWSÓW (WYŁĄCZNIE FIRST_SEEN_TS)</span>
        <small>Lejek filtracji + Kill-Switch zmienności + Post-News Drift</small>
      </div>
      <div id="news-tbl"></div>
    </div>
  </div>

<script>
const DATA = {data_json};
let curVenue = 'POOLED';

function fBps(v) {{
  if (v === null || v === undefined) return '<span class="neu">—</span>';
  const c = v > 0 ? 'pos' : v < 0 ? 'neg' : 'neu';
  return `<span class="${{c}}">${{v >= 0 ? '+' : ''}}${{v.toFixed(1)}}</span>`;
}}
function fT(v) {{
  if (v === null || v === undefined) return '<span class="neu">—</span>';
  return Math.abs(v) >= 2.0 ? `<strong style="color:var(--amber)">${{v >= 0 ? '+' : ''}}${{v.toFixed(2)}}</strong>` : `${{v >= 0 ? '+' : ''}}${{v.toFixed(2)}}`;
}}

function renderKpis() {{
  const w = DATA.walls.pooled_by_status;
  const totalW = Object.values(w).reduce((a, b) => a + (b.n || 0), 0);
  const n = DATA.news;
  const lc = DATA.liquidations.pooled;
  document.getElementById('kpi-top').innerHTML = `
    <div class="kpi"><div class="kpi-lbl">ZKLUSTROWANE ŚCIANY L2</div><div class="kpi-val">${{totalW.toLocaleString()}}</div><div class="kpi-sub">ABSORBED: ${{w.ABSORBED?.n || 0}} • BROKEN: ${{w.BROKEN?.n || 0}} • SPOOFED: ${{w.SPOOFED?.n || 0}}</div></div>
    <div class="kpi"><div class="kpi-lbl">KASKADY LIKWIDACJI (Z≥4)</div><div class="kpi-val">${{(lc.LONG_CASCADE?.n || 0) + (lc.SHORT_CASCADE?.n || 0)}}</div><div class="kpi-sub">Long Cascades: ${{lc.LONG_CASCADE?.n || 0}} • Short Cascades: ${{lc.SHORT_CASCADE?.n || 0}}</div></div>
    <div class="kpi"><div class="kpi-lbl">NEWSY (LEJEK CZYSTOŚCI)</div><div class="kpi-val">${{n.fresh_clean_stories}} <span class="neu" style="font-size:12px;">/ ${{n.total_raw}}</span></div><div class="kpi-sub">Duplikaty: -${{n.duplicates_removed}} • Recap/Po ruchu: -${{n.after_move_or_recap_flagged}}</div></div>
    <div class="kpi"><div class="kpi-lbl">OPÓŹNIENIE PUB → RECEIVED</div><div class="kpi-val" style="color:var(--red);">${{n.lag_published_to_received.median_min}} min</div><div class="kpi-sub">P90: ${{n.lag_published_to_received.p90_min}} min • >15m: ${{n.lag_published_to_received.pct_over_15m}}% newsów!</div></div>
  `;
}}

function getWallRows() {{
  if (curVenue === 'POOLED') {{
    return Object.entries(DATA.walls.pooled_by_status).map(([st, d]) => ({{
      status: st, n: d.n, m1: d['1m'], m5: d['5m'], m15: d['15m'], p5: d['post_5m'], p15: d['post_15m'], p1h: d['post_1h']
    }}));
  }}
  const byAsset = DATA.walls.by_venue_asset[curVenue] || {{}};
  const statuses = ['ABSORBED', 'BROKEN', 'FADED_AT_TOUCH', 'SPOOFED', 'MOVED'];
  return statuses.map(st => {{
    let n = 0;
    const wAvg = (h) => {{
      let sum = 0, cnt = 0;
      for (const a of ['BTC','ETH','SOL']) {{
        const s = byAsset[a]?.by_status?.[st]?.[h];
        if (s && s.n > 0 && s.mean_bps !== null) {{ sum += s.mean_bps * s.n; cnt += s.n; }}
      }}
      return cnt ? {{ n: cnt, mean_bps: sum / cnt, median_bps: null, win_rate_pct: null, t_stat: null }} : {{ n: 0, mean_bps: null }};
    }};
    for (const a of ['BTC','ETH','SOL']) n += byAsset[a]?.by_status?.[st]?.n || 0;
    return {{ status: st, n, m1: wAvg('1m'), m5: wAvg('5m'), m15: wAvg('15m'), p5: wAvg('post_5m'), p15: wAvg('post_15m'), p1h: wAvg('post_1h') }};
  }}).filter(r => r.n > 0);
}}

function renderWalls() {{
  document.getElementById('lbl-venue').textContent = curVenue === 'POOLED' ? 'POOLED (OKX+BIN+BYB)' : curVenue.toUpperCase();
  const rows = getWallRows();
  const svg = document.getElementById('svg-walls');
  const maxAbs = Math.max(10, ...rows.flatMap(r => [Math.abs(r.m1?.mean_bps || 0), Math.abs(r.p5?.mean_bps || 0), Math.abs(r.p15?.mean_bps || 0)]));
  const zeroY = 140;
  let out = `<line x1="36" y1="${{zeroY}}" x2="545" y2="${{zeroY}}" stroke="#334155"/>`;
  const grpW = 100;
  const cols = ['#38bdf8', '#f59e0b', '#a855f7'];
  rows.forEach((r, idx) => {{
    const gx = 52 + idx * grpW;
    const vals = [r.m1?.mean_bps || 0, r.p5?.mean_bps || 0, r.p15?.mean_bps || 0];
    vals.forEach((v, j) => {{
      const h = (Math.abs(v) / maxAbs) * 100;
      const y = v >= 0 ? zeroY - h : zeroY;
      const x = gx + j * 22;
      out += `<rect x="${{x}}" y="${{y.toFixed(1)}}" width="18" height="${{Math.max(1.5, h).toFixed(1)}}" fill="${{cols[j]}}" rx="1.5"/>`;
      out += `<text x="${{x+9}}" y="${{v >= 0 ? y-3 : y+h+10}}" fill="#e2e8f0" font-size="9" font-family="monospace" text-anchor="middle">${{v >= 0 ? '+' : ''}}${{v.toFixed(1)}}</text>`;
    }});
    out += `<text x="${{gx+30}}" y="268" fill="#94a3b8" font-size="9.5" font-family="monospace" text-anchor="middle">${{r.status}} (n=${{r.n}})</text>`;
  }});
  out += `<text x="42" y="14" fill="#38bdf8" font-size="10" font-family="monospace">■ 1m (bias)</text><text x="122" y="14" fill="#f59e0b" font-size="10" font-family="monospace">■ 1m→5m (clean)</text><text x="234" y="14" fill="#a855f7" font-size="10" font-family="monospace">■ 1m→15m (clean)</text>`;
  svg.innerHTML = out;

  let t = '<table><thead><tr><th>Status</th><th>N</th><th>1m raw (bias)</th><th>1m→5m clean</th><th>1m→15m clean</th><th>1m→1h clean</th></tr></thead><tbody>';
  for (const r of rows) {{
    t += `<tr><td><strong>${{r.status}}</strong></td><td>${{r.n}}</td><td>${{fBps(r.m1?.mean_bps)}} / ${{fT(r.m1?.t_stat)}}</td><td>${{fBps(r.p5?.mean_bps)}} / ${{fT(r.p5?.t_stat)}}</td><td>${{fBps(r.p15?.mean_bps)}} / ${{fT(r.p15?.t_stat)}}</td><td>${{fBps(r.p1h?.mean_bps)}} / ${{fT(r.p1h?.t_stat)}}</td></tr>`;
  }}
  t += '</tbody></table>';
  document.getElementById('walls-tbl').innerHTML = t;
}}

function renderConfluence() {{
  const cb = DATA.walls.confluence_cb_premium;
  const nw = DATA.walls.confluence_news_15m;
  let html = '<table><thead><tr><th>Status L2</th><th>CB Zgodne 1m→15m (N)</th><th>CB Sprzeczne 1m→15m (N)</th><th>Bez Newsa 1m→15m (N)</th><th>Okno Newsa 1m→15m (N)</th></tr></thead><tbody>';
  for (const st of Object.keys(cb)) {{
    const a = cb[st].cb_aligned_post_15m, b = cb[st].cb_against_post_15m;
    const q = nw[st].quiet_post_15m, act = nw[st].news_active_post_15m;
    html += `<tr>
      <td><strong>${{st}}</strong></td>
      <td>${{fBps(a?.mean_bps)}} bps / t=${{fT(a?.t_stat)}} (${{a?.n || 0}})</td>
      <td>${{fBps(b?.mean_bps)}} bps / t=${{fT(b?.t_stat)}} (${{b?.n || 0}})</td>
      <td>${{fBps(q?.mean_bps)}} bps (${{q?.n || 0}})</td>
      <td>${{fBps(act?.mean_bps)}} bps (${{act?.n || 0}})</td>
    </tr>`;
  }}
  html += '</tbody></table>';
  document.getElementById('conf-tbl').innerHTML = html;
}}

function renderLiq() {{
  const p = DATA.liquidations.pooled;
  let html = '<table><thead><tr><th>Typ Kaskady</th><th>N</th><th>5m Rev</th><th>15m Rev</th><th>1h Rev</th><th>4h Rev</th><th>CB Zgodne 15m</th><th>CB Przeciw 15m</th></tr></thead><tbody>';
  for (const k of ['LONG_CASCADE', 'SHORT_CASCADE']) {{
    const r = p[k];
    if (!r) continue;
    html += `<tr>
      <td><strong>${{k}}</strong></td><td>${{r.n}}</td>
      <td>${{fBps(r['5m'].mean_bps)}} (t=${{fT(r['5m'].t_stat)}})</td>
      <td>${{fBps(r['15m'].mean_bps)}} (t=${{fT(r['15m'].t_stat)}})</td>
      <td>${{fBps(r['1h'].mean_bps)}} (t=${{fT(r['1h'].t_stat)}})</td>
      <td>${{fBps(r['4h'].mean_bps)}} (t=${{fT(r['4h'].t_stat)}})</td>
      <td>${{fBps(r.cb_confirmed_15m.mean_bps)}} (${{r.cb_confirmed_15m.n}})</td>
      <td>${{fBps(r.cb_against_15m.mean_bps)}} (${{r.cb_against_15m.n}})</td>
    </tr>`;
  }}
  html += '</tbody></table>';
  document.getElementById('liq-tbl').innerHTML = html;
}}

function renderNews() {{
  const n = DATA.news;
  const v = n.volatility_killswitch;
  const d = n.high_fresh_directional_drift;
  let html = `
    <table style="margin-bottom:10px;">
      <thead><tr><th>Grupa Newsów (Kill-Switch Zmienności)</th><th>N</th><th>|Ret 15m| bps</th><th>Ratio vs Baza (${{v.baseline_15m_abs_bps}})</th><th>|Ret 1h| bps</th><th>Ratio 1h</th></tr></thead>
      <tbody>
        <tr><td>Wszystkie unikalne</td><td>${{v.all_unique.n}}</td><td>${{v.all_unique.abs_15m_mean_bps}}</td><td><strong>${{v.all_unique.vol_ratio_15m}}x</strong></td><td>${{v.all_unique.abs_1h_mean_bps}}</td><td>${{v.all_unique.vol_ratio_1h}}x</td></tr>
        <tr><td>Świeże (bez recap / bez ruchu przed)</td><td>${{v.fresh_no_recap.n}}</td><td>${{v.fresh_no_recap.abs_15m_mean_bps}}</td><td><strong>${{v.fresh_no_recap.vol_ratio_15m}}x</strong></td><td>${{v.fresh_no_recap.abs_1h_mean_bps}}</td><td>${{v.fresh_no_recap.vol_ratio_1h}}x</td></tr>
        <tr><td>HIGH IMPACT świeże</td><td>${{v.high_impact_fresh.n}}</td><td>${{v.high_impact_fresh.abs_15m_mean_bps}}</td><td><strong>${{v.high_impact_fresh.vol_ratio_15m}}x</strong></td><td>${{v.high_impact_fresh.abs_1h_mean_bps}}</td><td>${{v.high_impact_fresh.vol_ratio_1h}}x</td></tr>
        <tr><td>Oficjalne (FedReserve / SEC)</td><td>${{v.official_fed_sec.n}}</td><td>${{v.official_fed_sec.abs_15m_mean_bps}}</td><td><strong>${{v.official_fed_sec.vol_ratio_15m}}x</strong></td><td>${{v.official_fed_sec.abs_1h_mean_bps}}</td><td>${{v.official_fed_sec.vol_ratio_1h}}x</td></tr>
      </tbody>
    </table>
    <table>
      <thead><tr><th>Post-News Drift (HIGH świeże, kierunkowe, first_seen_ts)</th><th>N</th><th>Mean bps</th><th>Median bps</th><th>Win Rate</th><th>t-stat</th></tr></thead>
      <tbody>
        <tr><td>15m</td><td>${{d['15m'].n}}</td><td>${{fBps(d['15m'].mean_bps)}}</td><td>${{fBps(d['15m'].median_bps)}}</td><td>${{d['15m'].win_rate_pct}}%</td><td>${{fT(d['15m'].t_stat)}}</td></tr>
        <tr><td>1h</td><td>${{d['1h'].n}}</td><td>${{fBps(d['1h'].mean_bps)}}</td><td>${{fBps(d['1h'].median_bps)}}</td><td>${{d['1h'].win_rate_pct}}%</td><td>${{fT(d['1h'].t_stat)}}</td></tr>
        <tr><td>4h</td><td>${{d['4h'].n}}</td><td>${{fBps(d['4h'].mean_bps)}}</td><td>${{fBps(d['4h'].median_bps)}}</td><td>${{d['4h'].win_rate_pct}}%</td><td>${{fT(d['4h'].t_stat)}}</td></tr>
      </tbody>
    </table>
    <table style="margin-top:10px;">
      <thead><tr><th>Źródło Newsów</th><th>N All</th><th>Vol 15m All</th><th>N Fresh</th><th>Vol 15m Fresh (bez recapów)</th></tr></thead>
      <tbody>
        ${{(n.by_source_volatility || []).map(s => `<tr><td><strong>${{s.source}}</strong></td><td>${{s.n}}</td><td>${{s.vol_ratio_15m}}x</td><td>${{s.fresh_n ?? '—'}}</td><td><strong>${{s.fresh_vol_ratio_15m !== null && s.fresh_vol_ratio_15m !== undefined ? s.fresh_vol_ratio_15m + 'x' : '—'}}</strong></td></tr>`).join('')}}
      </tbody>
    </table>
  `;
  document.getElementById('news-tbl').innerHTML = html;
}}

document.querySelectorAll('#venue-grp .btn').forEach(b => b.addEventListener('click', () => {{
  document.querySelectorAll('#venue-grp .btn').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  curVenue = b.dataset.v;
  renderWalls();
}}));

renderKpis();
renderWalls();
renderConfluence();
renderLiq();
renderNews();
</script>
</body>
</html>
"""


def main() -> None:
    loader = MarketDataLoader()
    fe = FeatureEngine(loader)
    _warm_all_caches(loader)

    tr = loader.resolve_range("all")
    print(f"[Study 02] Range: {tr}")

    price_cache: Dict[str, pl.DataFrame] = {}
    cb_cache: Dict[str, pl.DataFrame] = {}
    for inst in ASSETS:
        print(f"[Study 02] Loading 1s price path & 15m CB Premium Z-24h for {inst}...")
        price_cache[inst] = _load_price_1s(loader, inst, tr)
        cb_cache[inst] = _load_cb_prem_15m(loader, inst, tr)

    print("[Study 02] Auditing news (first_seen_ts only, Jaccard dedup, recap filter)...")
    news_summary, clean_news_df = _audit_news(loader, tr, price_cache["BTC"])

    print("[Study 02] Running L2 Walls Event Study (OKX / Binance / Bybit)...")
    walls_summary = _study_l2_walls(loader, fe, tr, price_cache, cb_cache, clean_news_df)

    print("[Study 02] Running Liquidation Cascades Event Study...")
    liq_summary = _study_liquidation_cascades(loader, tr, cb_cache)

    payload = {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "range": {"start_ms": tr.start_ms, "end_ms": tr.end_ms, "days": round(tr.duration_ms / 86_400_000.0, 2)},
        "news": news_summary,
        "walls": walls_summary,
        "liquidations": liq_summary,
    }

    out_dir = ROOT / "research" / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "02_event_studies_data.json"
    html_path = out_dir / "02_event_studies.html"
    json_path.write_text(json.dumps(payload, indent=2))
    html_path.write_text(_render_html(payload))

    print("\n=== NEWS AUDIT SUMMARY ===")
    print(" ", {k: news_summary[k] for k in ("total_raw", "total_live_no_backfill", "duplicates_removed", "unique_stories", "after_move_or_recap_flagged", "fresh_clean_stories", "high_impact_fresh_count")})
    print("  Lag pub->received:", news_summary["lag_published_to_received"])
    print("  Volatility kill-switch:", news_summary["volatility_killswitch"])
    print("  High fresh directional drift:", news_summary["high_fresh_directional_drift"])

    print("\n=== L2 WALLS POOLED SUMMARY (RAW vs POST-CONFIRMATION 1m->H) ===")
    for st, d in walls_summary["pooled_by_status"].items():
        print(
            f"  {st:16s} n={d['n']:5d} | 1m={d['1m']['mean_bps']} (t={d['1m']['t_stat']})"
            f" | post_5m={d['post_5m']['mean_bps']} (t={d['post_5m']['t_stat']})"
            f" | post_15m={d['post_15m']['mean_bps']} (t={d['post_15m']['t_stat']})"
            f" | post_1h={d['post_1h']['mean_bps']} (t={d['post_1h']['t_stat']})"
        )

    print("\n=== LIQUIDATION CASCADES POOLED ===")
    for k, d in liq_summary["pooled"].items():
        print(f"  {k:14s} n={d['n']:3d} | 5m={d['5m']['mean_bps']} (t={d['5m']['t_stat']}) | 15m={d['15m']['mean_bps']} (t={d['15m']['t_stat']}) | 1h={d['1h']['mean_bps']} (t={d['1h']['t_stat']}) | cb_ok_15m={d['cb_confirmed_15m']['mean_bps']} vs cb_bad_15m={d['cb_against_15m']['mean_bps']}")

    print(f"\n[Study 02] Saved JSON: {json_path}")
    print(f"[Study 02] Saved HTML: {html_path}")


if __name__ == "__main__":
    main()
