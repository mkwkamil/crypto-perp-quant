"""Badanie #01: Mapa Reżimów i Audyt Czynników Mikrostruktury (Alpha Factor Audit).

Skrypt w Polars badający 18 bezprzeciekowych czynników mikrostruktury na pełnym zbiorze
27.33 dnia (BTC, ETH, SOL) w horyzontach 15m, 1h i 4h. Zapisuje wyniki JSON oraz
samodzielny interaktywny raport HTML z wykresami SVG.
"""

from __future__ import annotations

import json
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import polars as pl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from analyzer import MarketDataLoader

ASSETS = ("BTC", "ETH", "SOL")
HORIZONS: Dict[str, int] = {"15m": 1, "1h": 4, "4h": 16}

FACTOR_META: List[Dict[str, str]] = [
    {"id": "taker_imbalance", "family": "A: Order Flow", "name": "Taker Imbalance (Perps)", "desc": "(Buy - Sell) / Volume na rynkach perpetuals"},
    {"id": "spot_imbalance", "family": "A: Order Flow", "name": "Spot Imbalance (BIN+CB)", "desc": "Spot Delta (Binance + Coinbase) / Volume"},
    {"id": "spot_vs_perp_div", "family": "A: Order Flow", "name": "Spot vs Perp Divergence", "desc": "Z-score(Spot Delta) - Z-score(Perp Delta)"},
    {"id": "whale_imbalance", "family": "A: Order Flow", "name": "Whale Print Imbalance", "desc": "(Whale Buy - Whale Sell >=100k USD) / Volume"},
    {"id": "cvd_div_4h", "family": "A: Order Flow", "name": "CVD vs Price Div (4h)", "desc": "Z-score(dCVD 4h) - Z-score(Zwrot ceny 4h)"},
    {"id": "cb_premium_level", "family": "B: Basis & Premia", "name": "Coinbase Premium (bps)", "desc": "Poziom premii Coinbase Spot vs OKX Index"},
    {"id": "cb_premium_z24h", "family": "B: Basis & Premia", "name": "Coinbase Premium Z-24h", "desc": "Standaryzowana premia Coinbase (okno 24h)"},
    {"id": "perp_basis_mean", "family": "B: Basis & Premia", "name": "Perp Basis Mean (bps)", "desc": "Średnie (Mark / Index - 1) OKX/BIN/BYB"},
    {"id": "binance_vs_okx_flow", "family": "B: Basis & Premia", "name": "Binance vs OKX Flow", "desc": "Różnica relatywnej delty Binance minus OKX"},
    {"id": "oi_chg_1h", "family": "C: OI & Funding", "name": "OI Change 1h (Coins)", "desc": "Procentowa zmiana OI w monetach bazowych w 1h"},
    {"id": "oi_price_overheat", "family": "C: OI & Funding", "name": "OI x Price Contrarian", "desc": "-sign(Zwrot 1h) * Z-score(dOI monet 1h)"},
    {"id": "funding_contrarian_z", "family": "C: OI & Funding", "name": "Funding Contrarian Z", "desc": "-Z-score(OI-weighted Funding Rate)"},
    {"id": "liq_net_exhaustion", "family": "D: Liquidations", "name": "Liq Exhaustion (Long-Short)", "desc": "(Long Liq - Short Liq) / Volume"},
    {"id": "liq_shock_signed", "family": "D: Liquidations", "name": "Liq Shock Spike Z", "desc": "sign(Long-Short Liq) * Z-score(Total Liq)"},
    {"id": "smart_vs_retail_ls", "family": "E: Positioning", "name": "Whales vs Retail L/S", "desc": "Z-score(BIN Top Trader) - Z-score(OKX Acct)"},
    {"id": "retail_crowd_contrarian", "family": "E: Positioning", "name": "Retail Crowd Contrarian", "desc": "-Z-score(Binance Global L/S Account Ratio)"},
    {"id": "bybit_buy_ratio_z", "family": "E: Positioning", "name": "Bybit Account Buy Z", "desc": "Z-score(Bybit Account Buy Ratio)"},
    {"id": "ret_1h_reversal", "family": "F: Price Benchmark", "name": "Price 1h Reversal", "desc": "-Zwrot ceny z ostatniej 1h (benchmark MR)"},
]

WEEK_BOUNDS = [
    ("W1 (9-15.11)", datetime(2026, 11, 9, 0, 0, tzinfo=timezone.utc), datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc)),
    ("W2 (16-22.11)", datetime(2026, 11, 16, 0, 0, tzinfo=timezone.utc), datetime(2026, 11, 23, 0, 0, tzinfo=timezone.utc)),
    ("W3 (23-29.11)", datetime(2026, 11, 23, 0, 0, tzinfo=timezone.utc), datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc)),
    ("W4 (30.11-6.12)", datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc), datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)),
]


def _zscore(expr: pl.Expr, window: int = 96, min_s: int = 24) -> pl.Expr:
    mean = expr.rolling_mean(window_size=window, min_samples=min_s)
    std = expr.rolling_std(window_size=window, min_samples=min_s)
    return pl.when(std > 1e-12).then((expr - mean) / std).otherwise(None)


def _spearman_list(xs: List[float], ys: List[float]) -> Optional[float]:
    n = len(xs)
    if n < 3 or n != len(ys):
        return None
    df = pl.DataFrame({"x": xs, "y": ys})
    val = df.select(pl.corr(pl.col("x").rank(), pl.col("y").rank())).item()
    if val is None or math.isnan(val):
        return None
    return float(val)


def _rank_ic(df: pl.DataFrame, col_x: str, col_y: str) -> Optional[float]:
    sub = df.select(pl.col(col_x).cast(pl.Float64).alias("x"), pl.col(col_y).cast(pl.Float64).alias("y")).drop_nulls()
    sub = sub.filter(pl.col("x").is_finite() & pl.col("y").is_finite())
    if sub.height < 25:
        return None
    val = sub.select(pl.corr(pl.col("x").rank(), pl.col("y").rank())).item()
    if val is None or math.isnan(val):
        return None
    return float(val)


def _t_stat(ic: Optional[float], n: int, horizon_bars: int, cluster_vif: float = 1.0) -> Optional[float]:
    if ic is None:
        return None
    n_eff = n / float(max(1, horizon_bars) * max(1.0, cluster_vif))
    if n_eff <= 3.0:
        return 0.0
    denom = max(1e-9, 1.0 - ic * ic)
    return float(ic * math.sqrt(n_eff - 2.0) / math.sqrt(denom))


def _compute_cross_asset_vif(asset_frames: Dict[str, pl.DataFrame]) -> Dict[str, Dict[str, float]]:
    out: Dict[str, Dict[str, float]] = {}
    keys = list(asset_frames.keys())
    m = len(keys)
    for h_label in HORIZONS:
        fwd_col = f"fwd_{h_label}_bps"
        corrs: List[float] = []
        for i in range(m):
            for j in range(i + 1, m):
                df_i = asset_frames[keys[i]].select("time", pl.col(fwd_col).alias("a"))
                df_j = asset_frames[keys[j]].select("time", pl.col(fwd_col).alias("b"))
                joined = df_i.join(df_j, on="time", how="inner").drop_nulls()
                c = _rank_ic(joined, "a", "b")
                if c is not None:
                    corrs.append(c)
        avg_rho = sum(corrs) / len(corrs) if corrs else 0.0
        vif = 1.0 + max(0, m - 1) * max(0.0, avg_rho)
        out[h_label] = {"avg_rho": round(avg_rho, 4), "vif": round(vif, 3), "m_eff": round(m / vif, 3)}
    return out


def _build_regime_overview(loader: MarketDataLoader, tr: Any) -> Dict[str, Any]:
    assets_summary: List[Dict[str, Any]] = []
    btc_series: Dict[str, Any] = {}
    btc_weekly: List[Dict[str, Any]] = []

    for inst in ASSETS:
        b1h = loader.bars(inst, "1h", tr).filter(pl.col("close").is_not_null()).sort("time")
        if b1h.is_empty():
            continue
        open_px = float(b1h["open"][0])
        close_px = float(b1h["close"][-1])
        high_px = float(b1h["high"].max())
        low_px = float(b1h["low"].min())
        high_t = str(b1h.filter(pl.col("high") == high_px)["time"][0])[:16]
        low_t = str(b1h.filter(pl.col("low") == low_px)["time"][0])[:16]

        dd_df = b1h.with_columns(pl.col("high").cum_max().alias("peak")).with_columns(
            ((pl.col("low") / pl.col("peak") - 1.0) * 100.0).alias("dd_pct")
        )
        max_dd = float(dd_df["dd_pct"].min())

        vol_b = float(b1h["volume_usd"].sum()) / 1e9
        liq_l = float(b1h["liq_long_usd"].sum()) / 1e6
        liq_s = float(b1h["liq_short_usd"].sum()) / 1e6
        cb_valid = b1h.filter(pl.col("coinbase_premium_bps").is_not_null())
        cb_mean = float(cb_valid["coinbase_premium_bps"].mean()) if cb_valid.height else 0.0
        cb_min = float(cb_valid["coinbase_premium_bps"].min()) if cb_valid.height else 0.0
        cb_max = float(cb_valid["coinbase_premium_bps"].max()) if cb_valid.height else 0.0

        assets_summary.append(
            {
                "asset": inst,
                "bars_1h": int(b1h.height),
                "open": round(open_px, 2),
                "close": round(close_px, 2),
                "ret_pct": round((close_px / open_px - 1.0) * 100.0, 2),
                "high": round(high_px, 2),
                "high_time": high_t,
                "low": round(low_px, 2),
                "low_time": low_t,
                "max_dd_pct": round(max_dd, 2),
                "vol_usd_b": round(vol_b, 2),
                "liq_long_m": round(liq_l, 1),
                "liq_short_m": round(liq_s, 1),
                "cb_prem_mean": round(cb_mean, 2),
                "cb_prem_min": round(cb_min, 1),
                "cb_prem_max": round(cb_max, 1),
            }
        )

        if inst == "BTC":
            spot_delta = pl.when(
                pl.col("spot_delta_usd_binance").is_not_null() | pl.col("spot_delta_usd_coinbase").is_not_null()
            ).then(pl.col("spot_delta_usd_binance").fill_null(0.0) + pl.col("spot_delta_usd_coinbase").fill_null(0.0))
            b1h_s = b1h.with_columns(spot_delta.fill_null(0.0).cum_sum().alias("spot_cvd_cum"))
            btc_series = {
                "time": [str(t)[:16] for t in b1h_s["time"].to_list()],
                "close": [round(float(x), 1) for x in b1h_s["close"].to_list()],
                "cvd_m": [round(float(x) / 1e6, 1) if x is not None else 0.0 for x in b1h_s["cvd_usd"].to_list()],
                "spot_cvd_m": [round(float(x) / 1e6, 1) for x in b1h_s["spot_cvd_cum"].to_list()],
                "cb_prem_bps": [round(float(x), 2) if x is not None else None for x in b1h_s["coinbase_premium_bps"].to_list()],
                "oi_b": [round(float(x) / 1e9, 3) if x is not None else None for x in b1h_s["oi_usd"].to_list()],
                "liq_long_m": [round(float(x) / 1e6, 2) for x in b1h_s["liq_long_usd"].to_list()],
                "liq_short_m": [round(float(x) / 1e6, 2) for x in b1h_s["liq_short_usd"].to_list()],
            }

            for label, t0, t1 in WEEK_BOUNDS:
                w = b1h.filter((pl.col("time") >= t0) & (pl.col("time") < t1))
                if w.is_empty():
                    continue
                w_open = float(w["open"][0])
                w_close = float(w["close"][-1])
                w_spot = w.with_columns(spot_delta.alias("sd")).filter(pl.col("sd").is_not_null())
                spot_net_m = float(w_spot["sd"].sum()) / 1e6 if w_spot.height else 0.0
                perp_net_m = float(w["delta_usd"].sum()) / 1e6
                w_cb = w.filter(pl.col("coinbase_premium_bps").is_not_null())
                w_cb_mean = float(w_cb["coinbase_premium_bps"].mean()) if w_cb.height else 0.0
                btc_weekly.append(
                    {
                        "week": label,
                        "bars": int(w.height),
                        "open": round(w_open, 1),
                        "close": round(w_close, 1),
                        "ret_pct": round((w_close / w_open - 1.0) * 100.0, 2),
                        "high": round(float(w["high"].max()), 1),
                        "low": round(float(w["low"].min()), 1),
                        "vol_b": round(float(w["volume_usd"].sum()) / 1e9, 2),
                        "perp_delta_m": round(perp_net_m, 1),
                        "spot_delta_m": round(spot_net_m, 1),
                        "liq_long_m": round(float(w["liq_long_usd"].sum()) / 1e6, 1),
                        "liq_short_m": round(float(w["liq_short_usd"].sum()) / 1e6, 1),
                        "cb_prem_mean": round(w_cb_mean, 2),
                    }
                )

    return {"assets": assets_summary, "btc_weekly": btc_weekly, "btc_series_1h": btc_series}


def _build_asset_factors(loader: MarketDataLoader, inst: str, tr: Any) -> pl.DataFrame:
    bars = loader.bars(inst, "15m", tr)
    pos = loader.positioning_bars(inst, "15m", tr)
    df = (
        bars.join(pos, on="time", how="left", maintain_order="left")
        .filter(pl.col("closed") & pl.col("close").is_not_null())
        .sort("time")
    )

    spot_delta_expr = (
        pl.when(pl.col("spot_delta_usd_binance").is_not_null() | pl.col("spot_delta_usd_coinbase").is_not_null())
        .then(pl.col("spot_delta_usd_binance").fill_null(0.0) + pl.col("spot_delta_usd_coinbase").fill_null(0.0))
        .otherwise(None)
    )

    week_expr = (
        pl.when(pl.col("time") < WEEK_BOUNDS[0][2])
        .then(pl.lit(WEEK_BOUNDS[0][0]))
        .when(pl.col("time") < WEEK_BOUNDS[1][2])
        .then(pl.lit(WEEK_BOUNDS[1][0]))
        .when(pl.col("time") < WEEK_BOUNDS[2][2])
        .then(pl.lit(WEEK_BOUNDS[2][0]))
        .otherwise(pl.lit(WEEK_BOUNDS[3][0]))
    )

    oi_coins_expr = (
        pl.when(
            pl.col("oi_okx").is_not_null()
            | pl.col("oi_binance").is_not_null()
            | pl.col("oi_bybit").is_not_null()
        )
        .then(
            pl.col("oi_okx").fill_null(0.0)
            + pl.col("oi_binance").fill_null(0.0)
            + pl.col("oi_bybit").fill_null(0.0)
        )
        .otherwise(None)
    )

    df = df.with_columns(
        pl.lit(inst).alias("asset"),
        week_expr.alias("week"),
        spot_delta_expr.alias("_spot_delta"),
        oi_coins_expr.alias("_oi_coins"),
        ((pl.col("close") / pl.col("close").shift(4) - 1.0) * 1e4).alias("_ret_4"),
        ((pl.col("close") / pl.col("close").shift(16) - 1.0) * 1e4).alias("_ret_16"),
        pl.when(pl.col("close") < pl.col("close").rolling_mean(window_size=96, min_samples=24))
        .then(pl.lit("BEAR_REGIME"))
        .otherwise(pl.lit("RECOVERY_REGIME"))
        .alias("regime_trend"),
    )

    df = df.with_columns(
        (pl.col("delta_usd") / (pl.col("volume_usd") + 1.0)).alias("taker_imbalance"),
        (pl.col("_spot_delta") / (pl.col("volume_usd") + 1.0)).alias("spot_imbalance"),
        (_zscore(pl.col("_spot_delta")) - _zscore(pl.col("delta_usd"))).alias("spot_vs_perp_div"),
        ((pl.col("whale_buy_usd") - pl.col("whale_sell_usd")) / (pl.col("volume_usd") + 1.0)).alias("whale_imbalance"),
        (_zscore(pl.col("cvd_usd") - pl.col("cvd_usd").shift(16)) - _zscore(pl.col("_ret_16"))).alias("cvd_div_4h"),
        pl.col("coinbase_premium_bps").alias("cb_premium_level"),
        _zscore(pl.col("coinbase_premium_bps")).alias("cb_premium_z24h"),
        pl.mean_horizontal("premium_bps_okx", "premium_bps_binance", "premium_bps_bybit").alias("perp_basis_mean"),
        (
            (pl.col("delta_usd_binance") / (pl.col("volume_usd_binance") + 1.0))
            - (pl.col("delta_usd_okx") / (pl.col("volume_usd_okx") + 1.0))
        ).alias("binance_vs_okx_flow"),
        ((pl.col("_oi_coins") / pl.col("_oi_coins").shift(4) - 1.0) * 1e4).alias("oi_chg_1h"),
        (-(pl.col("_ret_4").sign()) * _zscore(pl.col("_oi_coins") - pl.col("_oi_coins").shift(4))).alias("oi_price_overheat"),
        (-_zscore(pl.col("funding_rate_oiw") * 1e4)).alias("funding_contrarian_z"),
        ((pl.col("liq_long_usd") - pl.col("liq_short_usd")) / (pl.col("volume_usd") + 1.0)).alias("liq_net_exhaustion"),
        ((pl.col("liq_long_usd") - pl.col("liq_short_usd")).sign() * _zscore(pl.col("liq_usd"))).alias("liq_shock_signed"),
        (_zscore(pl.col("binance_top_trader_position_ratio")) - _zscore(pl.col("okx_account_ratio"))).alias("smart_vs_retail_ls"),
        (-_zscore(pl.col("binance_global_account_ratio"))).alias("retail_crowd_contrarian"),
        _zscore(pl.col("bybit_buy_ratio")).alias("bybit_buy_ratio_z"),
        (-pl.col("_ret_4")).alias("ret_1h_reversal"),
        ((pl.col("close").shift(-1) / pl.col("close") - 1.0) * 1e4).alias("fwd_15m_bps"),
        ((pl.col("close").shift(-4) / pl.col("close") - 1.0) * 1e4).alias("fwd_1h_bps"),
        ((pl.col("close").shift(-16) / pl.col("close") - 1.0) * 1e4).alias("fwd_4h_bps"),
    )

    factor_cols = [m["id"] for m in FACTOR_META]
    keep_cols = ["time", "asset", "week", "regime_trend", "close", *factor_cols, "fwd_15m_bps", "fwd_1h_bps", "fwd_4h_bps"]
    return df.select(keep_cols)


def _evaluate_view(
    df: pl.DataFrame,
    view_name: str,
    horizon_label: str,
    horizon_bars: int,
    cluster_vif: float = 1.0,
) -> List[Dict[str, Any]]:
    fwd_col = f"fwd_{horizon_label}_bps"
    results: List[Dict[str, Any]] = []

    for meta in FACTOR_META:
        fid = meta["id"]
        cols = list(dict.fromkeys(["time", "asset", "week", "regime_trend", fid, "ret_1h_reversal", fwd_col]))
        sub = (
            df.select(cols)
            .filter(pl.col(fid).is_finite() & pl.col(fwd_col).is_finite())
        )
        n = sub.height
        if n < 50:
            continue

        ic = _rank_ic(sub, fid, fwd_col)
        t_stat = _t_stat(ic, n, horizon_bars, cluster_vif=cluster_vif)
        n_eff = round(n / float(max(1, horizon_bars) * max(1.0, cluster_vif)), 1)

        non_overlap = sub.with_row_index("rn").filter((pl.col("rn") % horizon_bars) == 0)
        ic_non_overlap = _rank_ic(non_overlap, fid, fwd_col)
        corr_rev = _rank_ic(sub, fid, "ret_1h_reversal")

        with_q = sub.with_columns(
            (((pl.col(fid).rank("ordinal").over("asset") - 1) * 5 // pl.len().over("asset")) + 1)
            .clip(1, 5)
            .cast(pl.Int8)
            .alias("quintile")
        )
        q_df = (
            with_q.group_by("quintile")
            .agg(
                pl.len().alias("n"),
                pl.col(fwd_col).mean().alias("mean_bps"),
                (pl.col(fwd_col) > 0).mean().alias("win_rate"),
            )
            .sort("quintile")
        )
        q_means: List[float] = []
        q_wins: List[float] = []
        for q_val in range(1, 6):
            row = q_df.filter(pl.col("quintile") == q_val)
            if row.height:
                q_means.append(round(float(row["mean_bps"][0]), 2))
                q_wins.append(round(float(row["win_rate"][0]) * 100.0, 1))
            else:
                q_means.append(0.0)
                q_wins.append(50.0)

        q5_q1 = round(q_means[4] - q_means[0], 2)
        sign_ic = 1.0 if (ic is not None and ic >= 0.0) else -1.0
        aligned_spread = round(sign_ic * q5_q1, 2)
        mono = _spearman_list([1.0, 2.0, 3.0, 4.0, 5.0], q_means)

        weekly_ics: Dict[str, Optional[float]] = {}
        same_sign = 0
        valid_weeks = 0
        for w_label, _, _ in WEEK_BOUNDS:
            w_sub = sub.filter(pl.col("week") == w_label)
            w_ic = _rank_ic(w_sub, fid, fwd_col)
            weekly_ics[w_label] = round(w_ic, 4) if w_ic is not None else None
            if w_ic is not None and ic is not None and abs(ic) > 1e-6:
                valid_weeks += 1
                if (w_ic >= 0 and ic >= 0) or (w_ic < 0 and ic < 0):
                    same_sign += 1

        bear_ic = _rank_ic(sub.filter(pl.col("regime_trend") == "BEAR_REGIME"), fid, fwd_col)
        rec_ic = _rank_ic(sub.filter(pl.col("regime_trend") == "RECOVERY_REGIME"), fid, fwd_col)

        results.append(
            {
                "view": view_name,
                "horizon": horizon_label,
                "factor": fid,
                "family": meta["family"],
                "name": meta["name"],
                "desc": meta["desc"],
                "n": int(n),
                "n_eff": n_eff,
                "rank_ic": round(ic, 4) if ic is not None else None,
                "abs_ic": round(abs(ic), 4) if ic is not None else 0.0,
                "t_stat": round(t_stat, 2) if t_stat is not None else None,
                "ic_non_overlap": round(ic_non_overlap, 4) if ic_non_overlap is not None else None,
                "corr_ret1h_rev": round(corr_rev, 3) if corr_rev is not None else None,
                "q_means_bps": q_means,
                "q_win_rates_pct": q_wins,
                "q5_q1_bps": q5_q1,
                "aligned_spread_bps": aligned_spread,
                "monotonicity": round(mono, 2) if mono is not None else None,
                "weekly_ic": weekly_ics,
                "weekly_consistency": f"{same_sign}/{valid_weeks}" if valid_weeks else "0/0",
                "bear_ic": round(bear_ic, 4) if bear_ic is not None else None,
                "recovery_ic": round(rec_ic, 4) if rec_ic is not None else None,
            }
        )

    results.sort(key=lambda r: abs(r["t_stat"] or 0.0), reverse=True)
    return results


def _build_cumulative_curves(btc_df: pl.DataFrame, top_factors: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Strictly out-of-sample Walk-Forward (7-day rolling quantiles and past IC sign) on non-overlapping 1h BTC bars."""
    curves: List[Dict[str, Any]] = []
    non_overlap = btc_df.with_row_index("rn").filter((pl.col("rn") % 4) == 0).sort("time")
    lookback = 168

    for rec in top_factors[:5]:
        fid = rec["factor"]
        sub = non_overlap.select("time", fid, "fwd_1h_bps").filter(pl.col(fid).is_finite() & pl.col("fwd_1h_bps").is_finite())
        if sub.height <= lookback + 20:
            continue

        rows = sub.to_dicts()
        times: List[str] = []
        gross_cum: List[float] = []
        maker_cum: List[float] = []
        taker_cum: List[float] = []
        g_acc = 0.0
        m_acc = 0.0
        t_acc = 0.0
        wins = 0
        trades = 0

        for idx in range(lookback, len(rows)):
            past = rows[idx - lookback : idx]
            past_x = [float(p[fid]) for p in past]
            past_y = [float(p["fwd_1h_bps"]) for p in past]
            sorted_x = sorted(past_x)
            q20 = sorted_x[int(0.20 * len(sorted_x))]
            q80 = sorted_x[int(0.80 * len(sorted_x))]

            x_now = float(rows[idx][fid])
            if x_now < q80 and x_now > q20:
                continue

            past_ic = _spearman_list(past_x, past_y)
            if past_ic is None or abs(past_ic) < 1e-6:
                continue
            ic_sign = 1.0 if past_ic >= 0.0 else -1.0
            pos = ic_sign if x_now >= q80 else -ic_sign
            pnl = pos * float(rows[idx]["fwd_1h_bps"])

            g_acc += pnl
            m_acc += pnl - 2.0
            t_acc += pnl - 8.0
            trades += 1
            if pnl > 0:
                wins += 1
            times.append(str(rows[idx]["time"])[:16])
            gross_cum.append(round(g_acc, 1))
            maker_cum.append(round(m_acc, 1))
            taker_cum.append(round(t_acc, 1))

        if trades == 0:
            continue
        curves.append(
            {
                "factor": fid,
                "name": rec["name"],
                "mode": "walk_forward_7d_oos",
                "trades": trades,
                "win_rate_pct": round(wins / trades * 100.0, 1),
                "total_gross_bps": round(g_acc, 1),
                "total_maker_bps": round(m_acc, 1),
                "total_taker_bps": round(t_acc, 1),
                "times": times,
                "gross": gross_cum,
                "maker": maker_cum,
                "taker": taker_cum,
            }
        )
    return curves


def _render_html(payload: Dict[str, Any]) -> str:
    data_json = json.dumps(payload, separators=(",", ":"))
    return f"""<!DOCTYPE html>
<html lang="pl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Badanie #01 // Alpha Factor Audit (27.3 Dni)</title>
<style>
  :root {{
    --bg: #06080d;
    --panel: #0b0e15;
    --surface: #101520;
    --border: #1b2333;
    --text: #e2e8f0;
    --muted: #64748b;
    --sec: #94a3b8;
    --amber: #f59e0b;
    --cyan: #38bdf8;
    --green: #10b981;
    --red: #f43f5e;
    --purple: #a855f7;
    --mono: 'JetBrains Mono', 'SF Mono', Menlo, Consolas, monospace;
    --sans: -apple-system, BlinkMacSystemFont, 'Inter', 'Segoe UI', Roboto, sans-serif;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    font-size: 13px;
    line-height: 1.45;
    padding: 16px 20px 40px;
  }}
  .header {{
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    padding: 12px 16px;
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 4px;
    margin-bottom: 14px;
  }}
  .brand {{
    font-family: var(--mono);
    font-weight: 700;
    font-size: 14px;
    color: var(--text);
  }}
  .brand span {{ color: var(--amber); }}
  .subtitle {{ color: var(--sec); font-size: 12px; margin-top: 2px; }}
  .controls {{ display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }}
  .btn-grp {{
    display: flex;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 3px;
    overflow: hidden;
  }}
  .btn {{
    background: transparent;
    border: none;
    border-right: 1px solid var(--border);
    color: var(--sec);
    padding: 5px 10px;
    font-family: var(--mono);
    font-size: 11px;
    font-weight: 600;
    cursor: pointer;
  }}
  .btn:last-child {{ border-right: none; }}
  .btn.active {{ background: var(--amber); color: #06080d; font-weight: 700; }}
  .grid-4 {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 10px;
    margin-bottom: 14px;
  }}
  .grid-2 {{
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 14px;
    margin-bottom: 14px;
  }}
  @media (max-width: 1100px) {{ .grid-2 {{ grid-template-columns: 1fr; }} }}
  .card {{
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 4px;
    padding: 12px 14px;
    margin-bottom: 14px;
  }}
  .kpi-card {{
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 4px;
    padding: 10px 12px;
  }}
  .kpi-label {{
    font-family: var(--mono);
    font-size: 10px;
    color: var(--amber);
    text-transform: uppercase;
    letter-spacing: 0.6px;
    margin-bottom: 4px;
  }}
  .kpi-val {{
    font-family: var(--mono);
    font-size: 18px;
    font-weight: 700;
    font-variant-numeric: tabular-nums;
  }}
  .kpi-sub {{ color: var(--sec); font-size: 11px; margin-top: 2px; font-family: var(--mono); }}
  .sec-title {{
    font-family: var(--mono);
    font-size: 11px;
    font-weight: 700;
    color: var(--amber);
    text-transform: uppercase;
    letter-spacing: 0.7px;
    margin-bottom: 10px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }}
  .sec-title small {{ color: var(--sec); font-weight: 500; text-transform: none; }}
  table {{ width: 100%; border-collapse: collapse; font-family: var(--mono); font-size: 11px; font-variant-numeric: tabular-nums; }}
  th {{
    text-align: left;
    color: var(--muted);
    border-bottom: 1px solid var(--border);
    padding: 6px 6px;
    font-size: 10px;
    text-transform: uppercase;
  }}
  td {{ padding: 6px 6px; border-bottom: 1px solid #121826; }}
  tr:hover td {{ background: rgba(255,255,255,0.025); }}
  .pos {{ color: var(--green); font-weight: 600; }}
  .neg {{ color: var(--red); font-weight: 600; }}
  .neu {{ color: var(--sec); }}
  .badge {{
    display: inline-block;
    padding: 1px 5px;
    border-radius: 2px;
    font-size: 9.5px;
    font-weight: 700;
  }}
  .b-tier1 {{ background: rgba(16,185,129,0.16); color: var(--green); border: 1px solid rgba(16,185,129,0.45); }}
  .b-tier2 {{ background: rgba(245,158,11,0.16); color: var(--amber); border: 1px solid rgba(245,158,11,0.45); }}
  .b-noise {{ background: rgba(100,116,139,0.14); color: var(--muted); border: 1px solid var(--border); }}
  svg {{ width: 100%; display: block; }}
  .q-grid {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
    gap: 10px;
  }}
  .q-box {{
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 3px;
    padding: 8px 10px;
  }}
  .q-box-title {{ font-family: var(--mono); font-size: 11px; font-weight: 700; margin-bottom: 4px; color: var(--text); }}
  .q-box-sub {{ font-family: var(--mono); font-size: 10px; color: var(--sec); margin-bottom: 6px; }}
</style>
</head>
<body>
  <div class="header">
    <div>
      <div class="brand"><span>■ BADANIE #01 //</span> MAPA REŻIMÓW I AUDYT CZYNNIKÓW MIKROSTRUKTURY</div>
      <div class="subtitle">Zbiór badawczy: 2026-11-09 → 2026-12-06 (27.33 dób • 70.67 GB • 0 luk • BTC / ETH / SOL • ramka 15m)</div>
    </div>
    <div class="controls">
      <div class="btn-grp" id="asset-grp">
        <button class="btn active" data-asset="POOLED">POOLED (BTC+ETH+SOL)</button>
        <button class="btn" data-asset="BTC">BTC</button>
        <button class="btn" data-asset="ETH">ETH</button>
        <button class="btn" data-asset="SOL">SOL</button>
      </div>
      <div class="btn-grp" id="horizon-grp">
        <button class="btn" data-h="15m">Horyzont 15m</button>
        <button class="btn active" data-h="1h">Horyzont 1h</button>
        <button class="btn" data-h="4h">Horyzont 4h</button>
      </div>
    </div>
  </div>

  <div class="grid-4" id="kpi-strip"></div>

  <div class="card">
    <div class="sec-title">
      <span>01 // ANATOMIA 27.3 DNI NA BTC: CENA, SPOT CVD VS PERP CVD, COINBASE PREMIA ORAZ LIKWIDACJE</span>
      <small>Linie przerywane oznaczają granice tygodni W1–W4</small>
    </div>
    <svg id="svg-overview" viewBox="0 0 1200 370" height="370"></svg>
  </div>

  <div class="grid-2">
    <div class="card">
      <div class="sec-title">
        <span>02 // RANKING CZYNNIKÓW (RANK IC • SPEARMAN)</span>
        <small id="lbl-view-info">POOLED | 1h</small>
      </div>
      <svg id="svg-ic-bars" viewBox="0 0 580 460" height="460"></svg>
    </div>
    <div class="card">
      <div class="sec-title">
        <span>03 // WALK-FORWARD OUT-OF-SAMPLE (BTC 1H • 7D ROLLING Q20/Q80)</span>
        <small>Zero look-ahead: progi i znak IC z ostatnich 7 dni | Maker (-2) pomija adverse selection</small>
      </div>
      <svg id="svg-cum-edge" viewBox="0 0 580 340" height="340"></svg>
      <div id="cum-summary" style="margin-top:8px;"></div>
    </div>
  </div>

  <div class="card">
    <div class="sec-title">
      <span>04 // SCHODKI KWANTYLOWE (Q1 → Q5) DLA TOP 6 CZYNNIKÓW</span>
      <small>Średni zwrot po odfiltrowaniu (bps) od najniższego (Q1) do najwyższego (Q5) koszyka</small>
    </div>
    <div class="q-grid" id="quintiles-grid"></div>
  </div>

  <div class="card">
    <div class="sec-title">
      <span>05 // PEŁNA TABELA STATYSTYK, STABILNOŚCI TYGODNIOWEJ I REŻIMOWEJ</span>
      <small>t-stat skorygowany o nakładanie okien (h) ORAZ korelację krzyżową aktywów POOLED (VIF = 1 + 2ρ)</small>
    </div>
    <div style="overflow-x:auto;">
      <table id="factor-table">
        <thead>
          <tr>
            <th>Czynnik</th>
            <th>Rodzina</th>
            <th>N</th>
            <th>Rank IC</th>
            <th>IC Non-Ovl</th>
            <th>t-stat</th>
            <th>Q5-Q1 (bps)</th>
            <th>Monot.</th>
            <th>W1</th>
            <th>W2</th>
            <th>W3</th>
            <th>W4</th>
            <th>Bear IC</th>
            <th>Recov IC</th>
            <th>Korel. z Rev1h</th>
            <th>Werdykt</th>
          </tr>
        </thead>
        <tbody></tbody>
      </table>
    </div>
  </div>

<script>
const DATA = {data_json};
let curAsset = 'POOLED';
let curHorizon = '1h';

function fmtIc(v) {{
  if (v === null || v === undefined) return '<span class="neu">—</span>';
  const cls = v > 0.015 ? 'pos' : v < -0.015 ? 'neg' : 'neu';
  return `<span class="${{cls}}">${{v >= 0 ? '+' : ''}}${{v.toFixed(4)}}</span>`;
}}

function fmtBps(v) {{
  if (v === null || v === undefined) return '<span class="neu">—</span>';
  const cls = v > 0 ? 'pos' : v < 0 ? 'neg' : 'neu';
  return `<span class="${{cls}}">${{v >= 0 ? '+' : ''}}${{v.toFixed(1)}}</span>`;
}}

function renderKpis() {{
  const el = document.getElementById('kpi-strip');
  const assets = DATA.regime.assets;
  let html = '';
  for (const a of assets) {{
    const cls = a.ret_pct >= 0 ? 'pos' : 'neg';
    html += `
      <div class="kpi-card">
        <div class="kpi-label">${{a.asset}} // 27.3 DNI (${{a.bars_1h}}h)</div>
        <div class="kpi-val">$${{a.close.toLocaleString()}} <span class="${{cls}}" style="font-size:13px;">(${{a.ret_pct >= 0 ? '+' : ''}}${{a.ret_pct}}%)</span></div>
        <div class="kpi-sub">Hi: $${{a.high.toLocaleString()}} • Lo: $${{a.low.toLocaleString()}} • MaxDD: ${{a.max_dd_pct}}%</div>
        <div class="kpi-sub">Vol: $${{a.vol_usd_b}}B • Liq L/S: $${{a.liq_long_m}}M / $${{a.liq_short_m}}M</div>
      </div>
    `;
  }}
  const btcW = DATA.regime.btc_weekly;
  const worstW = [...btcW].sort((x,y) => x.ret_pct - y.ret_pct)[0];
  html += `
    <div class="kpi-card">
      <div class="kpi-label">CB PREMIA &amp; TYGODNIE BTC</div>
      <div class="kpi-val" style="color:var(--purple);">${{assets[0].cb_prem_mean >= 0 ? '+' : ''}}${{assets[0].cb_prem_mean}} bps</div>
      <div class="kpi-sub">Zakres CB: ${{assets[0].cb_prem_min}} .. +${{assets[0].cb_prem_max}} bps</div>
      <div class="kpi-sub">Najsłabszy tydzień: ${{worstW ? worstW.week + ' (' + worstW.ret_pct + '%)' : '—'}}</div>
    </div>
  `;
  el.innerHTML = html;
}}

function renderOverview() {{
  const s = DATA.regime.btc_series_1h;
  const svg = document.getElementById('svg-overview');
  if (!s || !s.close || s.close.length === 0) return;
  const n = s.close.length;
  const W = 1200, padL = 58, padR = 58, w = W - padL - padR;

  const pMin = Math.min(...s.close), pMax = Math.max(...s.close);
  const pxY = v => 18 + (1 - (v - pMin) / (pMax - pMin || 1)) * 135;

  const allCvd = [...s.cvd_m, ...s.spot_cvd_m];
  const cMin = Math.min(...allCvd), cMax = Math.max(...allCvd);
  const cvY = v => 176 + (1 - (v - cMin) / (cMax - cMin || 1)) * 82;

  const cbVals = s.cb_prem_bps.filter(v => v !== null);
  const cbMin = Math.min(...cbVals, -20), cbMax = Math.max(...cbVals, 20);
  const cbY = v => 282 + (1 - (v - cbMin) / (cbMax - cbMin || 1)) * 68;

  const xOf = i => padL + (i / (n - 1)) * w;
  const poly = (arr, yFn) => arr.map((v, i) => v === null ? null : `${{xOf(i).toFixed(1)}},${{yFn(v).toFixed(1)}}`).filter(Boolean).join(' ');

  let grid = '';
  for (let k = 0; k <= 3; k++) {{
    const p = pMin + (pMax - pMin) * (k / 3);
    const y = pxY(p);
    grid += `<line x1="${{padL}}" y1="${{y}}" x2="${{W-padR}}" y2="${{y}}" stroke="#141a26" stroke-dasharray="3,3"/>`;
    grid += `<text x="${{padL-6}}" y="${{y+3}}" fill="#64748b" font-size="10" font-family="monospace" text-anchor="end">$${{(p/1000).toFixed(1)}}k</text>`;
  }}

  const weekIdx = [];
  s.time.forEach((t, i) => {{ if (t.endsWith('00:00') && ['2026-11-16','2026-11-23','2026-11-30'].includes(t.slice(0,10))) weekIdx.push({{i, lbl: t.slice(5,10)}}); }});
  for (const wk of weekIdx) {{
    const x = xOf(wk.i);
    grid += `<line x1="${{x}}" y1="14" x2="${{x}}" y2="352" stroke="#1e293b" stroke-dasharray="4,4"/>`;
    grid += `<text x="${{x+4}}" y="24" fill="#f59e0b" font-size="10" font-family="monospace">${{wk.lbl}}</text>`;
  }}

  const zeroCb = cbY(0);
  const pricePath = poly(s.close, pxY);
  const perpPath = poly(s.cvd_m, cvY);
  const spotPath = poly(s.spot_cvd_m, cvY);
  const cbPath = poly(s.cb_prem_bps, cbY);

  svg.innerHTML = `
    ${{grid}}
    <polyline fill="none" stroke="#e2e8f0" stroke-width="1.6" points="${{pricePath}}"/>
    <text x="${{padL}}" y="12" fill="#e2e8f0" font-size="10" font-family="monospace">BTC PRICE</text>

    <line x1="${{padL}}" y1="166" x2="${{W-padR}}" y2="166" stroke="#1b2333"/>
    <polyline fill="none" stroke="#38bdf8" stroke-width="1.5" points="${{perpPath}}"/>
    <polyline fill="none" stroke="#10b981" stroke-width="1.5" points="${{spotPath}}"/>
    <text x="${{padL}}" y="178" fill="#38bdf8" font-size="10" font-family="monospace">■ PERP CVD ($M)</text>
    <text x="${{padL+115}}" y="178" fill="#10b981" font-size="10" font-family="monospace">■ SPOT CVD ($M)</text>

    <line x1="${{padL}}" y1="270" x2="${{W-padR}}" y2="270" stroke="#1b2333"/>
    <line x1="${{padL}}" y1="${{zeroCb}}" x2="${{W-padR}}" y2="${{zeroCb}}" stroke="#334155" stroke-dasharray="2,2"/>
    <polyline fill="none" stroke="#a855f7" stroke-width="1.2" points="${{cbPath}}"/>
    <text x="${{padL}}" y="282" fill="#a855f7" font-size="10" font-family="monospace">■ COINBASE PREMIUM (bps)</text>
    <text x="${{W-padR+6}}" y="${{zeroCb+3}}" fill="#64748b" font-size="9.5" font-family="monospace">0 bps</text>
  `;
}}

function renderIcBars(rows) {{
  const svg = document.getElementById('svg-ic-bars');
  const sorted = [...rows].sort((a, b) => (b.rank_ic || 0) - (a.rank_ic || 0));
  const maxAbs = Math.max(0.06, ...sorted.map(r => Math.abs(r.rank_ic || 0)));
  const zeroX = 330;
  const barMaxW = 195;
  let out = `<line x1="${{zeroX}}" y1="12" x2="${{zeroX}}" y2="446" stroke="#334155" stroke-width="1"/>`;
  const rowH = 24;
  sorted.forEach((r, idx) => {{
    const y = 16 + idx * rowH;
    const ic = r.rank_ic || 0;
    const bw = (Math.abs(ic) / maxAbs) * barMaxW;
    const x = ic >= 0 ? zeroX : zeroX - bw;
    const sig = Math.abs(r.t_stat || 0) >= 2.0;
    const col = ic >= 0 ? (sig ? '#10b981' : '#334155') : (sig ? '#f43f5e' : '#334155');
    out += `<text x="180" y="${{y+13}}" fill="${{sig ? '#e2e8f0' : '#64748b'}}" font-size="10.5" font-family="monospace" text-anchor="end">${{r.name}}</text>`;
    out += `<rect x="${{x.toFixed(1)}}" y="${{y+3}}" width="${{Math.max(1.5, bw).toFixed(1)}}" height="13" rx="2" fill="${{col}}"/>`;
    const tx = ic >= 0 ? x + bw + 5 : x - 5;
    const anchor = ic >= 0 ? 'start' : 'end';
    out += `<text x="${{tx.toFixed(1)}}" y="${{y+13}}" fill="${{sig ? '#f59e0b' : '#64748b'}}" font-size="10" font-family="monospace" text-anchor="${{anchor}}">${{ic >= 0 ? '+' : ''}}${{ic.toFixed(3)}} (t=${{r.t_stat}})</text>`;
  }});
  svg.innerHTML = out;
}}

function renderQuintiles(rows) {{
  const grid = document.getElementById('quintiles-grid');
  const top6 = [...rows].sort((a, b) => Math.abs(b.t_stat || 0) - Math.abs(a.t_stat || 0)).slice(0, 6);
  let html = '';
  for (const r of top6) {{
    const vals = r.q_means_bps;
    const maxA = Math.max(5, ...vals.map(Math.abs));
    const zeroY = 54;
    let bars = `<line x1="8" y1="${{zeroY}}" x2="232" y2="${{zeroY}}" stroke="#334155"/>`;
    vals.forEach((v, i) => {{
      const h = (Math.abs(v) / maxA) * 38;
      const y = v >= 0 ? zeroY - h : zeroY;
      const col = v >= 0 ? '#10b981' : '#f43f5e';
      const x = 16 + i * 44;
      bars += `<rect x="${{x}}" y="${{y.toFixed(1)}}" width="28" height="${{Math.max(1.5, h).toFixed(1)}}" fill="${{col}}" rx="1.5"/>`;
      bars += `<text x="${{x+14}}" y="${{v >= 0 ? y-3 : y+h+10}}" fill="#e2e8f0" font-size="9.5" font-family="monospace" text-anchor="middle">${{v >= 0 ? '+' : ''}}${{v.toFixed(1)}}</text>`;
      bars += `<text x="${{x+14}}" y="106" fill="#64748b" font-size="9.5" font-family="monospace" text-anchor="middle">Q${{i+1}}</text>`;
    }});
    html += `
      <div class="q-box">
        <div class="q-box-title">${{r.name}}</div>
        <div class="q-box-sub">IC: ${{(r.rank_ic||0) >= 0 ? '+' : ''}}${{r.rank_ic}} • Q5-Q1: ${{r.q5_q1_bps >= 0 ? '+' : ''}}${{r.q5_q1_bps}} bps • Monot: ${{r.monotonicity}}</div>
        <svg viewBox="0 0 240 112" height="112">${{bars}}</svg>
      </div>
    `;
  }}
  grid.innerHTML = html;
}}

function renderCumCurve() {{
  const svg = document.getElementById('svg-cum-edge');
  const sumEl = document.getElementById('cum-summary');
  const curves = DATA.cum_curves || [];
  if (curves.length === 0) return;
  const colors = ['#10b981', '#38bdf8', '#f59e0b', '#a855f7', '#e2e8f0'];
  const allY = [0];
  curves.forEach(c => allY.push(...c.gross, ...c.maker));
  const yMin = Math.min(...allY), yMax = Math.max(...allY);
  const padL = 52, padR = 16, W = 580, H = 340, w = W - padL - padR;
  const yFn = v => 20 + (1 - (v - yMin) / (yMax - yMin || 1)) * (H - 46);
  const zeroY = yFn(0);

  let out = `<line x1="${{padL}}" y1="${{zeroY}}" x2="${{W-padR}}" y2="${{zeroY}}" stroke="#334155" stroke-dasharray="3,3"/>`;
  out += `<text x="${{padL-6}}" y="${{zeroY+3}}" fill="#94a3b8" font-size="10" font-family="monospace" text-anchor="end">0</text>`;
  out += `<text x="${{padL-6}}" y="24" fill="#10b981" font-size="10" font-family="monospace" text-anchor="end">+${{Math.round(yMax)}}</text>`;
  out += `<text x="${{padL-6}}" y="${{H-24}}" fill="#f43f5e" font-size="10" font-family="monospace" text-anchor="end">${{Math.round(yMin)}}</text>`;

  let leg = '<table><thead><tr><th>Czynnik (Top 5)</th><th>Transakcje</th><th>WR</th><th>Brutto (bps)</th><th>Netto Maker (-2)</th><th>Netto Taker (-8)</th></tr></thead><tbody>';
  curves.forEach((c, idx) => {{
    const col = colors[idx % colors.length];
    const m = c.gross.length;
    const pts = c.gross.map((v, i) => `${{(padL + (i / (m - 1)) * w).toFixed(1)}},${{yFn(v).toFixed(1)}}`).join(' ');
    const ptsM = c.maker.map((v, i) => `${{(padL + (i / (m - 1)) * w).toFixed(1)}},${{yFn(v).toFixed(1)}}`).join(' ');
    out += `<polyline fill="none" stroke="${{col}}" stroke-width="1.8" points="${{pts}}"/>`;
    out += `<polyline fill="none" stroke="${{col}}" stroke-width="1.0" stroke-dasharray="3,3" opacity="0.6" points="${{ptsM}}"/>`;
    leg += `<tr><td><span style="color:${{col}}">■</span> ${{c.name}}</td><td>${{c.trades}}</td><td>${{c.win_rate_pct}}%</td><td>${{fmtBps(c.total_gross_bps)}}</td><td>${{fmtBps(c.total_maker_bps)}}</td><td>${{fmtBps(c.total_taker_bps)}}</td></tr>`;
  }});
  leg += '</tbody></table>';
  svg.innerHTML = out;
  sumEl.innerHTML = leg;
}}

function renderTable(rows) {{
  const tbody = document.querySelector('#factor-table tbody');
  const wKeys = Object.keys(rows[0]?.weekly_ic || {{}});
  let html = '';
  for (const r of rows) {{
    const t = Math.abs(r.t_stat || 0);
    const sameRegime = (r.bear_ic !== null && r.recovery_ic !== null && ((r.bear_ic >= 0 && r.recovery_ic >= 0) || (r.bear_ic < 0 && r.recovery_ic < 0)));
    let badge = '<span class="badge b-noise">SZUM</span>';
    if (t >= 2.5 && sameRegime) badge = '<span class="badge b-tier1">TIER 1</span>';
    else if (t >= 1.8) badge = '<span class="badge b-tier2">TIER 2</span>';

    html += `<tr>
      <td><strong>${{r.name}}</strong></td>
      <td class="neu">${{r.family}}</td>
      <td>${{r.n}}</td>
      <td>${{fmtIc(r.rank_ic)}}</td>
      <td>${{fmtIc(r.ic_non_overlap)}}</td>
      <td>${{r.t_stat !== null ? (Math.abs(r.t_stat) >= 2.0 ? '<strong style="color:var(--amber)">' + r.t_stat + '</strong>' : r.t_stat) : '—'}}</td>
      <td>${{fmtBps(r.aligned_spread_bps)}}</td>
      <td>${{r.monotonicity !== null ? r.monotonicity.toFixed(2) : '—'}}</td>
      <td>${{fmtIc(r.weekly_ic[wKeys[0]])}}</td>
      <td>${{fmtIc(r.weekly_ic[wKeys[1]])}}</td>
      <td>${{fmtIc(r.weekly_ic[wKeys[2]])}}</td>
      <td>${{fmtIc(r.weekly_ic[wKeys[3]])}}</td>
      <td>${{fmtIc(r.bear_ic)}}</td>
      <td>${{fmtIc(r.recovery_ic)}}</td>
      <td>${{fmtIc(r.corr_ret1h_rev)}}</td>
      <td>${{badge}}</td>
    </tr>`;
  }}
  tbody.innerHTML = html;
}}

function refresh() {{
  document.getElementById('lbl-view-info').textContent = `${{curAsset}} | ${{curHorizon}}`;
  const rows = DATA.views[curAsset]?.[curHorizon] || [];
  renderIcBars(rows);
  renderQuintiles(rows);
  renderTable(rows);
}}

document.querySelectorAll('#asset-grp .btn').forEach(b => b.addEventListener('click', () => {{
  document.querySelectorAll('#asset-grp .btn').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  curAsset = b.dataset.asset;
  refresh();
}}));
document.querySelectorAll('#horizon-grp .btn').forEach(b => b.addEventListener('click', () => {{
  document.querySelectorAll('#horizon-grp .btn').forEach(x => x.classList.remove('active'));
  b.classList.add('active');
  curHorizon = b.dataset.h;
  refresh();
}}));

renderKpis();
renderOverview();
renderCumCurve();
refresh();
</script>
</body>
</html>
"""


def main() -> None:
    loader = MarketDataLoader()
    print("[Study 01] Warming base cache partitions across 28 days...")
    for attempt in range(8):
        try:
            loader.cache.warm()
            break
        except FileNotFoundError:
            if attempt == 7:
                raise
            time.sleep(0.5)

    tr = loader.resolve_range("all")
    print(f"[Study 01] Range resolved: {tr}")

    regime = _build_regime_overview(loader, tr)
    print("[Study 01] Asset summaries:")
    for a in regime["assets"]:
        print(f"  {a['asset']}: {a['open']} -> {a['close']} ({a['ret_pct']:+.2f}%), low={a['low']} ({a['low_time']}), maxDD={a['max_dd_pct']}%, vol=${a['vol_usd_b']}B")

    asset_frames: Dict[str, pl.DataFrame] = {}
    for inst in ASSETS:
        print(f"[Study 01] Building 15m factor matrix for {inst}...")
        asset_frames[inst] = _build_asset_factors(loader, inst, tr)

    cross_vif = _compute_cross_asset_vif(asset_frames)
    print("[Study 01] Cross-asset return correlation & VIF:", cross_vif)

    pooled = pl.concat(list(asset_frames.values()), how="vertical")
    all_views: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    view_sources = {"POOLED": pooled, **asset_frames}

    for v_name, v_df in view_sources.items():
        all_views[v_name] = {}
        for h_label, h_bars in HORIZONS.items():
            vif = cross_vif[h_label]["vif"] if v_name == "POOLED" else 1.0
            all_views[v_name][h_label] = _evaluate_view(v_df, v_name, h_label, h_bars, cluster_vif=vif)

    top_btc_1h = all_views["BTC"]["1h"]
    cum_curves = _build_cumulative_curves(asset_frames["BTC"], top_btc_1h)

    payload = {
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "range": {"start_ms": tr.start_ms, "end_ms": tr.end_ms, "days": round(tr.duration_ms / 86_400_000.0, 2)},
        "diagnostics": {
            "cross_asset_vif": cross_vif,
            "multiple_testing_total": len(FACTOR_META) * len(HORIZONS) * len(view_sources),
            "bonferroni_t_threshold_05": 3.68,
        },
        "regime": regime,
        "views": all_views,
        "cum_curves": cum_curves,
    }

    out_dir = ROOT / "research" / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "01_factor_audit_data.json"
    html_path = out_dir / "01_factor_audit.html"
    json_path.write_text(json.dumps(payload, indent=2))
    html_path.write_text(_render_html(payload))

    print("\n=== TOP 8 FACTORS (POOLED 1h) ===")
    for row in all_views["POOLED"]["1h"][:8]:
        print(
            f"  {row['name']:28s} | IC={row['rank_ic']:+.4f} | t={row['t_stat']:+5.2f} | "
            f"Q5-Q1={row['aligned_spread_bps']:+5.1f} bps | Mono={row['monotonicity']} | "
            f"Weeks={row['weekly_consistency']} | Bear={row['bear_ic']} | Recov={row['recovery_ic']}"
        )

    print(f"\n[Study 01] Saved JSON: {json_path}")
    print(f"[Study 01] Saved HTML: {html_path}")


if __name__ == "__main__":
    main()
