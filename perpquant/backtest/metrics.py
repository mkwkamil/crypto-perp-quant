"""Performance metrics, PnL decomposition, tail/beta diagnostics, and Kill-Criteria."""

from __future__ import annotations

import math
from typing import Dict, List, Sequence, Tuple

import polars as pl

from .engine import BacktestResult


def _mean_std(vals: Sequence[float]) -> Tuple[float, float]:
    n = len(vals)
    if n < 2:
        return (vals[0] if n == 1 else 0.0), 0.0
    mu = sum(vals) / n
    var = sum((x - mu) ** 2 for x in vals) / (n - 1)
    return mu, math.sqrt(max(0.0, var))


def _skewness(vals: Sequence[float]) -> float:
    n = len(vals)
    if n < 3:
        return float("nan")
    mu, sd = _mean_std(vals)
    if sd <= 1e-12:
        return 0.0
    m3 = sum(((x - mu) / sd) ** 3 for x in vals) / n
    return m3


def _beta_and_corr(x: Sequence[float], y: Sequence[float]) -> Tuple[float, float]:
    """Return (beta_x_on_y, pearson_corr) in pure Python."""
    n = min(len(x), len(y))
    if n < 5:
        return float("nan"), float("nan")
    mx, sx = _mean_std(x[:n])
    my, sy = _mean_std(y[:n])
    if sx <= 1e-12 or sy <= 1e-12:
        return 0.0, 0.0
    cov = sum((x[i] - mx) * (y[i] - my) for i in range(n)) / (n - 1)
    var_y = sy * sy
    return cov / var_y, cov / (sx * sy)


def _max_drawdown(navs: Sequence[float]) -> float:
    if not navs:
        return 0.0
    peak = navs[0]
    max_dd = 0.0
    for v in navs:
        if v > peak:
            peak = v
        dd = (v / peak) - 1.0 if peak > 0 else 0.0
        if dd < max_dd:
            max_dd = dd
    return abs(max_dd)


def _to_daily_returns(eq_df: pl.DataFrame) -> pl.DataFrame:
    """Aggregate bar-level equity into UTC daily returns for standardized Sharpe/Beta/Tail stats."""
    return (
        eq_df.with_columns(pl.col("close_dt").dt.date().alias("_utc_date"))
        .group_by("_utc_date", maintain_order=True)
        .agg(
            pl.col("year").last().alias("year"),
            pl.col("btc_regime").last().alias("btc_regime"),
            ((1.0 + pl.col("net_pnl")).product() - 1.0).alias("daily_net_ret"),
            ((1.0 + pl.col("btc_ret")).product() - 1.0).alias("daily_btc_ret"),
            pl.col("price_pnl").sum().alias("price_pnl"),
            pl.col("funding_pnl").sum().alias("funding_pnl"),
            pl.col("trading_cost").sum().alias("trading_cost"),
            pl.col("net_pnl").sum().alias("net_pnl"),
            pl.col("turnover_1w").sum().alias("daily_turnover_1w"),
            pl.col("nav").last().alias("nav"),
        )
        .sort("_utc_date")
    )


def compute_backtest_metrics(result: BacktestResult) -> Dict[str, object]:
    """Compute institutional summary, yearly/regime decomposition, beta, tails, and Kill-Criteria."""
    eq = result.equity_df
    if eq.is_empty():
        return {"empty": True}

    # Trim initial warm-up bars where strategy has never traded yet
    active = eq.filter((pl.col("n_positions") > 0) | (pl.col("traded_notional") > 0))
    if active.is_empty():
        return {"empty": True}
    first_active_ts = int(active["close_ts"].min())
    eq_active = eq.filter(pl.col("close_ts") >= first_active_ts)

    daily = _to_daily_returns(eq_active)
    n_days = daily.height
    daily_rets = daily["daily_net_ret"].to_list()
    btc_rets = daily["daily_btc_ret"].to_list()
    navs = daily["nav"].to_list()

    mu_d, sd_d = _mean_std(daily_rets)
    ann_vol = sd_d * math.sqrt(365.0)
    net_sharpe = (mu_d / sd_d) * math.sqrt(365.0) if sd_d > 1e-12 else 0.0

    years_elapsed = max(1.0 / 365.0, n_days / 365.0)
    final_nav = float(navs[-1]) if navs else 1.0
    cagr = (final_nav ** (1.0 / years_elapsed)) - 1.0 if final_nav > 0 else -1.0
    max_dd = _max_drawdown(navs)
    calmar = cagr / max_dd if max_dd > 1e-9 else float("nan")

    avg_daily_to = float(daily["daily_turnover_1w"].mean() or 0.0)
    ann_turnover = avg_daily_to * 365.0

    # Cumulative additive PnL decomposition (in % of initial capital / log-approx sum)
    tot_price = float(eq_active["price_pnl"].sum())
    tot_fund = float(eq_active["funding_pnl"].sum())
    tot_cost = float(eq_active["trading_cost"].sum())
    tot_net = float(eq_active["net_pnl"].sum())

    # Ex-post realized BTC Beta & correlation
    realized_beta, realized_corr = _beta_and_corr(daily_rets, btc_rets)

    # Tail & concentration diagnostics
    skew = _skewness(daily_rets)
    sorted_rets = sorted(daily_rets, reverse=True)
    top5_k = max(1, int(math.ceil(0.05 * n_days)))
    top5_sum = sum(sorted_rets[:top5_k])
    top5_share = (top5_sum / tot_net) if tot_net > 1e-9 else float("nan")

    # Per-year decomposition
    yearly_rows: List[Dict[str, object]] = []
    year_net_map: Dict[int, float] = {}
    for yr in sorted(daily["year"].unique().to_list()):
        sub = daily.filter(pl.col("year") == yr)
        yr_rets = sub["daily_net_ret"].to_list()
        ym, ys = _mean_std(yr_rets)
        yr_sharpe = (ym / ys) * math.sqrt(365.0) if ys > 1e-12 else 0.0
        yr_p = float(sub["price_pnl"].sum())
        yr_f = float(sub["funding_pnl"].sum())
        yr_c = float(sub["trading_cost"].sum())
        yr_n = float(sub["net_pnl"].sum())
        year_net_map[int(yr)] = yr_n
        yearly_rows.append(
            {
                "year": int(yr),
                "days": sub.height,
                "sharpe": yr_sharpe,
                "price_pnl": yr_p,
                "funding_pnl": yr_f,
                "trading_cost": yr_c,
                "net_pnl": yr_n,
            }
        )

    pos_yr_sum = sum(v for v in year_net_map.values() if v > 0.0)
    max_year_net_share = (
        max((v for v in year_net_map.values() if v > 0.0), default=0.0) / pos_yr_sum
        if pos_yr_sum > 1e-9
        else 1.0
    )

    # Per-regime decomposition
    regime_rows: List[Dict[str, object]] = []
    reg_net_map: Dict[str, float] = {}
    for reg in ("Bear", "Sideways", "Bull"):
        sub = daily.filter(pl.col("btc_regime") == reg)
        if sub.is_empty():
            continue
        r_rets = sub["daily_net_ret"].to_list()
        rm, rs = _mean_std(r_rets)
        r_sharpe = (rm / rs) * math.sqrt(365.0) if rs > 1e-12 else 0.0
        rp = float(sub["price_pnl"].sum())
        rf = float(sub["funding_pnl"].sum())
        rc = float(sub["trading_cost"].sum())
        rn = float(sub["net_pnl"].sum())
        reg_net_map[reg] = rn
        regime_rows.append(
            {
                "regime": reg,
                "days": sub.height,
                "sharpe": r_sharpe,
                "price_pnl": rp,
                "funding_pnl": rf,
                "trading_cost": rc,
                "net_pnl": rn,
            }
        )

    pos_reg_sum = sum(v for v in reg_net_map.values() if v > 0.0)
    max_regime_net_share = (
        max((v for v in reg_net_map.values() if v > 0.0), default=0.0) / pos_reg_sum
        if pos_reg_sum > 1e-9
        else 1.0
    )

    return {
        "empty": False,
        "strategy": result.strategy.name,
        "cost_model": result.cost_model.name,
        "timeframe": result.timeframe,
        "active_days": n_days,
        "final_nav": final_nav,
        "cagr": cagr,
        "ann_vol": ann_vol,
        "net_sharpe": net_sharpe,
        "max_dd": max_dd,
        "calmar": calmar,
        "avg_daily_turnover_1w": avg_daily_to,
        "ann_turnover_1w": ann_turnover,
        "price_pnl": tot_price,
        "funding_pnl": tot_fund,
        "trading_cost": tot_cost,
        "net_pnl": tot_net,
        "realized_beta_btc": realized_beta,
        "realized_corr_btc": realized_corr,
        "daily_skew": skew,
        "top5pct_days_share": top5_share,
        "max_year_net_share": max_year_net_share,
        "max_regime_net_share": max_regime_net_share,
        "unfunded_position_bars": result.unfunded_position_bars,
        "yearly": yearly_rows,
        "regimes": regime_rows,
    }


def evaluate_kill_criteria(
    base_metrics: Dict[str, object],
    fragility_sharpes: Sequence[float],
    gross_exposure: float = 1.0,
) -> Tuple[str, List[str]]:
    """Evaluate strict Stage 3 Kill-Criteria (PASS vs KILL + explicit reasons)."""
    if base_metrics.get("empty"):
        return "KILL", ["No active trading days."]

    fails: List[str] = []
    sharpe = float(base_metrics["net_sharpe"])
    max_dd = float(base_metrics["max_dd"])
    max_yr = float(base_metrics["max_year_net_share"])
    max_reg = float(base_metrics["max_regime_net_share"])

    if not math.isfinite(sharpe) or sharpe < 1.0:
        fails.append(f"Kill #1: Net Sharpe={sharpe:.2f} < 1.00 (@15bps RT)")
    if gross_exposure <= 2.0 and max_dd > 0.25:
        fails.append(f"Kill #2: MaxDD={max_dd:.1%} > 25.0%")
    if max_yr > 0.70:
        fails.append(f"Kill #3a: Single year={max_yr:.0%} > 70% of Net PnL")
    if max_reg > 0.70:
        fails.append(f"Kill #3b: Single regime={max_reg:.0%} > 70% of Net PnL")
    if fragility_sharpes and min(fragility_sharpes) <= 0.0:
        fails.append(f"Kill #4: Fragility collapse (min Sharpe={min(fragility_sharpes):.2f} <= 0)")

    return ("PASS", ["Cleared all 4 Kill-Criteria."]) if not fails else ("KILL", fails)
