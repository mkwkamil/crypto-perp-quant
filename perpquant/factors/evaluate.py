"""Institutional factor IC, Beta-Neutrality, HAC, Turnover & Redundancy evaluator.

Enforces:
- Strict Discovery (2022-01-01 .. 2025-12-31) vs Lockbox (2026) split.
- Pre-declared ``expected_sign`` (+1 / -1); inverted signals flagged as ANOMALY.
- Dual targets: Raw Total Return and Beta-Neutral (Idiosyncratic) Return.
- Newey-West HAC t-stat with dynamic lag L = max(1, int(1.5 * horizon_bars))
  plus non-overlapping sanity check (IC_non_overlap, t_non_overlap).
- Top 20% - Bottom 20% spread decomposition (Price vs Funding vs Turnover costs)
  and +1 bar execution lag IC Decay check.
- Time-averaged cross-sectional Spearman factor correlation matrix and
  non-redundancy gate (|corr| < 0.60).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

import polars as pl

from perpquant.ingest.config import DAY_MS, FOUR_HOUR_MS, parse_utc_ms

from .library import FACTOR_SPECS, FactorSpec, compute_factors
from .regimes import add_btc_regime
from .universe import UniverseConfig, apply_universe_mask

DISCOVERY_START_ISO: str = "2022-01-01T00:00:00Z"
DISCOVERY_END_ISO: str = "2025-12-31T23:59:59Z"
HOLDOUT_START_ISO: str = "2026-01-01T00:00:00Z"


@dataclass(frozen=True)
class AuditConfig:
    """Parameters for the Stage 2 institutional factor IC audit."""

    timeframe: str = "4h"  # "4h" or "1d"
    horizons: Tuple[int, ...] = (1, 3, 6, 18, 42)  # bars (4h: 4h,12h,24h,3d,7d)
    primary_horizon: int = 6  # 24h on 4h panel; 1 or 3 on 1d panel
    quantile_frac: float = 0.20  # Top 20% - Bottom 20%
    fee_one_way_base_bps: float = 7.5  # 15 bps RT (Taker + slippage)
    fee_one_way_opt_bps: float = 5.0  # 10 bps RT sensitivity
    include_holdout: bool = False  # Lockbox 2026 excluded by default
    discovery_start_ms: int = parse_utc_ms(DISCOVERY_START_ISO)
    discovery_end_ms: int = parse_utc_ms(DISCOVERY_END_ISO)
    min_years_consistent: int = 3
    max_single_year_share: float = 0.65
    max_factor_corr: float = 0.60
    min_t_hac: float = 2.0
    min_t_non_overlap: float = 1.5

    @property
    def bars_per_day(self) -> int:
        return 6 if self.timeframe == "4h" else 1

    @property
    def interval_ms(self) -> int:
        return FOUR_HOUR_MS if self.timeframe == "4h" else DAY_MS


def newey_west_tstat(values: Sequence[float], max_lag: int) -> Tuple[float, float, int]:
    """Compute (mean, t_hac, n) using Bartlett-kernel Newey-West HAC variance."""
    clean = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    n = len(clean)
    if n < 3:
        mean = clean[0] if n == 1 else (sum(clean) / n if n > 0 else float("nan"))
        return mean, float("nan"), n

    mean = sum(clean) / n
    centered = [x - mean for x in clean]
    gamma0 = sum(x * x for x in centered) / n
    if gamma0 <= 1e-18:
        return mean, 0.0, n

    lag = max(0, min(max_lag, n - 2))
    lr_var = gamma0
    for k in range(1, lag + 1):
        weight = 1.0 - (k / (lag + 1.0))
        cov_k = sum(centered[t] * centered[t - k] for t in range(k, n)) / n
        lr_var += 2.0 * weight * cov_k

    # Guard against finite-sample negative variance estimates
    lr_var = max(lr_var, 0.25 * gamma0)
    se = math.sqrt(lr_var / n)
    t_stat = mean / se if se > 1e-18 else 0.0
    return mean, t_stat, n


def plain_tstat(values: Sequence[float]) -> Tuple[float, float, int]:
    """Standard IID mean and t-statistic for non-overlapping subsamples."""
    return newey_west_tstat(values, max_lag=0)


def add_forward_targets(
    df: pl.DataFrame,
    horizons: Sequence[int],
    interval_ms: int,
    max_target_close_ts: Optional[int] = None,
) -> pl.DataFrame:
    """Attach Raw Total, Beta-Neutral, and +1 bar lag forward returns for each horizon.

    Cashflow sign convention for a LONG position:
    ``fwd_total_ret = fwd_price_ret - fwd_funding_sum`` (longs pay positive funding).
    ``fwd_beta_neutral_ret = fwd_total_ret - rolling_beta_btc * btc_fwd_total_ret``.
    """
    if df.is_empty():
        return df

    out = df.sort(["symbol", "open_ts"]).with_columns(
        pl.col("realized_funding_event")
        .fill_null(0.0)
        .cum_sum()
        .over("symbol")
        .alias("_cum_fund"),
        (~pl.col("funding_covered").fill_null(False))
        .cast(pl.Int32)
        .cum_sum()
        .over("symbol")
        .alias("_cum_unfunded"),
    )

    for h in horizons:
        target_ts_expr = pl.col("close_ts").shift(-h).over("symbol")
        contiguous = target_ts_expr == (pl.col("close_ts") + h * interval_ms)
        if max_target_close_ts is not None:
            contiguous = contiguous & (target_ts_expr <= max_target_close_ts)

        no_unfunded = (
            pl.col("_cum_unfunded").shift(-h).over("symbol") - pl.col("_cum_unfunded")
        ) == 0
        fwd_price = pl.when(contiguous).then(
            pl.col("close").shift(-h).over("symbol") / pl.col("close") - 1.0
        )
        fwd_fund = pl.when(contiguous & no_unfunded).then(
            pl.col("_cum_fund").shift(-h).over("symbol") - pl.col("_cum_fund")
        )
        fwd_total = pl.when(fwd_price.is_not_null() & fwd_fund.is_not_null()).then(
            fwd_price - fwd_fund
        )

        out = out.with_columns(
            fwd_price.alias(f"fwd_price_ret_{h}"),
            fwd_fund.alias(f"fwd_funding_sum_{h}"),
            fwd_total.alias(f"fwd_total_ret_{h}"),
        )

        # Join BTC forward total return at the same close_ts for beta-neutralization
        btc_fwd = (
            out.filter(pl.col("symbol") == "BTC")
            .select(
                pl.col("close_ts"),
                pl.col(f"fwd_total_ret_{h}").alias(f"_btc_fwd_total_{h}"),
            )
            .unique(subset=["close_ts"], keep="last")
        )
        out = out.join(btc_fwd, on="close_ts", how="left").sort(["symbol", "open_ts"])

        out = out.with_columns(
            pl.when(
                pl.col(f"fwd_total_ret_{h}").is_not_null()
                & pl.col("rolling_beta_btc").is_not_null()
                & pl.col(f"_btc_fwd_total_{h}").is_not_null()
            )
            .then(
                pl.col(f"fwd_total_ret_{h}")
                - pl.col("rolling_beta_btc") * pl.col(f"_btc_fwd_total_{h}")
            )
            .otherwise(None)
            .alias(f"fwd_bn_ret_{h}")
        ).drop(f"_btc_fwd_total_{h}")

        # +1 bar execution lag target (entry delayed by 1 bar)
        next_ts_ok = pl.col("close_ts").shift(-1).over("symbol") == (
            pl.col("close_ts") + interval_ms
        )
        out = out.with_columns(
            pl.when(next_ts_ok)
            .then(pl.col(f"fwd_bn_ret_{h}").shift(-1).over("symbol"))
            .otherwise(None)
            .alias(f"fwd_bn_lag1_ret_{h}")
        )

    return out.drop(["_cum_fund", "_cum_unfunded"])


def _cross_sectional_ic_series(
    eligible_df: pl.DataFrame,
    signal_col: str,
    target_col: str,
    min_cs: int,
) -> pl.DataFrame:
    """Compute per-timestamp cross-sectional Spearman IC series (close_ts, year, btc_regime, ic)."""
    sub = eligible_df.filter(
        pl.col(signal_col).is_not_null() & pl.col(target_col).is_not_null()
    )
    if sub.is_empty():
        return pl.DataFrame(
            schema={"close_ts": pl.Int64, "year": pl.Int32, "btc_regime": pl.Utf8, "ic": pl.Float64}
        )

    return (
        sub.group_by("close_ts")
        .agg(
            pl.len().alias("_n"),
            pl.col("year").first().alias("year"),
            pl.col("btc_regime").first().alias("btc_regime"),
            pl.corr(signal_col, target_col, method="spearman").alias("ic"),
        )
        .filter((pl.col("_n") >= min_cs) & pl.col("ic").is_not_null() & pl.col("ic").is_finite())
        .sort("close_ts")
        .select(["close_ts", "year", "btc_regime", "ic"])
    )


def compute_top_bottom_economics(
    eligible_df: pl.DataFrame,
    signal_col: str,
    horizon: int,
    quantile_frac: float,
    min_cs: int,
    fee_one_way_base_bps: float,
    fee_one_way_opt_bps: float,
) -> Dict[str, float]:
    """Compute Top-Q minus Bottom-Q spread decomposition & one-way turnover on H-bar steps."""
    price_col = f"fwd_price_ret_{horizon}"
    fund_col = f"fwd_funding_sum_{horizon}"
    bn_col = f"fwd_bn_ret_{horizon}"

    sub = (
        eligible_df.filter(
            pl.col(signal_col).is_not_null()
            & pl.col(price_col).is_not_null()
            & pl.col(fund_col).is_not_null()
            & pl.col(bn_col).is_not_null()
        )
        .select(["close_ts", "year", "symbol", signal_col, price_col, fund_col, bn_col])
        .sort(["close_ts", signal_col, "symbol"])
    )
    if sub.is_empty():
        return {
            "gross_price_bps": float("nan"),
            "funding_spread_bps": float("nan"),
            "total_spread_bps": float("nan"),
            "bn_spread_bps": float("nan"),
            "turnover_one_way": float("nan"),
            "net_spread_15bps": float("nan"),
            "net_spread_10bps": float("nan"),
            "max_year_share": float("nan"),
        }

    # Partition by close_ts cleanly and step every H bars (non-overlapping rebalances)
    unique_ts = sub["close_ts"].unique().sort().to_list()
    rebal_ts_set = {ts for idx, ts in enumerate(unique_ts) if idx % horizon == 0}
    rebal_df = sub.filter(pl.col("close_ts").is_in(rebal_ts_set))

    prev_weights: Dict[str, float] = {}
    price_spreads: List[float] = []
    fund_spreads: List[float] = []
    bn_spreads: List[float] = []
    turnovers: List[float] = []
    yearly_spread_sum: Dict[int, float] = {}

    for _, grp in rebal_df.group_by("close_ts", maintain_order=True):
        n = grp.height
        if n < min_cs:
            continue
        k = max(1, int(n * quantile_frac))
        if 2 * k > n:
            k = n // 2
        if k < 1:
            continue

        syms = grp["symbol"].to_list()
        prices = grp[price_col].to_list()
        funds = grp[fund_col].to_list()
        bns = grp[bn_col].to_list()
        yr = int(grp["year"][0])

        # Sorted ascending by signal_col: bottom k = short (-1/k), top k = long (+1/k)
        w = 1.0 / k
        curr_weights: Dict[str, float] = {}
        p_leg = 0.0
        f_leg = 0.0
        bn_leg = 0.0

        for idx in range(k):
            curr_weights[syms[idx]] = -w
            p_leg -= w * prices[idx]
            f_leg += w * funds[idx]  # short receives positive funding
            bn_leg -= w * bns[idx]

        for idx in range(n - k, n):
            curr_weights[syms[idx]] = +w
            p_leg += w * prices[idx]
            f_leg -= w * funds[idx]  # long pays positive funding
            bn_leg += w * bns[idx]

        if prev_weights:
            all_syms = set(prev_weights.keys()) | set(curr_weights.keys())
            sum_abs_dw = sum(
                abs(curr_weights.get(s, 0.0) - prev_weights.get(s, 0.0))
                for s in all_syms
            )
            turnovers.append(0.5 * sum_abs_dw)
        prev_weights = curr_weights

        price_spreads.append(p_leg * 10_000.0)
        fund_spreads.append(f_leg * 10_000.0)
        bn_spreads.append(bn_leg * 10_000.0)
        yearly_spread_sum[yr] = yearly_spread_sum.get(yr, 0.0) + (p_leg + f_leg) * 10_000.0

    if not price_spreads:
        return {
            "gross_price_bps": float("nan"),
            "funding_spread_bps": float("nan"),
            "total_spread_bps": float("nan"),
            "bn_spread_bps": float("nan"),
            "turnover_one_way": float("nan"),
            "net_spread_15bps": float("nan"),
            "net_spread_10bps": float("nan"),
            "max_year_share": float("nan"),
        }

    gross_p = sum(price_spreads) / len(price_spreads)
    fund_s = sum(fund_spreads) / len(fund_spreads)
    total_s = gross_p + fund_s
    bn_s = sum(bn_spreads) / len(bn_spreads)
    to_1w = sum(turnovers) / len(turnovers) if turnovers else 1.0

    # Exact fee cost on $1 Long + $1 Short book = sum(|dw|) * fee_one_way = 2 * to_1w * fee_one_way
    net_15 = total_s - (2.0 * to_1w * fee_one_way_base_bps)
    net_10 = total_s - (2.0 * to_1w * fee_one_way_opt_bps)

    pos_sum = sum(v for v in yearly_spread_sum.values() if v > 0.0)
    max_yr_share = (
        max((v for v in yearly_spread_sum.values() if v > 0.0), default=0.0) / pos_sum
        if pos_sum > 0.0
        else 1.0
    )

    return {
        "gross_price_bps": gross_p,
        "funding_spread_bps": fund_s,
        "total_spread_bps": total_s,
        "bn_spread_bps": bn_s,
        "turnover_one_way": to_1w,
        "net_spread_15bps": net_15,
        "net_spread_10bps": net_10,
        "max_year_share": max_yr_share,
    }


def compute_factor_correlation_matrix(
    eligible_df: pl.DataFrame,
    factor_specs: Sequence[FactorSpec],
    min_cs: int,
) -> Dict[Tuple[str, str], float]:
    """Time-averaged cross-sectional Spearman correlation matrix across signed factors."""
    names = [s.name for s in factor_specs]
    signed_cols = [f"_sig_{n}" for n in names]
    matrix: Dict[Tuple[str, str], float] = {}

    for i, n1 in enumerate(names):
        matrix[(n1, n1)] = 1.0
        for j in range(i + 1, len(names)):
            n2 = names[j]
            c1, c2 = signed_cols[i], signed_cols[j]
            pair = (
                eligible_df.filter(pl.col(c1).is_not_null() & pl.col(c2).is_not_null())
                .group_by("close_ts")
                .agg(
                    pl.len().alias("_n"),
                    pl.corr(c1, c2, method="spearman").alias("rho"),
                )
                .filter((pl.col("_n") >= min_cs) & pl.col("rho").is_finite())
            )
            rho = float(pair["rho"].mean()) if pair.height > 0 else float("nan")
            matrix[(n1, n2)] = rho
            matrix[(n2, n1)] = rho

    return matrix


def run_factor_audit(
    panel_df: pl.DataFrame,
    audit_cfg: AuditConfig,
    universe_cfg: Optional[UniverseConfig] = None,
    factor_specs: Sequence[FactorSpec] = FACTOR_SPECS,
) -> Dict[str, object]:
    """Execute full institutional Stage 2 audit on Discovery (2022-2025) by default."""
    u_cfg = universe_cfg or UniverseConfig(bars_per_day=audit_cfg.bars_per_day)

    df = apply_universe_mask(panel_df, u_cfg)
    df = compute_factors(df, bars_per_day=audit_cfg.bars_per_day)
    df = add_btc_regime(df, bars_per_day=audit_cfg.bars_per_day)

    max_target_ts = None if audit_cfg.include_holdout else audit_cfg.discovery_end_ms
    df = add_forward_targets(
        df,
        horizons=audit_cfg.horizons,
        interval_ms=audit_cfg.interval_ms,
        max_target_close_ts=max_target_ts,
    )

    df = df.with_columns(
        pl.col("close_dt").dt.year().cast(pl.Int32).alias("year"),
        *[
            (pl.lit(float(s.expected_sign)) * pl.col(f"rank_{s.name}")).alias(f"_sig_{s.name}")
            for s in factor_specs
        ],
    )

    # Strict Discovery window filter (Lockbox 2026 excluded unless include_holdout=True)
    eval_df = df.filter(pl.col("close_ts") >= audit_cfg.discovery_start_ms)
    if not audit_cfg.include_holdout:
        eval_df = eval_df.filter(pl.col("close_ts") <= audit_cfg.discovery_end_ms)

    eligible_df = eval_df.filter(
        pl.col("is_eligible") & (pl.col("cs_eligible_count") >= u_cfg.min_cross_section_size)
    )

    # Funding source share metadata
    fund_src_counts = (
        eligible_df.filter(pl.col("is_funding_bar"))
        .group_by("funding_source")
        .len()
        .to_dicts()
        if "funding_source" in eligible_df.columns
        else []
    )
    total_fund_bars = sum(r["len"] for r in fund_src_counts)
    bin_fund_bars = sum(
        r["len"] for r in fund_src_counts if r["funding_source"] == "binance_archive"
    )
    binance_funding_share_pct = (
        100.0 * bin_fund_bars / total_fund_bars if total_fund_bars > 0 else 0.0
    )

    # Factor exposures to rolling_beta_btc and rolling_vol_30d
    exposures: Dict[str, Tuple[float, float]] = {}
    for spec in factor_specs:
        sig = f"_sig_{spec.name}"
        beta_ic = _cross_sectional_ic_series(
            eligible_df, sig, "rolling_beta_btc", u_cfg.min_cross_section_size
        )
        vol_ic = _cross_sectional_ic_series(
            eligible_df, sig, "rolling_vol_30d", u_cfg.min_cross_section_size
        )
        exposures[spec.name] = (
            float(beta_ic["ic"].mean()) if beta_ic.height > 0 else float("nan"),
            float(vol_ic["ic"].mean()) if vol_ic.height > 0 else float("nan"),
        )

    # Evaluate every (factor, horizon)
    detail_rows: List[Dict[str, object]] = []
    years_present = sorted(eligible_df["year"].unique().to_list()) if not eligible_df.is_empty() else []

    for spec in factor_specs:
        sig = f"_sig_{spec.name}"
        corr_beta, corr_vol = exposures[spec.name]

        for h in audit_cfg.horizons:
            lag_l = max(1, int(1.5 * h))
            ic_raw_df = _cross_sectional_ic_series(
                eligible_df, sig, f"fwd_total_ret_{h}", u_cfg.min_cross_section_size
            )
            ic_bn_df = _cross_sectional_ic_series(
                eligible_df, sig, f"fwd_bn_ret_{h}", u_cfg.min_cross_section_size
            )
            ic_lag1_df = _cross_sectional_ic_series(
                eligible_df, sig, f"fwd_bn_lag1_ret_{h}", u_cfg.min_cross_section_size
            )

            ic_raw, t_raw, n_obs = newey_west_tstat(ic_raw_df["ic"].to_list(), lag_l)
            ic_bn, t_bn, _ = newey_west_tstat(ic_bn_df["ic"].to_list(), lag_l)
            ic_lag1, _, _ = newey_west_tstat(ic_lag1_df["ic"].to_list(), lag_l)

            # Non-overlapping sanity check (every h bars)
            bn_vals = ic_bn_df["ic"].to_list()
            non_ov_vals = [v for idx, v in enumerate(bn_vals) if idx % h == 0]
            ic_no, t_no, n_no = plain_tstat(non_ov_vals)

            # Yearly & Ex-Ante BTC Regime IC breakdown on Beta-Neutral target
            yearly_ic: Dict[int, float] = {}
            pos_years = 0
            for yr in years_present:
                yr_vals = ic_bn_df.filter(pl.col("year") == yr)["ic"].to_list()
                yr_mean = sum(yr_vals) / len(yr_vals) if yr_vals else float("nan")
                yearly_ic[yr] = yr_mean
                if not math.isnan(yr_mean) and yr_mean > 0.0:
                    pos_years += 1

            regime_ic: Dict[str, float] = {}
            for reg in ("Bear", "Sideways", "Bull"):
                reg_vals = ic_bn_df.filter(pl.col("btc_regime") == reg)["ic"].to_list()
                regime_ic[reg] = sum(reg_vals) / len(reg_vals) if reg_vals else float("nan")

            econ = compute_top_bottom_economics(
                eligible_df,
                sig,
                horizon=h,
                quantile_frac=audit_cfg.quantile_frac,
                min_cs=u_cfg.min_cross_section_size,
                fee_one_way_base_bps=audit_cfg.fee_one_way_base_bps,
                fee_one_way_opt_bps=audit_cfg.fee_one_way_opt_bps,
            )

            detail_rows.append(
                {
                    "factor": spec.name,
                    "family": spec.family,
                    "expected_sign": spec.expected_sign,
                    "horizon": h,
                    "hac_lag": lag_l,
                    "n_obs": n_obs,
                    "n_non_overlap": n_no,
                    "ic_raw": ic_raw,
                    "t_hac_raw": t_raw,
                    "ic_bn": ic_bn,
                    "t_hac_bn": t_bn,
                    "ic_non_overlap": ic_no,
                    "t_non_overlap": t_no,
                    "ic_lag1_bn": ic_lag1,
                    "corr_beta_btc": corr_beta,
                    "corr_vol_30d": corr_vol,
                    "pos_years": pos_years,
                    "total_years": len(years_present),
                    "yearly_ic": yearly_ic,
                    "regime_ic": regime_ic,
                    **econ,
                }
            )

    corr_matrix = compute_factor_correlation_matrix(
        eligible_df, factor_specs, u_cfg.min_cross_section_size
    )

    # Verdict assignment on primary_horizon (with redundancy pruning |corr| >= 0.60)
    primary_rows = [r for r in detail_rows if r["horizon"] == audit_cfg.primary_horizon]
    primary_rows.sort(
        key=lambda r: float(r["t_hac_bn"]) if math.isfinite(float(r["t_hac_bn"])) else -999.0,
        reverse=True,
    )

    promoted: List[str] = []
    verdicts: Dict[str, Tuple[str, str]] = {}

    for r in primary_rows:
        fname = str(r["factor"])
        ic_bn = float(r["ic_bn"])
        t_bn = float(r["t_hac_bn"])
        t_no = float(r["t_non_overlap"])
        pos_yrs = int(r["pos_years"])
        max_yr_share = float(r["max_year_share"])
        net_15 = float(r["net_spread_15bps"])

        if math.isfinite(t_bn) and t_bn <= -audit_cfg.min_t_hac:
            verdicts[fname] = (
                "ANOMALY (INVERTED)",
                f"Significant opposite sign (t_hac={t_bn:+.2f}); requires separate hypothesis review.",
            )
            continue

        reasons: List[str] = []
        if not math.isfinite(ic_bn) or ic_bn <= 0.0 or not math.isfinite(t_bn) or t_bn < audit_cfg.min_t_hac:
            reasons.append(f"t_hac_bn={t_bn:+.2f} < {audit_cfg.min_t_hac}")
        if not math.isfinite(t_no) or t_no < audit_cfg.min_t_non_overlap:
            reasons.append(f"t_non_ov={t_no:+.2f} < {audit_cfg.min_t_non_overlap}")
        if pos_yrs < min(audit_cfg.min_years_consistent, max(1, len(years_present))):
            reasons.append(f"years={pos_yrs}/{len(years_present)}")
        if math.isfinite(max_yr_share) and max_yr_share > audit_cfg.max_single_year_share:
            reasons.append(f"max_yr_share={max_yr_share:.0%}")
        if not math.isfinite(net_15) or net_15 <= 0.0:
            reasons.append(f"net_15bps={net_15:+.1f}")

        if reasons:
            verdicts[fname] = ("KOSZ", "; ".join(reasons))
            continue

        # Non-redundancy check against stronger promoted factors
        redundant_with = None
        for p_name in promoted:
            rho = corr_matrix.get((fname, p_name), 0.0)
            if math.isfinite(rho) and abs(rho) >= audit_cfg.max_factor_corr:
                redundant_with = (p_name, rho)
                break

        if redundant_with is not None:
            verdicts[fname] = (
                "REDUNDANT",
                f"|corr|={abs(redundant_with[1]):.2f} >= {audit_cfg.max_factor_corr:.2f} with {redundant_with[0]}",
            )
        else:
            promoted.append(fname)
            verdicts[fname] = ("AWANS", "Passed all alpha, stability, cost & non-redundancy gates.")

    return {
        "config": audit_cfg,
        "years": years_present,
        "eligible_rows": eligible_df.height,
        "unique_timestamps": eligible_df["close_ts"].n_unique() if not eligible_df.is_empty() else 0,
        "binance_funding_share_pct": binance_funding_share_pct,
        "detail_rows": detail_rows,
        "primary_rows": primary_rows,
        "corr_matrix": corr_matrix,
        "verdicts": verdicts,
        "promoted": promoted,
    }
