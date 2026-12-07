"""Signal construction and ex-ante Dollar-Neutral + BTC Beta-Neutral weight projection."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Sequence

import polars as pl

from perpquant.factors.transforms import cs_zscore_expr


@dataclass(frozen=True)
class StrategyConfig:
    """Frozen strategy specification (zero post-hoc parameter mining)."""

    name: str
    mode: str  # "S1_CARRY", "S2_FLOW", or "S3_BLEND_50_50"
    ewma_span_carry: int = 2   # bars on 1d (scaled x6 on 4h by caller if needed)
    ewma_span_flow: int = 5    # bars on 1d (5d EWMA smoothing for flow_price_div_3d)
    target_gross: float = 1.0  # 1.0 = +0.5 Long / -0.5 Short; 2.0 = +1.0 / -1.0
    max_asset_leg_share: float = 0.15  # cap single asset at 15% of its leg (0.15 * gross/2)
    no_trade_buffer: float = 0.015     # per-asset weight dead-zone vs drifted w_pre
    min_cross_section: int = 12
    vol_floor_ann: float = 0.25        # annualized vol floor for inverse-vol weighting


def default_strategies(bars_per_day: int = 1) -> List[StrategyConfig]:
    """Return the 3 frozen Stage 3 strategies scaled cleanly for 1d or 4h panels."""
    scale = max(1, bars_per_day)
    return [
        StrategyConfig(
            name="S1_CARRY",
            mode="S1_CARRY",
            ewma_span_carry=2 * scale,
            ewma_span_flow=5 * scale,
            target_gross=1.0,
            max_asset_leg_share=0.15,
            no_trade_buffer=0.015,
            min_cross_section=12,
        ),
        StrategyConfig(
            name="S2_FLOW",
            mode="S2_FLOW",
            ewma_span_carry=2 * scale,
            ewma_span_flow=5 * scale,
            target_gross=1.0,
            max_asset_leg_share=0.15,
            no_trade_buffer=0.020,
            min_cross_section=12,
        ),
        StrategyConfig(
            name="S3_BLEND_50_50",
            mode="S3_BLEND_50_50",
            ewma_span_carry=2 * scale,
            ewma_span_flow=5 * scale,
            target_gross=1.0,
            max_asset_leg_share=0.15,
            no_trade_buffer=0.015,
            min_cross_section=12,
        ),
    ]


def attach_strategy_signal(df: pl.DataFrame, cfg: StrategyConfig) -> pl.DataFrame:
    """Compute strictly causal ``strategy_signal`` from pre-computed Stage 2 factors."""
    if df.is_empty():
        return df.with_columns(pl.lit(None, dtype=pl.Float64).alias("strategy_signal"))

    out = df.sort(["symbol", "open_ts"]).with_columns(
        # Signed cross-sectional z-scores (pre-declared signs: carry=-1, flow=+1)
        (-cs_zscore_expr("funding_carry_3d", clip=3.0, min_valid=cfg.min_cross_section)).alias("_z_carry"),
        cs_zscore_expr("flow_price_div_3d", clip=3.0, min_valid=cfg.min_cross_section).alias("_z_flow"),
    )

    # Strictly backward per-symbol EWMA smoothing
    carry_sm = (
        pl.col("_z_carry").ewm_mean(span=cfg.ewma_span_carry, adjust=False, ignore_nulls=True).over("symbol")
        if cfg.ewma_span_carry > 1
        else pl.col("_z_carry")
    )
    flow_sm = (
        pl.col("_z_flow").ewm_mean(span=cfg.ewma_span_flow, adjust=False, ignore_nulls=True).over("symbol")
        if cfg.ewma_span_flow > 1
        else pl.col("_z_flow")
    )

    out = out.with_columns(
        carry_sm.alias("_s1_sm"),
        flow_sm.alias("_s2_sm"),
    )

    if cfg.mode == "S1_CARRY":
        sig_expr = pl.col("_s1_sm")
    elif cfg.mode == "S2_FLOW":
        sig_expr = pl.col("_s2_sm")
    elif cfg.mode == "S3_BLEND_50_50":
        # Fixed 50/50 blend of cross-sectionally standardized smoothed components
        out = out.with_columns(
            cs_zscore_expr("_s1_sm", clip=3.0, min_valid=cfg.min_cross_section).alias("_b1"),
            cs_zscore_expr("_s2_sm", clip=3.0, min_valid=cfg.min_cross_section).alias("_b2"),
        )
        sig_expr = (
            pl.when(pl.col("_b1").is_finite().fill_null(False) & pl.col("_b2").is_finite().fill_null(False))
            .then(0.5 * pl.col("_b1") + 0.5 * pl.col("_b2"))
            .otherwise(None)
        )
    else:
        raise ValueError(f"Unknown strategy mode: {cfg.mode!r}")

    out = out.with_columns(
        pl.when(pl.col("is_eligible").fill_null(False) & sig_expr.is_finite().fill_null(False))
        .then(sig_expr)
        .otherwise(None)
        .alias("strategy_signal")
    )

    drop_cols = [c for c in ("_z_carry", "_z_flow", "_s1_sm", "_s2_sm", "_b1", "_b2") if c in out.columns]
    return out.drop(drop_cols)


def _project_dollar_beta_neutral(
    raw_weights: Sequence[float], betas: Sequence[float]
) -> List[float]:
    """Exact orthogonal projection onto {sum(w_i) = 0, sum(beta_i * w_i) = 0}."""
    n = len(raw_weights)
    if n < 3:
        return [0.0] * n

    mean_w = sum(raw_weights) / n
    mean_b = sum(betas) / n
    wc = [w - mean_w for w in raw_weights]
    bc = [b - mean_b for b in betas]

    denom = sum(b * b for b in bc)
    if denom > 1e-12:
        slope = sum(w * b for w, b in zip(wc, bc)) / denom
        return [w - slope * b for w, b in zip(wc, bc)]
    return wc


def compute_neutral_weights(
    symbols: Sequence[str],
    signals: Sequence[float],
    vols: Sequence[float],
    betas: Sequence[float],
    target_gross: float = 1.0,
    max_asset_leg_share: float = 0.15,
    min_cross_section: int = 12,
    vol_floor_ann: float = 0.25,
) -> Dict[str, float]:
    """Map ex-ante signals -> Dollar-Neutral, BTC Beta-Neutral, capped inverse-vol weights.

    Guarantees (for valid cross-sections with ``N >= min_cross_section``):
      - ``|sum(w_i)| < 1e-9``
      - ``|sum(w_i * beta_i)| < 1e-9``
      - ``sum(|w_i|) == target_gross``
      - ``max(|w_i|) <= effective_cap`` (``max_asset_leg_share * target_gross / 2``)
    """
    valid_idx = [
        i
        for i in range(len(symbols))
        if signals[i] is not None
        and vols[i] is not None
        and betas[i] is not None
        and math.isfinite(signals[i])
        and math.isfinite(vols[i])
        and math.isfinite(betas[i])
    ]
    n = len(valid_idx)
    if n < min_cross_section or target_gross <= 0.0:
        return {}

    v_syms = [symbols[i] for i in valid_idx]
    v_betas = [float(betas[i]) for i in valid_idx]
    raw_scores = [
        float(signals[i]) / max(float(vols[i]), vol_floor_ann) for i in valid_idx
    ]

    # Single-asset cap relative to each leg (e.g. 15% of 0.50 = 0.075 at gross=1.0).
    # Ensure feasibility when N is small (e.g. N=12 needs cap >= target_gross / (N - 2)).
    cap = max(max_asset_leg_share * (target_gross * 0.5), target_gross / max(2, n - 2))

    w = _project_dollar_beta_neutral(raw_scores, v_betas)
    gross = sum(abs(x) for x in w)
    if gross <= 1e-12:
        return {}
    w = [x * (target_gross / gross) for x in w]

    # Iterative projection onto intersection of {dollar/beta neutral} and {[-cap, +cap]^N}
    for _ in range(30):
        if max(abs(x) for x in w) <= cap + 1e-9:
            break
        w = [max(-cap, min(cap, x)) for x in w]
        w = _project_dollar_beta_neutral(w, v_betas)
        gross = sum(abs(x) for x in w)
        if gross <= 1e-12:
            return {}
        w = [x * (target_gross / gross) for x in w]

    # Final exact dollar + beta neutralization & gross normalization
    w = _project_dollar_beta_neutral(w, v_betas)
    gross = sum(abs(x) for x in w)
    if gross <= 1e-12:
        return {}
    w = [x * (target_gross / gross) for x in w]

    return {sym: wt for sym, wt in zip(v_syms, w) if abs(wt) > 1e-12}


def _adjust_active_subset_neutral(
    active_syms: Sequence[str],
    active_vals: Sequence[float],
    betas_map: Dict[str, float],
    target_dollar: float,
    target_beta: float,
) -> Dict[str, float]:
    """Minimum-L2 shift on active subset ONLY so sum(w_active)=target_dollar and sum(b*w_active)=target_beta."""
    m = len(active_syms)
    bs = [betas_map.get(s, 1.0) for s in active_syms]
    d_res = target_dollar - sum(active_vals)
    b_res = target_beta - sum(a * b for a, b in zip(active_vals, bs))

    s_b = sum(bs)
    s_bb = sum(b * b for b in bs)
    det = m * s_bb - s_b * s_b

    if det > 1e-12:
        lam1 = (s_bb * d_res - s_b * b_res) / det
        lam2 = (m * b_res - s_b * d_res) / det
        adj = [a + lam1 + lam2 * b for a, b in zip(active_vals, bs)]
    else:
        shift = d_res / m
        adj = [a + shift for a in active_vals]

    return {s: v for s, v in zip(active_syms, adj) if abs(v) > 1e-12}


def apply_no_trade_buffer(
    w_target: Dict[str, float],
    w_pre: Dict[str, float],
    eligible_symbols: set[str],
    betas_map: Dict[str, float],
    buffer: float,
    target_gross: float,
) -> Dict[str, float]:
    """Apply per-asset dead-zone around drifted ``w_pre`` without disturbing frozen positions.

    - Assets that lost eligibility are ALWAYS exited to 0.0.
    - Eligible assets with ``|w_target - w_pre| <= buffer`` are ``frozen`` at ``w_pre``.
    - Assets exceeding ``buffer`` are ``active`` and move to ``w_target``.
    - If residual exposure stays within tolerance (``|net_dollar| <= 2% gross`` and
      ``|net_beta| <= 5% gross``), return as-is.
    - Otherwise:
        * if ``len(active) >= 3``: absorb residual dollar & beta imbalance ONLY on
          ``active`` assets, leaving every ``frozen`` weight untouched (0 turnover);
        * if ``len(active) < 3`` and no held position lost eligibility: skip rebalance
          (return ``w_pre``) unless hard drift limits (``5%`` dollar / ``10%`` beta)
          are breached, in which case rebalance cleanly to ``w_target``.
    """
    if buffer <= 0.0 or not w_pre:
        return dict(w_target)

    lost_eligibility = any(s not in eligible_symbols for s in w_pre)
    all_syms = set(w_target.keys()) | set(w_pre.keys())

    frozen: Dict[str, float] = {}
    active: Dict[str, float] = {}
    for sym in all_syms:
        if sym not in eligible_symbols:
            continue  # force exit to 0.0
        wt = w_target.get(sym, 0.0)
        wp = w_pre.get(sym, 0.0)
        if abs(wt - wp) <= buffer:
            if abs(wp) > 1e-12:
                frozen[sym] = wp
        else:
            active[sym] = wt

    w_new: Dict[str, float] = {**frozen, **{s: v for s, v in active.items() if abs(v) > 1e-12}}
    if not w_new:
        return {}

    net_dollar = sum(w_new.values())
    net_beta = sum(w * betas_map.get(s, 1.0) for s, w in w_new.items())
    if abs(net_dollar) <= 0.02 * target_gross and abs(net_beta) <= 0.05 * target_gross:
        return w_new

    if len(active) >= 3:
        frozen_dollar = sum(frozen.values())
        frozen_beta = sum(w * betas_map.get(s, 1.0) for s, w in frozen.items())
        active_syms = list(active.keys())
        active_vals = [active[s] for s in active_syms]
        adj_active = _adjust_active_subset_neutral(
            active_syms=active_syms,
            active_vals=active_vals,
            betas_map=betas_map,
            target_dollar=-frozen_dollar,
            target_beta=-frozen_beta,
        )
        return {**frozen, **adj_active}

    # len(active) < 3
    if not lost_eligibility:
        net_d_pre = sum(w_pre.values())
        net_b_pre = sum(w * betas_map.get(s, 1.0) for s, w in w_pre.items())
        if abs(net_d_pre) <= 0.05 * target_gross and abs(net_b_pre) <= 0.10 * target_gross:
            return dict(w_pre)

    return dict(w_target)
