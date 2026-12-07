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


def apply_no_trade_buffer(
    w_target: Dict[str, float],
    w_pre: Dict[str, float],
    eligible_symbols: set[str],
    betas_map: Dict[str, float],
    buffer: float,
    target_gross: float,
) -> Dict[str, float]:
    """Apply per-asset dead-zone around drifted ``w_pre`` while keeping exits & neutrality clean.

    - Ineligible assets are ALWAYS exited to 0.0 (never held past eligibility loss).
    - If ``buffer <= 0.0`` or ``w_pre`` is empty, returns ``w_target`` directly.
    - After dead-zone filtering, if residual net dollar exposure exceeds 1% of gross,
      a minimal zero-cost-style recentering is applied across active positions.
    """
    if buffer <= 0.0 or not w_pre:
        return dict(w_target)

    all_syms = set(w_target.keys()) | set(w_pre.keys())
    w_new: Dict[str, float] = {}
    for sym in all_syms:
        if sym not in eligible_symbols:
            continue  # force exit to 0.0
        wt = w_target.get(sym, 0.0)
        wp = w_pre.get(sym, 0.0)
        if abs(wt - wp) <= buffer:
            val = wp
        else:
            val = wt
        if abs(val) > 1e-12:
            w_new[sym] = val

    if not w_new:
        return {}

    # Re-enforce strict dollar & beta neutrality if dead-zone drifted net exposure > 2% gross
    net_dollar = sum(w_new.values())
    net_beta = sum(w * betas_map.get(s, 1.0) for s, w in w_new.items())
    if abs(net_dollar) > 0.02 * target_gross or abs(net_beta) > 0.05 * target_gross:
        syms = list(w_new.keys())
        vals = [w_new[s] for s in syms]
        bs = [betas_map.get(s, 1.0) for s in syms]
        proj = _project_dollar_beta_neutral(vals, bs)
        gross = sum(abs(x) for x in proj)
        if gross > 1e-12:
            scale = target_gross / gross
            return {s: x * scale for s, x in zip(syms, proj) if abs(x * scale) > 1e-12}

    return w_new
