"""Bar-by-bar perpetual futures backtesting engine with weight drift & 8h funding accounting.

Strict anti-look-ahead and Lockbox invariants:
- By default (``unlock_lockbox_2026=False``), all rows with ``close_ts > 2025-12-31T23:59:59Z``
  are excluded BEFORE any factor or signal computation.
- Signal at ``close_ts = T`` determines target weights held over ``(T, T+1]``.
- Period ``(T, T+1]`` PnL uses price return ``close[T+1]/close[T] - 1`` and funding
  settled strictly in ``(T, T+1]`` (``realized_funding_event`` at ``T+1``).
- Before each rebalance, held weights drift by realized price moves (``w_pre``), and
  trading costs are charged on ``sum(|w_new - w_pre|)``.
- Any active position encountering ``funding_covered == False`` is logged explicitly
  (never silently masked).
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Dict, List, Optional

import polars as pl

from perpquant.factors import (
    DISCOVERY_END_ISO,
    DISCOVERY_START_ISO,
    UniverseConfig,
    add_btc_regime,
    apply_universe_mask,
    compute_factors,
)
from perpquant.ingest.config import parse_utc_ms

from .costs import COST_FLAT_15BPS, CostModel, attach_one_way_cost_bps
from .portfolio import (
    StrategyConfig,
    apply_no_trade_buffer,
    attach_strategy_signal,
    compute_neutral_weights,
)

LOGGER = logging.getLogger(__name__)

DISCOVERY_START_MS: int = parse_utc_ms(DISCOVERY_START_ISO)
DISCOVERY_END_MS: int = parse_utc_ms(DISCOVERY_END_ISO)


EQUITY_SCHEMA: Dict[str, pl.DataType] = {
    "close_ts": pl.Int64,
    "close_dt": pl.Datetime("ms", "UTC"),
    "year": pl.Int32,
    "btc_regime": pl.Utf8,
    "btc_ret": pl.Float64,
    "n_eligible": pl.Int32,
    "n_positions": pl.Int32,
    "gross_exposure": pl.Float64,
    "net_exposure": pl.Float64,
    "ex_ante_beta": pl.Float64,
    "price_pnl": pl.Float64,
    "funding_pnl": pl.Float64,
    "trading_cost": pl.Float64,
    "net_pnl": pl.Float64,
    "nav": pl.Float64,
    "turnover_1w": pl.Float64,
    "traded_notional": pl.Float64,
    "unfunded_flag": pl.Boolean,
}


@dataclass
class BacktestResult:
    """Complete output of a single bar-by-bar backtest run."""

    strategy: StrategyConfig
    cost_model: CostModel
    timeframe: str
    unlock_lockbox_2026: bool
    equity_df: pl.DataFrame
    unfunded_position_bars: int
    weights_history: Optional[Dict[int, Dict[str, float]]] = None


def prepare_backtest_panel(
    panel_df: pl.DataFrame,
    bars_per_day: int,
    universe_cfg: Optional[UniverseConfig] = None,
    start_ms: int = DISCOVERY_START_MS,
    unlock_lockbox_2026: bool = False,
) -> pl.DataFrame:
    """Apply Lockbox cutoff, universe mask, Stage 2 factors, BTC beta/vol, and regimes."""
    df = panel_df.filter(pl.col("close_ts") >= start_ms)
    if not unlock_lockbox_2026:
        df = df.filter(pl.col("close_ts") <= DISCOVERY_END_MS)

    u_cfg = universe_cfg or UniverseConfig(
        bars_per_day=bars_per_day,
        min_cross_section_size=12,
    )
    df = apply_universe_mask(df, u_cfg)
    df = compute_factors(df, bars_per_day=bars_per_day)
    df = add_btc_regime(df, bars_per_day=bars_per_day)
    df = df.with_columns(pl.col("close_dt").dt.year().cast(pl.Int32).alias("year"))
    return df.sort(["close_ts", "symbol"])


def run_backtest_from_prepared(
    prepared_df: pl.DataFrame,
    strategy_cfg: StrategyConfig,
    cost_model: CostModel = COST_FLAT_15BPS,
    timeframe: str = "1d",
    unlock_lockbox_2026: bool = False,
    record_weights: bool = False,
) -> BacktestResult:
    """Run bar-by-bar simulation on an already-prepared factor panel."""
    if not unlock_lockbox_2026 and not prepared_df.is_empty():
        prepared_df = prepared_df.filter(pl.col("close_ts") <= DISCOVERY_END_MS)

    df = attach_strategy_signal(prepared_df, strategy_cfg)
    df = attach_one_way_cost_bps(df, cost_model)
    df = df.filter(pl.col("bar_complete").fill_null(False)).sort(["close_ts", "symbol"])

    default_ow_bps = (
        cost_model.flat_rt_bps / 2.0
        if cost_model.mode == "flat"
        else cost_model.tier_bot_rt_bps / 2.0
    )

    nav = 1.0
    w_held: Dict[str, float] = {}
    prev_close: Dict[str, float] = {}
    unfunded_position_bars = 0
    weights_history: Optional[Dict[int, Dict[str, float]]] = {} if record_weights else None
    records: List[Dict[str, object]] = []

    cols_needed = [
        "close_ts",
        "close_dt",
        "year",
        "btc_regime",
        "symbol",
        "close",
        "btc_ret_1bar",
        "is_eligible",
        "funding_covered",
        "realized_funding_event",
        "rolling_beta_btc",
        "rolling_vol_30d",
        "strategy_signal",
        "one_way_cost_bps",
    ]
    slim = df.select(cols_needed)

    for _, grp in slim.group_by("close_ts", maintain_order=True):
        ts = int(grp["close_ts"][0])
        dt_val = grp["close_dt"][0]
        yr = int(grp["year"][0])
        regime = grp["btc_regime"][0]

        syms = grp["symbol"].to_list()
        closes = grp["close"].to_list()
        btc_rets = grp["btc_ret_1bar"].to_list()
        elig_flags = grp["is_eligible"].to_list()
        fund_covs = grp["funding_covered"].to_list()
        fund_events = grp["realized_funding_event"].to_list()
        betas = grp["rolling_beta_btc"].to_list()
        vols = grp["rolling_vol_30d"].to_list()
        sigs = grp["strategy_signal"].to_list()
        cost_bps_list = grp["one_way_cost_bps"].to_list()

        close_map: Dict[str, float] = {}
        fund_cov_map: Dict[str, bool] = {}
        fund_evt_map: Dict[str, Optional[float]] = {}
        beta_map: Dict[str, float] = {}
        cost_map: Dict[str, float] = {}
        eligible_set: set[str] = set()

        btc_ret = 0.0
        for b_r in btc_rets:
            if b_r is not None and math.isfinite(b_r):
                btc_ret = float(b_r)
                break

        for i, sym in enumerate(syms):
            c_px = closes[i]
            if c_px is not None and math.isfinite(c_px) and c_px > 0.0:
                close_map[sym] = float(c_px)
            fund_cov_map[sym] = bool(fund_covs[i]) if fund_covs[i] is not None else False
            fund_evt_map[sym] = fund_events[i]
            if betas[i] is not None and math.isfinite(betas[i]):
                beta_map[sym] = float(betas[i])
            if cost_bps_list[i] is not None and math.isfinite(cost_bps_list[i]):
                cost_map[sym] = float(cost_bps_list[i])
            if elig_flags[i]:
                eligible_set.add(sym)

        # ------------------------------------------------------------------
        # 1. Realize PnL over (T_prev, T] from w_held & compute drifted w_pre
        # ------------------------------------------------------------------
        price_pnl = 0.0
        funding_pnl = 0.0
        bar_unfunded = False
        w_pre: Dict[str, float] = {}

        if w_held:
            ret_by_sym: Dict[str, float] = {}
            raw_funding_pnl = 0.0
            for sym, w in w_held.items():
                p_prev = prev_close.get(sym)
                p_curr = close_map.get(sym)
                r_px = (p_curr / p_prev - 1.0) if (p_prev and p_curr and p_prev > 0.0) else 0.0
                ret_by_sym[sym] = r_px
                price_pnl += w * r_px

                if not fund_cov_map.get(sym, False):
                    unfunded_position_bars += 1
                    bar_unfunded = True
                    LOGGER.warning(
                        "Unfunded active position at %s for %s (w=%.4f)", dt_val, sym, w
                    )
                else:
                    f_evt = fund_evt_map.get(sym)
                    if f_evt is not None and math.isfinite(f_evt):
                        # Long pays positive funding; Short receives positive funding
                        raw_funding_pnl += -w * float(f_evt)

            # Apply funding basis haircut ONCE per bar at portfolio net level
            funding_pnl = cost_model.apply_funding_haircut(raw_funding_pnl)

            eq_mult = max(1e-6, 1.0 + price_pnl + funding_pnl)
            for sym, w in w_held.items():
                w_pre[sym] = w * (1.0 + ret_by_sym[sym]) / eq_mult

        # ------------------------------------------------------------------
        # 2. Compute target weights at T (strictly <= T), apply buffer & fees
        # ------------------------------------------------------------------
        w_target = compute_neutral_weights(
            symbols=syms,
            signals=sigs,
            vols=vols,
            betas=betas,
            target_gross=strategy_cfg.target_gross,
            max_asset_leg_share=strategy_cfg.max_asset_leg_share,
            min_cross_section=strategy_cfg.min_cross_section,
            vol_floor_ann=strategy_cfg.vol_floor_ann,
        )

        if not w_target:
            w_new: Dict[str, float] = {}
        else:
            w_new = apply_no_trade_buffer(
                w_target=w_target,
                w_pre=w_pre,
                eligible_symbols=eligible_set,
                betas_map=beta_map,
                buffer=strategy_cfg.no_trade_buffer,
                target_gross=strategy_cfg.target_gross,
            )

        all_syms = set(w_pre.keys()) | set(w_new.keys())
        traded_notional = 0.0
        trading_cost = 0.0
        for sym in all_syms:
            dw = abs(w_new.get(sym, 0.0) - w_pre.get(sym, 0.0))
            if dw > 0.0:
                traded_notional += dw
                ow_bps = cost_map.get(sym, default_ow_bps)
                trading_cost += dw * (ow_bps / 10_000.0)

        turnover_1w = 0.5 * traded_notional
        net_pnl = price_pnl + funding_pnl - trading_cost
        nav *= max(1e-6, 1.0 + net_pnl)

        gross_exp = sum(abs(v) for v in w_new.values())
        net_exp = sum(w_new.values())
        ex_ante_beta = sum(v * beta_map.get(s, 1.0) for s, v in w_new.items())

        records.append(
            {
                "close_ts": ts,
                "close_dt": dt_val,
                "year": yr,
                "btc_regime": regime,
                "btc_ret": btc_ret,
                "n_eligible": len(eligible_set),
                "n_positions": len(w_new),
                "gross_exposure": gross_exp,
                "net_exposure": net_exp,
                "ex_ante_beta": ex_ante_beta,
                "price_pnl": price_pnl,
                "funding_pnl": funding_pnl,
                "trading_cost": trading_cost,
                "net_pnl": net_pnl,
                "nav": nav,
                "turnover_1w": turnover_1w,
                "traded_notional": traded_notional,
                "unfunded_flag": bar_unfunded,
            }
        )

        if weights_history is not None:
            weights_history[ts] = dict(w_new)

        w_held = w_new
        prev_close.update(close_map)

    equity_df = pl.DataFrame(records, schema=EQUITY_SCHEMA) if records else pl.DataFrame(schema=EQUITY_SCHEMA)
    return BacktestResult(
        strategy=strategy_cfg,
        cost_model=cost_model,
        timeframe=timeframe,
        unlock_lockbox_2026=unlock_lockbox_2026,
        equity_df=equity_df,
        unfunded_position_bars=unfunded_position_bars,
        weights_history=weights_history,
    )


def run_backtest(
    panel_df: pl.DataFrame,
    strategy_cfg: StrategyConfig,
    cost_model: CostModel = COST_FLAT_15BPS,
    timeframe: str = "1d",
    universe_cfg: Optional[UniverseConfig] = None,
    start_ms: int = DISCOVERY_START_MS,
    unlock_lockbox_2026: bool = False,
    record_weights: bool = False,
) -> BacktestResult:
    """End-to-end convenience wrapper: prepare factor panel + run bar-by-bar simulation."""
    bars_per_day = 6 if timeframe == "4h" else 1
    prepared = prepare_backtest_panel(
        panel_df=panel_df,
        bars_per_day=bars_per_day,
        universe_cfg=universe_cfg,
        start_ms=start_ms,
        unlock_lockbox_2026=unlock_lockbox_2026,
    )
    return run_backtest_from_prepared(
        prepared_df=prepared,
        strategy_cfg=strategy_cfg,
        cost_model=cost_model,
        timeframe=timeframe,
        unlock_lockbox_2026=unlock_lockbox_2026,
        record_weights=record_weights,
    )
