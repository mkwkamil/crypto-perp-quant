"""Anti-look-ahead, accounting, neutrality projection, and Lockbox 2026 unit tests."""

from __future__ import annotations

import math
import unittest
from typing import Dict, List

import polars as pl

from perpquant.backtest import (
    COST_FLAT_15BPS,
    COST_FUNDING_HAIRCUT_20,
    DISCOVERY_END_MS,
    CostModel,
    StrategyConfig,
    compute_neutral_weights,
    run_backtest,
    run_backtest_from_prepared,
)
from perpquant.factors import UniverseConfig
from perpquant.ingest.config import DAY_MS, parse_utc_ms


def _make_synthetic_1d_panel(
    start_iso: str = "2024-01-01T00:00:00Z",
    n_days: int = 120,
    n_assets: int = 14,
) -> pl.DataFrame:
    syms = ["BTC"] + [f"ALT{i}" for i in range(1, n_assets)]
    t0 = parse_utc_ms(start_iso)
    rows: List[Dict[str, object]] = []

    for s_idx, sym in enumerate(syms):
        px = 100.0 * (s_idx + 1)
        for i in range(n_days):
            open_ts = t0 + i * DAY_MS
            close_ts = open_ts + DAY_MS
            btc_r = 0.015 * math.sin(i * 0.21) + 0.0005
            idio = 0.010 * math.cos(i * (0.14 + 0.02 * s_idx) + s_idx)
            r = btc_r if sym == "BTC" else (0.7 + 0.12 * s_idx) * btc_r + idio
            px = max(1.0, px * (1.0 + r))
            vol_q = 15_000_000.0 + 3_000_000.0 * (s_idx + 1)
            b_delta = vol_q * (0.15 * math.sin(i * 0.19 + s_idx))
            fr = 0.0003 * (1.0 + math.cos(i * 0.15 + s_idx))  # 3 settlements summed per 1d

            rows.append(
                {
                    "symbol": sym,
                    "open_ts": open_ts,
                    "close_ts": close_ts,
                    "open": px * 0.995,
                    "high": px * 1.01,
                    "low": px * 0.99,
                    "close": px,
                    "volume_quote": vol_q,
                    "mark_close": px * (1.0 + 0.0005 * math.sin(i * 0.3 + s_idx)),
                    "index_close": px,
                    "mark_index_basis_bps": 5.0 * math.sin(i * 0.3 + s_idx),
                    "funding_covered": True,
                    "is_funding_bar": True,
                    "funding_count": 3,
                    "funding_rate_event": fr,
                    "realized_funding_event": fr,
                    "funding_source": "binance_archive",
                    "last_funding_rate": fr / 3.0,
                    "binance_volume_quote": vol_q * 1.4,
                    "binance_delta_quote": b_delta,
                    "bar_complete": True,
                }
            )

    return (
        pl.DataFrame(rows)
        .with_columns(
            pl.from_epoch(pl.col("open_ts"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("open_dt"),
            pl.from_epoch(pl.col("close_ts"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("close_dt"),
        )
        .sort(["symbol", "open_ts"])
    )


class TestBacktestInstitutional(unittest.TestCase):
    def test_dollar_and_beta_neutral_projection(self) -> None:
        syms = [f"S{i}" for i in range(16)]
        sigs = [math.sin(i * 0.7) * 2.0 + 0.4 for i in range(16)]
        vols = [0.4 + 0.1 * (i % 5) for i in range(16)]
        betas = [0.6 + 0.12 * i for i in range(16)]

        w = compute_neutral_weights(
            symbols=syms,
            signals=sigs,
            vols=vols,
            betas=betas,
            target_gross=1.0,
            max_asset_leg_share=0.15,
            min_cross_section=12,
        )
        self.assertEqual(len(w), 16)
        net_dollar = sum(w.values())
        gross = sum(abs(v) for v in w.values())
        net_beta = sum(w[s] * b for s, b in zip(syms, betas))
        max_abs = max(abs(v) for v in w.values())

        self.assertAlmostEqual(net_dollar, 0.0, places=9)
        self.assertAlmostEqual(net_beta, 0.0, places=9)
        self.assertAlmostEqual(gross, 1.0, places=9)
        self.assertLessEqual(max_abs, 0.15 * 0.5 + 1e-6)

    def test_future_perturbation_zero_leakage(self) -> None:
        df = _make_synthetic_1d_panel(n_days=100, n_assets=14)
        cutoff_ts = parse_utc_ms("2024-01-01T00:00:00Z") + 75 * DAY_MS
        u_cfg = UniverseConfig(bars_per_day=1, warmup_days=30, min_daily_volume_usd=1_000_000.0)
        strat = StrategyConfig(name="S3_BLEND_50_50", mode="S3_BLEND_50_50", no_trade_buffer=0.01)

        base_res = run_backtest(df, strat, COST_FLAT_15BPS, "1d", u_cfg, record_weights=True)

        pert_df = df.with_columns(
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("close") * 42.0)
            .otherwise(pl.col("close"))
            .alias("close"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("realized_funding_event") * -30.0)
            .otherwise(pl.col("realized_funding_event"))
            .alias("realized_funding_event"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("binance_delta_quote") * -15.0)
            .otherwise(pl.col("binance_delta_quote"))
            .alias("binance_delta_quote"),
        )
        pert_res = run_backtest(pert_df, strat, COST_FLAT_15BPS, "1d", u_cfg, record_weights=True)

        b_pre = base_res.equity_df.filter(pl.col("close_ts") <= cutoff_ts).sort("close_ts")
        p_pre = pert_res.equity_df.filter(pl.col("close_ts") <= cutoff_ts).sort("close_ts")
        self.assertEqual(b_pre.height, p_pre.height)

        for col in ("nav", "price_pnl", "funding_pnl", "trading_cost", "net_pnl", "turnover_1w"):
            for bv, pv in zip(b_pre[col].to_list(), p_pre[col].to_list()):
                self.assertAlmostEqual(bv, pv, delta=1e-12, msg=f"Leakage in {col}")

        assert base_res.weights_history is not None and pert_res.weights_history is not None
        for ts in b_pre["close_ts"].to_list():
            bw = base_res.weights_history[ts]
            pw = pert_res.weights_history[ts]
            self.assertEqual(set(bw.keys()), set(pw.keys()))
            for k in bw:
                self.assertAlmostEqual(bw[k], pw[k], delta=1e-12)

    def test_accounting_weight_drift_fees_and_funding_sign(self) -> None:
        # 12 assets on 2 days; verify exact price PnL, funding sign (Long pays / Short receives),
        # drifted weight w_pre, trading cost on |w_new - w_pre|, and -20% funding haircut.
        t0 = parse_utc_ms("2024-01-01T00:00:00Z")
        t1 = t0 + DAY_MS
        t2 = t1 + DAY_MS
        syms = [f"A{i}" for i in range(12)]
        rows = []
        for idx, sym in enumerate(syms):
            # Constant carry signal so target weights stay identical across t1 and t2
            # Lower funding on A0..A5 -> Long (+), higher funding on A6..A11 -> Short (-)
            f_sig = -0.001 * (6 - idx) if idx < 6 else 0.001 * (idx - 5)
            # Day 1->2 price moves: A0..A5 rise +10%, A6..A11 flat 0%
            p1 = 100.0
            p2 = 110.0 if idx < 6 else 100.0
            # Day 2 settled funding: +0.002 on A6..A11 (shorts receive), 0.0 on A0..A5
            f2 = 0.002 if idx >= 6 else 0.0
            beta = 1.0  # equal beta -> pure dollar-neutral weights
            for ts, px, f_evt in [(t1, p1, f_sig), (t2, p2, f2)]:
                rows.append(
                    {
                        "symbol": sym,
                        "open_ts": ts - DAY_MS,
                        "close_ts": ts,
                        "close_dt": ts,
                        "year": 2024,
                        "btc_regime": "Sideways",
                        "close": px,
                        "btc_ret_1bar": 0.0,
                        "is_eligible": True,
                        "bar_complete": True,
                        "funding_covered": True,
                        "realized_funding_event": f_evt,
                        "rolling_beta_btc": beta,
                        "rolling_vol_30d": 0.50,
                        "rolling_daily_vol_med_30d": 20_000_000.0,
                        "funding_carry_3d": f_sig,
                        "flow_price_div_3d": 0.0,
                    }
                )

        prepared = pl.DataFrame(rows).with_columns(
            pl.from_epoch(pl.col("close_dt"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("close_dt")
        )
        strat = StrategyConfig(
            name="S1_CARRY",
            mode="S1_CARRY",
            ewma_span_carry=1,
            target_gross=1.0,
            max_asset_leg_share=0.50,
            no_trade_buffer=0.0,
            min_cross_section=12,
        )
        res = run_backtest_from_prepared(
            prepared, strat, COST_FLAT_15BPS, timeframe="1d", record_weights=True
        )
        r0 = res.equity_df.row(0, named=True)
        r1 = res.equity_df.row(1, named=True)

        # Bar 0 (entry from flat): gross=1.0 -> traded_notional=1.0 -> cost = 1.0 * 7.5 bps = 0.00075
        self.assertAlmostEqual(r0["traded_notional"], 1.0, places=9)
        self.assertAlmostEqual(r0["trading_cost"], 0.00075, places=9)

        # Bar 1: Long leg (+0.50) gained +10% -> price_pnl = +0.05;
        # Short leg (-0.50) received +0.002 positive funding -> funding_pnl = +0.50 * 0.002 = +0.001!
        self.assertAlmostEqual(r1["price_pnl"], 0.05, places=6)
        self.assertAlmostEqual(r1["funding_pnl"], 0.001, places=6)
        # Because long leg drifted up to 0.55/1.051 and short leg drifted to -0.50/1.051,
        # rebalancing back to +/-0.50 MUST incur non-zero drift turnover!
        self.assertGreater(r1["traded_notional"], 0.04)

        # Verify -20% funding haircut reduces positive funding_pnl from 0.001 to 0.0008
        res_hc = run_backtest_from_prepared(
            prepared, strat, COST_FUNDING_HAIRCUT_20, timeframe="1d"
        )
        self.assertAlmostEqual(res_hc.equity_df.row(1, named=True)["funding_pnl"], 0.0008, places=6)

    def test_lockbox_2026_strictly_excluded_by_default(self) -> None:
        # Panel spans 2025-10-01 -> 2026-02-28 (150 days)
        df = _make_synthetic_1d_panel(start_iso="2025-10-01T00:00:00Z", n_days=150, n_assets=14)
        u_cfg = UniverseConfig(bars_per_day=1, warmup_days=30, min_daily_volume_usd=1_000_000.0)
        strat = StrategyConfig(name="S1_CARRY", mode="S1_CARRY")

        res_locked = run_backtest(df, strat, COST_FLAT_15BPS, "1d", u_cfg, unlock_lockbox_2026=False)
        self.assertLessEqual(int(res_locked.equity_df["close_ts"].max()), DISCOVERY_END_MS)
        self.assertNotIn(2026, res_locked.equity_df["year"].unique().to_list())

        res_open = run_backtest(df, strat, COST_FLAT_15BPS, "1d", u_cfg, unlock_lockbox_2026=True)
        self.assertIn(2026, res_open.equity_df["year"].unique().to_list())

    def test_funding_haircut_applied_at_portfolio_level_not_per_asset(self) -> None:
        # Both longs AND shorts have positive funding rate (longs pay -0.0005, shorts receive +0.0010 -> net +0.0005).
        # Portfolio-level 20% haircut MUST yield +0.0005 * 0.8 = +0.0004 (NOT -0.0005*1.2 + 0.0010*0.8 = +0.0002!).
        t0 = parse_utc_ms("2024-01-01T00:00:00Z")
        t1 = t0 + DAY_MS
        t2 = t1 + DAY_MS
        syms = [f"A{i}" for i in range(12)]
        rows = []
        for idx, sym in enumerate(syms):
            f_sig = -0.001 if idx < 6 else +0.001
            f2 = 0.001 if idx < 6 else 0.002  # longs (+0.50 total) pay 0.0005; shorts (-0.50 total) receive 0.0010
            for ts, f_evt in [(t1, f_sig), (t2, f2)]:
                rows.append(
                    {
                        "symbol": sym,
                        "open_ts": ts - DAY_MS,
                        "close_ts": ts,
                        "close_dt": ts,
                        "year": 2024,
                        "btc_regime": "Sideways",
                        "close": 100.0,
                        "btc_ret_1bar": 0.0,
                        "is_eligible": True,
                        "bar_complete": True,
                        "funding_covered": True,
                        "realized_funding_event": f_evt,
                        "rolling_beta_btc": 1.0,
                        "rolling_vol_30d": 0.50,
                        "rolling_daily_vol_med_30d": 20_000_000.0,
                        "funding_carry_3d": f_sig,
                        "flow_price_div_3d": 0.0,
                    }
                )
        prepared = pl.DataFrame(rows).with_columns(
            pl.from_epoch(pl.col("close_dt"), time_unit="ms")
            .dt.replace_time_zone("UTC")
            .alias("close_dt")
        )
        strat = StrategyConfig(
            name="S1_CARRY",
            mode="S1_CARRY",
            ewma_span_carry=1,
            target_gross=1.0,
            max_asset_leg_share=0.50,
            no_trade_buffer=0.0,
            min_cross_section=12,
        )
        res_base = run_backtest_from_prepared(prepared, strat, COST_FLAT_15BPS, timeframe="1d")
        res_hc = run_backtest_from_prepared(prepared, strat, COST_FUNDING_HAIRCUT_20, timeframe="1d")

        base_f = res_base.equity_df.row(1, named=True)["funding_pnl"]
        hc_f = res_hc.equity_df.row(1, named=True)["funding_pnl"]
        self.assertAlmostEqual(base_f, 0.0005, places=7)
        self.assertAlmostEqual(hc_f, 0.0004, places=7)

    def test_no_trade_buffer_never_trades_frozen_positions(self) -> None:
        from perpquant.backtest.portfolio import apply_no_trade_buffer

        # 6 frozen positions (|wt - wp| <= 0.02) + 4 active positions that create >2% net dollar imbalance
        w_pre = {
            "F1": +0.10, "F2": +0.10, "F3": +0.05,
            "F4": -0.10, "F5": -0.10, "F6": -0.05,
            "A1": +0.15, "A2": +0.10, "A3": -0.15, "A4": -0.10,
        }
        w_target = {
            "F1": +0.11, "F2": +0.09, "F3": +0.06,  # all within buffer=0.02
            "F4": -0.11, "F5": -0.09, "F6": -0.06,  # all within buffer=0.02
            "A1": +0.25, "A2": +0.18, "A3": -0.05, "A4": -0.20,  # active (imbalance +0.18 > 0.02)
        }
        betas = {
            "F1": 1.0, "F2": 1.2, "F3": 0.8, "F4": 1.1, "F5": 0.9, "F6": 1.0,
            "A1": 1.5, "A2": 0.7, "A3": 1.3, "A4": 0.9,
        }
        w_new = apply_no_trade_buffer(
            w_target=w_target,
            w_pre=w_pre,
            eligible_symbols=set(w_pre.keys()),
            betas_map=betas,
            buffer=0.02,
            target_gross=1.0,
        )
        # Frozen weights MUST remain 100% identical to w_pre (zero turnover!)
        for f_sym in ("F1", "F2", "F3", "F4", "F5", "F6"):
            self.assertAlmostEqual(w_new[f_sym], w_pre[f_sym], places=12)
        # Overall portfolio MUST be strictly dollar-neutral and beta-neutral
        self.assertAlmostEqual(sum(w_new.values()), 0.0, places=9)
        self.assertAlmostEqual(sum(w_new[s] * betas[s] for s in w_new), 0.0, places=9)

        # Case 2: len(active) < 3 and drift within hard limits -> skip rebalance (return w_pre exactly)
        w_target_small = dict(w_pre)
        w_target_small["A1"] = +0.25  # only 1 active asset (> buffer)
        w_skip = apply_no_trade_buffer(
            w_target=w_target_small,
            w_pre=w_pre,
            eligible_symbols=set(w_pre.keys()),
            betas_map=betas,
            buffer=0.02,
            target_gross=1.0,
        )
        self.assertEqual(w_skip, w_pre)


if __name__ == "__main__":
    unittest.main()
