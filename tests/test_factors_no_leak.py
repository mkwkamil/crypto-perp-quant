"""Anti-look-ahead, Beta-Neutrality, Newey-West HAC, Turnover, and Lockbox unit tests."""

from __future__ import annotations

import math
import unittest
from typing import Dict, List

import polars as pl

from perpquant.factors import (
    FACTOR_SPECS,
    AuditConfig,
    FactorSpec,
    UniverseConfig,
    add_btc_regime,
    add_forward_targets,
    apply_universe_mask,
    compute_factors,
    compute_top_bottom_economics,
    newey_west_tstat,
    plain_tstat,
    run_factor_audit,
)
from perpquant.ingest.config import FOUR_HOUR_MS, parse_utc_ms


def _make_synthetic_4h_panel(
    start_iso: str = "2024-01-01T00:00:00Z",
    n_bars: int = 320,
    symbols: List[str] | None = None,
) -> pl.DataFrame:
    syms = symbols or ["BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "AVAX", "LINK"]
    t0 = parse_utc_ms(start_iso)
    rows: List[Dict[str, object]] = []

    for s_idx, sym in enumerate(syms):
        px = 100.0 * (s_idx + 1)
        for i in range(n_bars):
            open_ts = t0 + i * FOUR_HOUR_MS
            close_ts = open_ts + FOUR_HOUR_MS
            # Deterministic smooth + idiosyncratic price wave (no RNG dependency)
            btc_wave = 0.008 * math.sin(i * 0.17) + 0.0004
            idio = 0.005 * math.cos(i * (0.11 + 0.03 * s_idx) + s_idx)
            ret = btc_wave if sym == "BTC" else (1.2 + 0.15 * s_idx) * btc_wave + idio
            px = max(1.0, px * (1.0 + ret))
            vol_q = 20_000_000.0 + 5_000_000.0 * math.sin(i * 0.2 + s_idx)
            b_delta = vol_q * (0.12 * math.sin(i * 0.13 + s_idx))
            is_fund = (i % 2) == 1  # every 8h on 4h bars
            fr = (0.0001 + 0.00005 * math.cos(i * 0.1 + s_idx)) if is_fund else 0.0

            rows.append(
                {
                    "symbol": sym,
                    "open_ts": open_ts,
                    "close_ts": close_ts,
                    "open": px * 0.999,
                    "high": px * 1.005,
                    "low": px * 0.995,
                    "close": px,
                    "volume_quote": vol_q,
                    "mark_close": px * (1.0 + 0.0003 * math.sin(i * 0.25 + s_idx)),
                    "index_close": px,
                    "mark_index_basis_bps": 3.0 * math.sin(i * 0.25 + s_idx),
                    "funding_covered": True,
                    "is_funding_bar": is_fund,
                    "funding_count": 1 if is_fund else 0,
                    "funding_rate_event": fr,
                    "realized_funding_event": fr,
                    "funding_source": "binance_archive" if is_fund else None,
                    "last_funding_rate": 0.0001,
                    "binance_volume_quote": vol_q * 1.5,
                    "binance_delta_quote": b_delta,
                    "bar_complete": True,
                }
            )

    df = pl.DataFrame(rows).with_columns(
        pl.from_epoch(pl.col("open_ts"), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("open_dt"),
        pl.from_epoch(pl.col("close_ts"), time_unit="ms")
        .dt.replace_time_zone("UTC")
        .alias("close_dt"),
    )
    return df.sort(["symbol", "open_ts"])


class TestFactorsInstitutional(unittest.TestCase):
    def test_future_perturbation_zero_leakage(self) -> None:
        df = _make_synthetic_4h_panel(n_bars=300)
        u_cfg = UniverseConfig(bars_per_day=6, warmup_days=30, min_daily_volume_usd=1_000_000.0)

        cutoff_ts = parse_utc_ms("2024-01-01T00:00:00Z") + 240 * FOUR_HOUR_MS

        # Run pipeline on original data
        base = add_btc_regime(compute_factors(apply_universe_mask(df, u_cfg), bars_per_day=6), bars_per_day=6)

        # Severely perturb ALL rows strictly after cutoff_ts
        perturbed_df = df.with_columns(
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("close") * 77.7)
            .otherwise(pl.col("close"))
            .alias("close"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("volume_quote") * 0.0001)
            .otherwise(pl.col("volume_quote"))
            .alias("volume_quote"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("realized_funding_event") * -50.0)
            .otherwise(pl.col("realized_funding_event"))
            .alias("realized_funding_event"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("binance_delta_quote") * -10.0)
            .otherwise(pl.col("binance_delta_quote"))
            .alias("binance_delta_quote"),
            pl.when(pl.col("open_ts") >= cutoff_ts)
            .then(pl.col("mark_index_basis_bps") + 500.0)
            .otherwise(pl.col("mark_index_basis_bps"))
            .alias("mark_index_basis_bps"),
        )
        pert = add_btc_regime(
            compute_factors(apply_universe_mask(perturbed_df, u_cfg), bars_per_day=6),
            bars_per_day=6,
        )

        # Compare every row with close_ts <= cutoff_ts
        b_pre = base.filter(pl.col("close_ts") <= cutoff_ts).sort(["symbol", "open_ts"])
        p_pre = pert.filter(pl.col("close_ts") <= cutoff_ts).sort(["symbol", "open_ts"])
        self.assertEqual(b_pre.height, p_pre.height)
        self.assertTrue((b_pre["is_eligible"] == p_pre["is_eligible"]).all())
        self.assertTrue((b_pre["cs_eligible_count"] == p_pre["cs_eligible_count"]).all())
        self.assertEqual(b_pre["btc_regime"].to_list(), p_pre["btc_regime"].to_list())

        check_cols = (
            ["rolling_beta_btc", "rolling_vol_30d"]
            + [s.name for s in FACTOR_SPECS]
            + [f"rank_{s.name}" for s in FACTOR_SPECS]
        )
        for col in check_cols:
            b_vals = b_pre[col].to_list()
            p_vals = p_pre[col].to_list()
            for bv, pv in zip(b_vals, p_vals):
                if bv is None or pv is None:
                    self.assertIsNone(bv, f"Null mismatch in {col}")
                    self.assertIsNone(pv, f"Null mismatch in {col}")
                else:
                    self.assertAlmostEqual(
                        bv, pv, delta=1e-12, msg=f"Future leakage detected in column {col}"
                    )

    def test_beta_neutral_return_and_funding_sign(self) -> None:
        t0 = parse_utc_ms("2024-01-01T00:00:00Z")
        rows = [
            # BTC: close 100 -> 110 (+10%), funding 0.0 -> total = +0.10
            {"symbol": "BTC", "open_ts": t0, "close_ts": t0 + FOUR_HOUR_MS, "close": 100.0, "realized_funding_event": 0.0, "funding_covered": True, "rolling_beta_btc": 1.0},
            {"symbol": "BTC", "open_ts": t0 + FOUR_HOUR_MS, "close_ts": t0 + 2 * FOUR_HOUR_MS, "close": 110.0, "realized_funding_event": 0.0, "funding_covered": True, "rolling_beta_btc": 1.0},
            # ALT: close 100 -> 122 (+22%), funding +0.01 paid by longs -> total = +0.21; beta=2.0 -> BN = 0.21 - 2.0*0.10 = +0.01
            {"symbol": "ALT", "open_ts": t0, "close_ts": t0 + FOUR_HOUR_MS, "close": 100.0, "realized_funding_event": 0.0, "funding_covered": True, "rolling_beta_btc": 2.0},
            {"symbol": "ALT", "open_ts": t0 + FOUR_HOUR_MS, "close_ts": t0 + 2 * FOUR_HOUR_MS, "close": 122.0, "realized_funding_event": 0.01, "funding_covered": True, "rolling_beta_btc": 2.0},
        ]
        df = pl.DataFrame(rows)
        out = add_forward_targets(df, horizons=[1], interval_ms=FOUR_HOUR_MS)
        alt_r0 = out.filter((pl.col("symbol") == "ALT") & (pl.col("open_ts") == t0)).row(0, named=True)
        self.assertAlmostEqual(alt_r0["fwd_price_ret_1"], 0.22, places=9)
        self.assertAlmostEqual(alt_r0["fwd_funding_sum_1"], 0.01, places=9)
        self.assertAlmostEqual(alt_r0["fwd_total_ret_1"], 0.21, places=9)
        self.assertAlmostEqual(alt_r0["fwd_bn_ret_1"], 0.01, places=9)

    def test_newey_west_hac_penalizes_overlapping_autocorrelation(self) -> None:
        # Overlapping 6-bar moving sum of IID shocks -> positive MA(5) autocorrelation
        import random

        rng = random.Random(42)
        innovations = [rng.gauss(0.02, 0.10) for _ in range(400)]
        overlapping = [sum(innovations[i : i + 6]) / 6.0 for i in range(380)]

        mean_iid, t_iid, _ = plain_tstat(overlapping)
        mean_hac, t_hac, _ = newey_west_tstat(overlapping, max_lag=int(1.5 * 6))

        self.assertAlmostEqual(mean_iid, mean_hac, places=12)
        self.assertGreater(t_iid, t_hac * 1.4)

    def test_top_bottom_turnover_and_net_spread(self) -> None:
        t0 = parse_utc_ms("2024-01-01T00:00:00Z")
        syms = [f"A{i}" for i in range(10)]
        # Static signal -> 0 turnover; flipping signal -> 2.0 one-way turnover (full flip of Long & Short)
        static_rows = []
        flip_rows = []
        for step in range(4):
            ts = t0 + (step + 1) * FOUR_HOUR_MS
            for i, sym in enumerate(syms):
                sig_static = float(i)
                sig_flip = float(i if step % 2 == 0 else (9 - i))
                # Top 2 get +50 bps price, Bottom 2 get -50 bps price -> +100 bps spread
                ret = 0.0050 if (sig_static >= 8) else (-0.0050 if sig_static <= 1 else 0.0)
                ret_flip = 0.0050 if (sig_flip >= 8) else (-0.0050 if sig_flip <= 1 else 0.0)
                static_rows.append(
                    {"close_ts": ts, "year": 2024, "symbol": sym, "sig": sig_static, "fwd_price_ret_1": ret, "fwd_funding_sum_1": 0.0, "fwd_bn_ret_1": ret}
                )
                flip_rows.append(
                    {"close_ts": ts, "year": 2024, "symbol": sym, "sig": sig_flip, "fwd_price_ret_1": ret_flip, "fwd_funding_sum_1": 0.0, "fwd_bn_ret_1": ret_flip}
                )

        econ_static = compute_top_bottom_economics(
            pl.DataFrame(static_rows), "sig", horizon=1, quantile_frac=0.20, min_cs=6,
            fee_one_way_base_bps=7.5, fee_one_way_opt_bps=5.0,
        )
        self.assertAlmostEqual(econ_static["turnover_one_way"], 0.0, places=9)
        self.assertAlmostEqual(econ_static["total_spread_bps"], 100.0, places=6)
        self.assertAlmostEqual(econ_static["net_spread_15bps"], 100.0, places=6)

        econ_flip = compute_top_bottom_economics(
            pl.DataFrame(flip_rows), "sig", horizon=1, quantile_frac=0.20, min_cs=6,
            fee_one_way_base_bps=7.5, fee_one_way_opt_bps=5.0,
        )
        self.assertAlmostEqual(econ_flip["turnover_one_way"], 2.0, places=9)
        # Cost = 2 * 2.0 * 7.5 = 30 bps
        self.assertAlmostEqual(econ_flip["net_spread_15bps"], 70.0, places=6)
        self.assertAlmostEqual(econ_flip["net_spread_10bps"], 80.0, places=6)

    def test_lockbox_2026_excluded_by_default(self) -> None:
        # Panel straddling 2025-11-01 -> 2026-02-01 (550 4h bars ≈ 91 days)
        df = _make_synthetic_4h_panel(start_iso="2025-11-01T00:00:00Z", n_bars=550)
        cfg = AuditConfig(
            timeframe="4h",
            horizons=(1, 6),
            primary_horizon=6,
            include_holdout=False,
        )
        u_cfg = UniverseConfig(bars_per_day=6, warmup_days=30, min_daily_volume_usd=1_000_000.0)
        res = run_factor_audit(df, cfg, u_cfg, factor_specs=(FACTOR_SPECS[0],))
        self.assertEqual(res["years"], [2025])
        self.assertNotIn(2026, res["years"])

    def test_transforms_reject_nan_inf_and_enforce_min_valid(self) -> None:
        from perpquant.factors.transforms import cs_rank_expr, cs_zscore_expr

        # 8 rows at one timestamp: 6 finite + 1 NaN + 1 Inf -> finite 6 ranked cleanly, NaN/Inf -> null
        df = pl.DataFrame(
            {
                "close_ts": [100] * 8,
                "is_eligible": [True] * 8,
                "x": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, float("nan"), float("inf")],
            }
        ).with_columns(cs_rank_expr("x", min_valid=6), cs_zscore_expr("x", min_valid=6))
        self.assertEqual(df["rank_x"].is_null().sum(), 2)
        self.assertEqual(df["z_x"].is_null().sum(), 2)
        self.assertAlmostEqual(df["rank_x"][0], -0.5, places=9)
        self.assertAlmostEqual(df["rank_x"][5], +0.5, places=9)

        # Below min_valid (only 5 finite < 6) -> entire cross-section must be null
        df_small = df.slice(0, 5).with_columns(
            cs_rank_expr("x", min_valid=6), cs_zscore_expr("x", min_valid=6)
        )
        self.assertTrue(df_small["rank_x"].is_null().all())
        self.assertTrue(df_small["z_x"].is_null().all())


if __name__ == "__main__":
    unittest.main()
