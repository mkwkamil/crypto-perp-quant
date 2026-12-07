"""Stage 3 Study: Discovery Backtest & Stress-Test Report (2022-2025 ONLY by default).

Evaluates the 3 frozen configurations (S1_CARRY, S2_FLOW, S3_BLEND_50_50) on
`panel_1d.parquet` (primary) and `panel_4h.parquet` (secondary) across:
- Flat 15 bps RT (base), Flat 10 bps RT, Ex-Ante Liquidity-Tiered (10/15/27.5 bps RT),
  -20% Funding Basis Haircut, and Combined Stress.
- Yearly (2022-2025) & BTC Regime (Bear / Sideways / Bull) PnL decomposition.
- Realized BTC Beta/Corr, Skewness, Top-5% Days Concentration, and ±25% Fragility.
- Explicit Kill-Criteria Verdict (2026 Lockbox strictly excluded unless
  `--unlock-lockbox-2026` is passed).
"""

from __future__ import annotations

import argparse
import dataclasses
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import polars as pl

from perpquant.backtest import (
    COST_FLAT_10BPS,
    COST_FLAT_15BPS,
    COST_FUNDING_HAIRCUT_20,
    COST_LIQUIDITY_TIERED,
    COST_STRESS_COMBINED,
    StrategyConfig,
    compute_backtest_metrics,
    default_strategies,
    evaluate_kill_criteria,
    prepare_backtest_panel,
    run_backtest_from_prepared,
)
from perpquant.ingest.config import DEFAULT_PROCESSED_DIR, REPO_ROOT


def _pct(val: float, plus: bool = True) -> str:
    if val is None or not math.isfinite(val):
        return "n/a"
    fmt = "+.1%" if plus else ".1%"
    return format(val, fmt)


def _num(val: float, fmt: str = "+.2f") -> str:
    if val is None or not math.isfinite(val):
        return "n/a"
    return format(val, fmt)


def _fragility_variants(cfg: StrategyConfig) -> List[Tuple[str, StrategyConfig]]:
    """Build ±25% parameter perturbations around a frozen StrategyConfig."""
    c_dn = max(1, int(round(cfg.ewma_span_carry * 0.75)))
    c_up = max(cfg.ewma_span_carry + 1, int(round(cfg.ewma_span_carry * 1.25)))
    f_dn = max(1, int(round(cfg.ewma_span_flow * 0.75)))
    f_up = max(cfg.ewma_span_flow + 1, int(round(cfg.ewma_span_flow * 1.25)))
    b_dn = round(cfg.no_trade_buffer * 0.75, 4)
    b_up = round(cfg.no_trade_buffer * 1.25, 4)

    return [
        ("ewma -25%", dataclasses.replace(cfg, ewma_span_carry=c_dn, ewma_span_flow=f_dn)),
        ("ewma +25%", dataclasses.replace(cfg, ewma_span_carry=c_up, ewma_span_flow=f_up)),
        ("buffer -25%", dataclasses.replace(cfg, no_trade_buffer=b_dn)),
        ("buffer +25%", dataclasses.replace(cfg, no_trade_buffer=b_up)),
    ]


def _run_timeframe_suite(
    panel_df: pl.DataFrame,
    timeframe: str,
    unlock_lockbox_2026: bool,
) -> Tuple[List[str], Dict[str, str]]:
    bars_per_day = 6 if timeframe == "4h" else 1
    prepared = prepare_backtest_panel(
        panel_df,
        bars_per_day=bars_per_day,
        unlock_lockbox_2026=unlock_lockbox_2026,
    )
    strategies = default_strategies(bars_per_day=bars_per_day)
    cost_models = [
        COST_FLAT_15BPS,
        COST_FLAT_10BPS,
        COST_LIQUIDITY_TIERED,
        COST_FUNDING_HAIRCUT_20,
        COST_STRESS_COMBINED,
    ]

    lines: List[str] = [
        f"## Panel `{timeframe}` Backtest (`target_gross = 1.0x` NAV)",
        "",
    ]
    verdict_summary: Dict[str, str] = {}

    # 1. Headline comparison across all 3 strategies & all 5 cost/stress models
    lines += [
        "### 1. Performance & Cost/Stress Matrix (`15 bps RT`, `10 bps RT`, Liquidity-Tiered, `-20%` Funding Haircut)",
        "",
        "| Strategy | Cost / Stress Model | Net Sharpe | CAGR | Ann Vol | MaxDD | Calmar | Daily TO (1w) | Price PnL | Funding PnL | Costs | Net PnL |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    base_metrics_by_strat: Dict[str, Dict[str, object]] = {}
    fragility_by_strat: Dict[str, List[Tuple[str, float, float]]] = {}
    gross2_dd_by_strat: Dict[str, float] = {}

    for strat in strategies:
        for cm in cost_models:
            res = run_backtest_from_prepared(
                prepared,
                strat,
                cost_model=cm,
                timeframe=timeframe,
                unlock_lockbox_2026=unlock_lockbox_2026,
            )
            m = compute_backtest_metrics(res)
            if cm.name == COST_FLAT_15BPS.name:
                base_metrics_by_strat[strat.name] = m
            lines.append(
                f"| **`{strat.name}`** | `{cm.name}` | {_num(float(m['net_sharpe']))} | "
                f"{_pct(float(m['cagr']))} | {_pct(float(m['ann_vol']), False)} | "
                f"{_pct(float(m['max_dd']), False)} | {_num(float(m['calmar']))} | "
                f"{_num(float(m['avg_daily_turnover_1w']), '.3f')} | "
                f"{_pct(float(m['price_pnl']))} | {_pct(float(m['funding_pnl']))} | "
                f"{_pct(-float(m['trading_cost']))} | **{_pct(float(m['net_pnl']))}** |"
            )

        # 2.0x Gross MaxDD stress check (per Kill #2: MaxDD <= 25% at gross <= 2x)
        res_2x = run_backtest_from_prepared(
            prepared,
            dataclasses.replace(strat, target_gross=2.0, no_trade_buffer=strat.no_trade_buffer * 2.0),
            cost_model=COST_FLAT_15BPS,
            timeframe=timeframe,
            unlock_lockbox_2026=unlock_lockbox_2026,
        )
        m_2x = compute_backtest_metrics(res_2x)
        gross2_dd_by_strat[strat.name] = float(m_2x["max_dd"])

        # ±25% parameter fragility checks at base 15 bps RT
        frag_list: List[Tuple[str, float, float]] = []
        for label, v_cfg in _fragility_variants(strat):
            v_res = run_backtest_from_prepared(
                prepared,
                v_cfg,
                cost_model=COST_FLAT_15BPS,
                timeframe=timeframe,
                unlock_lockbox_2026=unlock_lockbox_2026,
            )
            vm = compute_backtest_metrics(v_res)
            frag_list.append((label, float(vm["net_sharpe"]), float(vm["net_pnl"])))
        fragility_by_strat[strat.name] = frag_list

    # 2. Realized Beta, Tail Risk, Concentration & Kill-Criteria Verdicts
    lines += [
        "",
        "### 2. Ex-Post Neutrality, Tail Diagnostics & Kill-Criteria Verdict (Base `15 bps RT`)",
        "",
        "| Strategy | Realized BTC Beta | Daily BTC Corr | Daily Skew | Top 5% Days Share | Max Yr Share | Max Reg Share | MaxDD @2.0x | Unfunded Bars | Verdict | Notes |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :-: | :--- |",
    ]
    for strat in strategies:
        m = base_metrics_by_strat[strat.name]
        f_sharpes = [s for _, s, _ in fragility_by_strat[strat.name]]
        verdict, reasons = evaluate_kill_criteria(m, f_sharpes, gross_exposure=1.0)
        dd_2x = gross2_dd_by_strat[strat.name]
        if dd_2x > 0.25 and verdict == "PASS":
            verdict = "KILL"
            reasons = [f"Kill #2 (@2x gross): MaxDD={dd_2x:.1%} > 25.0%"]
        verdict_summary[strat.name] = verdict
        lines.append(
            f"| **`{strat.name}`** | {_num(float(m['realized_beta_btc']))} | "
            f"{_num(float(m['realized_corr_btc']))} | {_num(float(m['daily_skew']))} | "
            f"{_pct(float(m['top5pct_days_share']), False)} | "
            f"{_pct(float(m['max_year_net_share']), False)} | "
            f"{_pct(float(m['max_regime_net_share']), False)} | "
            f"{_pct(dd_2x, False)} | `{m['unfunded_position_bars']}` | "
            f"**{verdict}** | {'; '.join(reasons)} |"
        )

    # 3. Parameter Fragility (±25%)
    lines += [
        "",
        "### 3. Parameter Fragility Check (`±25%` Perturbation @ `15 bps RT`)",
        "",
        "| Strategy | Base Sharpe | ewma -25% | ewma +25% | buffer -25% | buffer +25% | Min Sharpe |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for strat in strategies:
        base_sh = float(base_metrics_by_strat[strat.name]["net_sharpe"])
        fl = fragility_by_strat[strat.name]
        sh_cells = [f"{_num(s)} ({_pct(p)})" for _, s, p in fl]
        min_sh = min(s for _, s, _ in fl)
        lines.append(
            f"| **`{strat.name}`** | {_num(base_sh)} | " + " | ".join(sh_cells) + f" | {_num(min_sh)} |"
        )

    # 4. Yearly & Regime PnL Decomposition (Base 15 bps RT)
    lines += [
        "",
        "### 4. Yearly & Ex-Ante BTC Regime PnL Decomposition (Base `15 bps RT`)",
        "",
        "| Strategy | Slice | Days | Sharpe | Price PnL | Funding PnL | Costs | Net PnL |",
        "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for strat in strategies:
        m = base_metrics_by_strat[strat.name]
        for yr_row in m["yearly"]:  # type: ignore[union-attr]
            lines.append(
                f"| `{strat.name}` | **{yr_row['year']}** | {yr_row['days']} | "
                f"{_num(float(yr_row['sharpe']))} | {_pct(float(yr_row['price_pnl']))} | "
                f"{_pct(float(yr_row['funding_pnl']))} | {_pct(-float(yr_row['trading_cost']))} | "
                f"**{_pct(float(yr_row['net_pnl']))}** |"
            )
        for reg_row in m["regimes"]:  # type: ignore[union-attr]
            lines.append(
                f"| `{strat.name}` | *{reg_row['regime']}* | {reg_row['days']} | "
                f"{_num(float(reg_row['sharpe']))} | {_pct(float(reg_row['price_pnl']))} | "
                f"{_pct(float(reg_row['funding_pnl']))} | {_pct(-float(reg_row['trading_cost']))} | "
                f"{_pct(float(reg_row['net_pnl']))} |"
            )

    lines.append("")
    return lines, verdict_summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Stage 3 Discovery Backtest (v2.0).")
    parser.add_argument("--processed-dir", type=Path, default=DEFAULT_PROCESSED_DIR)
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "research" / "reports" / "v2_02_backtest_discovery.md",
    )
    parser.add_argument(
        "--unlock-lockbox-2026",
        action="store_true",
        help="DANGER: Unlock 2026 Lockbox holdout (default: False — Discovery 2022-2025 ONLY).",
    )
    args = parser.parse_args()

    p1d_path = args.processed_dir / "panel_1d.parquet"
    p4h_path = args.processed_dir / "panel_4h.parquet"
    if not p1d_path.exists() or not p4h_path.exists():
        raise FileNotFoundError(f"Missing processed panels in {args.processed_dir}.")

    panel_1d = pl.read_parquet(p1d_path)
    panel_4h = pl.read_parquet(p4h_path)

    lines_1d, verdicts_1d = _run_timeframe_suite(panel_1d, "1d", args.unlock_lockbox_2026)
    lines_4h, verdicts_4h = _run_timeframe_suite(panel_4h, "4h", args.unlock_lockbox_2026)

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    window_label = (
        "DISCOVERY + 2026 LOCKBOX (UNLOCKED)"
        if args.unlock_lockbox_2026
        else "DISCOVERY ONLY (2022-01-01 -> 2025-12-31) | 2026 LOCKBOX FROZEN"
    )
    report = [
        "# Stage 3 — Multi-Regime Discovery Backtest Report (`v2.0`)",
        "",
        f"**Generated:** `{now_utc}`  ",
        f"**Window:** `{window_label}`  ",
        "**Portfolio Construction:** Ex-ante `inverse-vol`, Dollar-Neutral (`sum w = 0`), BTC Beta-Neutral (`sum w*beta = 0`), `15%` single-asset leg cap, `min_cross_section = 12`  ",
        f"**Kill-Criteria Verdicts (`1d` primary):** `{verdicts_1d}`  ",
        f"**Kill-Criteria Verdicts (`4h` secondary):** `{verdicts_4h}`",
        "",
        "---",
        "",
        *lines_1d,
        "---",
        "",
        *lines_4h,
    ]

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("\n".join(report), encoding="utf-8")
    print(f"Wrote Stage 3 Discovery Backtest Report to {args.out}")
    print(f"  1d verdicts: {verdicts_1d}")
    print(f"  4h verdicts: {verdicts_4h}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
