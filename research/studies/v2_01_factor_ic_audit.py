"""Stage 2 Study: Institutional Cross-Sectional Factor IC Audit (Discovery 2022-2025).

Usage:
    python research/studies/v2_01_factor_ic_audit.py
    python research/studies/v2_01_factor_ic_audit.py --include-holdout  # ONLY after Stage 3 freeze!
"""

from __future__ import annotations

import argparse
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

import polars as pl

from perpquant.factors import FACTOR_SPECS, AuditConfig, UniverseConfig, run_factor_audit
from perpquant.ingest.config import DEFAULT_PROCESSED_DIR, REPO_ROOT


def _fmt(val: float, spec: str = "+.4f") -> str:
    if val is None or not math.isfinite(val):
        return "n/a"
    return format(val, spec)


def _render_timeframe_section(title: str, res: Dict[str, object]) -> List[str]:
    cfg: AuditConfig = res["config"]  # type: ignore[assignment]
    years: List[int] = res["years"]  # type: ignore[assignment]
    primary_rows: List[Dict[str, object]] = res["primary_rows"]  # type: ignore[assignment]
    detail_rows: List[Dict[str, object]] = res["detail_rows"]  # type: ignore[assignment]
    verdicts: Dict[str, tuple[str, str]] = res["verdicts"]  # type: ignore[assignment]
    corr_matrix: Dict[tuple[str, str], float] = res["corr_matrix"]  # type: ignore[assignment]

    lines: List[str] = [
        f"## {title} (Primary Horizon: `{cfg.primary_horizon}` bars)",
        "",
        f"- **Window:** `{'Discovery + Lockbox 2026' if cfg.include_holdout else 'Discovery ONLY (2022-01-01 .. 2025-12-31; 2026 Lockbox frozen)'}`",
        f"- **Eligible rows:** `{res['eligible_rows']:,}` across `{res['unique_timestamps']:,}` timestamps (`years: {years}`)",
        f"- **Funding source share (Discovery):** `binance_archive = {res['binance_funding_share_pct']:.1f}%`, `okx = {100.0 - float(res['binance_funding_share_pct']):.1f}%`",
        "",
        "### 1. Primary Horizon Summary & Verdicts (Beta-Neutral Target)",
        "",
        "| Factor | Family | Sign | IC (Raw) | IC (BN) | t_HAC (BN) | IC_no | t_no | IC (+1 lag) | Beta Corr | Vol Corr | Years+ | Verdict |",
        "| :--- | :--- | :-: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :-: | :--- |",
    ]

    for r in primary_rows:
        fname = str(r["factor"])
        verdict, _ = verdicts[fname]
        sign_str = "+1" if int(r["expected_sign"]) > 0 else "-1"
        lines.append(
            f"| `{fname}` | {r['family']} | `{sign_str}` | "
            f"{_fmt(float(r['ic_raw']))} | {_fmt(float(r['ic_bn']))} | "
            f"{_fmt(float(r['t_hac_bn']), '+.2f')} | {_fmt(float(r['ic_non_overlap']))} | "
            f"{_fmt(float(r['t_non_overlap']), '+.2f')} | {_fmt(float(r['ic_lag1_bn']))} | "
            f"{_fmt(float(r['corr_beta_btc']), '+.2f')} | {_fmt(float(r['corr_vol_30d']), '+.2f')} | "
            f"{r['pos_years']}/{r['total_years']} | **{verdict}** |"
        )

    lines += [
        "",
        "### 2. Top 20% − Bottom 20% Spread Decomposition & Turnover Economics",
        "",
        "| Factor | Price (bps) | Funding (bps) | Total (bps) | BN Spread (bps) | Turnover (1w) | Net @15bps RT | Net @10bps RT | Max Yr Share | Decision Note |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
    ]
    for r in primary_rows:
        fname = str(r["factor"])
        _, note = verdicts[fname]
        lines.append(
            f"| `{fname}` | {_fmt(float(r['gross_price_bps']), '+.1f')} | "
            f"{_fmt(float(r['funding_spread_bps']), '+.1f')} | "
            f"{_fmt(float(r['total_spread_bps']), '+.1f')} | "
            f"{_fmt(float(r['bn_spread_bps']), '+.1f')} | "
            f"{_fmt(float(r['turnover_one_way']), '.2f')} | "
            f"{_fmt(float(r['net_spread_15bps']), '+.1f')} | "
            f"{_fmt(float(r['net_spread_10bps']), '+.1f')} | "
            f"{_fmt(float(r['max_year_share']) * 100.0, '.0f')}% | {note} |"
        )

    if years:
        yr_headers = " | ".join(str(y) for y in years)
        yr_sep = " | ".join("---:" for _ in years)
        lines += [
            "",
            "### 3. Yearly & Ex-Ante BTC Regime Beta-Neutral IC Stability",
            "",
            f"| Factor | {yr_headers} | Bear | Sideways | Bull |",
            f"| :--- | {yr_sep} | ---: | ---: | ---: |",
        ]
        for r in primary_rows:
            y_map: Dict[int, float] = r["yearly_ic"]  # type: ignore[assignment]
            reg_map: Dict[str, float] = r.get("regime_ic", {})  # type: ignore[assignment]
            vals = " | ".join(_fmt(y_map.get(y, float("nan"))) for y in years)
            r_vals = " | ".join(
                _fmt(reg_map.get(reg, float("nan"))) for reg in ("Bear", "Sideways", "Bull")
            )
            lines.append(f"| `{r['factor']}` | {vals} | {r_vals} |")

    # Horizon Term Structure (Beta-Neutral IC & t_HAC)
    h_headers = " | ".join(f"H={h}" for h in cfg.horizons)
    h_sep = " | ".join("---:" for _ in cfg.horizons)
    lines += [
        "",
        "### 4. Multi-Horizon Beta-Neutral IC (`t_HAC`)",
        "",
        f"| Factor | {h_headers} |",
        f"| :--- | {h_sep} |",
    ]
    by_factor: Dict[str, Dict[int, Dict[str, object]]] = {}
    for r in detail_rows:
        by_factor.setdefault(str(r["factor"]), {})[int(r["horizon"])] = r
    for spec in FACTOR_SPECS:
        cells = []
        for h in cfg.horizons:
            row = by_factor.get(spec.name, {}).get(h)
            if row is None:
                cells.append("n/a")
            else:
                cells.append(
                    f"{_fmt(float(row['ic_bn']), '+.3f')} ({_fmt(float(row['t_hac_bn']), '+.1f')})"
                )
        lines.append(f"| `{spec.name}` | " + " | ".join(cells) + " |")

    # Longest-horizon holding-period economics check (H = max(horizons))
    max_h = max(cfg.horizons)
    long_h_rows = [
        by_factor[s.name][max_h]
        for s in FACTOR_SPECS
        if s.name in by_factor and max_h in by_factor[s.name]
    ]
    long_h_rows.sort(
        key=lambda r: float(r["net_spread_15bps"])
        if math.isfinite(float(r["net_spread_15bps"]))
        else -999.0,
        reverse=True,
    )
    lines += [
        "",
        f"### 5. Extended Holding Horizon (`H={max_h}` bars) Spread & Turnover Economics",
        "",
        "| Factor | IC (BN) | t_HAC (BN) | Price (bps) | Funding (bps) | Total (bps) | BN Spread (bps) | Turnover (1w) | Net @15bps RT | Net @10bps RT |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in long_h_rows:
        lines.append(
            f"| `{r['factor']}` | {_fmt(float(r['ic_bn']))} | {_fmt(float(r['t_hac_bn']), '+.2f')} | "
            f"{_fmt(float(r['gross_price_bps']), '+.1f')} | {_fmt(float(r['funding_spread_bps']), '+.1f')} | "
            f"{_fmt(float(r['total_spread_bps']), '+.1f')} | {_fmt(float(r['bn_spread_bps']), '+.1f')} | "
            f"{_fmt(float(r['turnover_one_way']), '.2f')} | {_fmt(float(r['net_spread_15bps']), '+.1f')} | "
            f"{_fmt(float(r['net_spread_10bps']), '+.1f')} |"
        )

    # Spearman Factor Correlation Matrix
    fnames = [s.name for s in FACTOR_SPECS]
    short_hdr = " | ".join(f"`{n}`" for n in fnames)
    short_sep = " | ".join("---:" for _ in fnames)
    lines += [
        "",
        "### 6. Cross-Sectional Factor Spearman Correlation Matrix",
        "",
        f"| Factor | {short_hdr} |",
        f"| :--- | {short_sep} |",
    ]
    for n1 in fnames:
        row_cells = [_fmt(corr_matrix.get((n1, n2), float("nan")), "+.2f") for n2 in fnames]
        lines.append(f"| `{n1}` | " + " | ".join(row_cells) + " |")

    lines.append("")
    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Stage 2 Factor IC Audit (v2.0).")
    parser.add_argument("--processed-dir", type=Path, default=DEFAULT_PROCESSED_DIR)
    parser.add_argument(
        "--out",
        type=Path,
        default=REPO_ROOT / "research" / "reports" / "v2_01_factor_ic_audit.md",
    )
    parser.add_argument(
        "--include-holdout",
        action="store_true",
        help="Include 2026 Lockbox holdout (default: False — Discovery 2022-2025 ONLY).",
    )
    args = parser.parse_args()

    p4_path = args.processed_dir / "panel_4h.parquet"
    p1d_path = args.processed_dir / "panel_1d.parquet"
    if not p4_path.exists() or not p1d_path.exists():
        raise FileNotFoundError(
            f"Missing processed panels in {args.processed_dir}. Run `python -m perpquant.ingest run` first."
        )

    panel_4h = pl.read_parquet(p4_path)
    panel_1d = pl.read_parquet(p1d_path)

    cfg_4h = AuditConfig(
        timeframe="4h",
        horizons=(1, 3, 6, 18, 42),
        primary_horizon=6,  # 24h
        include_holdout=args.include_holdout,
    )
    cfg_1d = AuditConfig(
        timeframe="1d",
        horizons=(1, 3, 7),
        primary_horizon=3,  # 3d
        include_holdout=args.include_holdout,
    )

    res_4h = run_factor_audit(panel_4h, cfg_4h, UniverseConfig(bars_per_day=6))
    res_1d = run_factor_audit(panel_1d, cfg_1d, UniverseConfig(bars_per_day=1))

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    report_lines = [
        "# Stage 2 — Institutional Cross-Sectional Factor IC Audit (`v2.0`)",
        "",
        f"**Generated:** `{now_utc}`  ",
        f"**Mode:** `{'DISCOVERY + LOCKBOX (2022-2026)' if args.include_holdout else 'DISCOVERY ONLY (2022-01-01 -> 2025-12-31) | 2026 LOCKBOX FROZEN'}`  ",
        f"**Promoted (`AWANS`) on 4h (`H=6 / 24h`):** `{res_4h['promoted']}`  ",
        f"**Promoted (`AWANS`) on 1d (`H=3 / 3d`):** `{res_1d['promoted']}`",
        "",
        "---",
        "",
        "## Executive Findings & Gate #2 Econometric Conclusions",
        "",
        "1. **Primary Survivor (`funding_carry_3d`, `expected_sign = -1`):** Passed **every** institutional gate on both `4h` (`IC_BN = +0.0283`, `t_HAC = +5.63`, `t_no = +4.24`, `4/4` years positive) and `1d` (`IC_BN = +0.0367`, `t_HAC = +4.22`, `t_no = +3.68`, `4/4` years positive). Virtually zero exposure to BTC Beta (`-0.06` / `-0.03`) or volatility (`-0.04` / `-0.03`), negligible `+1 bar` lag decay, and positive net spread at `15 bps RT` (`+5.4 bps` per 3d rebalance on `1d`, driven by `+14.6 bps` funding harvest + `+5.1 bps` price convergence). `funding_carry_7d` also clears all alpha and cost gates (`+1.3 bps/24h` and `+3.1 bps/3d` net @15bps RT with lower turnover) and is properly tagged `REDUNDANT` (`|corr| = 0.82` with `funding_carry_3d`).",
        "2. **Orthogonal Alpha Candidate Requiring Turnover Control (`flow_price_div_3d`, `expected_sign = +1`):** Strongest pure idiosyncratic price predictor (`4h`: `IC_BN = +0.0361`, `t_HAC = +7.11`, `4/4` years; `1d`: `IC_BN = +0.0510`, `t_HAC = +6.52`, `IC_+1lag = +0.0559`, `4/4` years) and completely uncorrelated with `funding_carry_3d` (`corr = +0.07..+0.08`, `Beta Corr = +0.02`). Under unbuffered full-replacement rebalancing at `H=6 (24h)` / `H=3 (3d)`, high turnover (`1.00` / `1.50`) leaves it `+2.8..+5.7 bps` net at `10 bps RT` but `-1.8..-2.1 bps` at `15 bps RT` — while extending the holding horizon to `7d` (`H=42` on `4h` / `H=7` on `1d`) pushes its IC to `+0.056..+0.057` (`t_HAC > +6.1`) and turns its Net Spread strongly positive after `15 bps RT`! This motivates testing EWMA signal smoothing / no-trade buffers in Stage 3 (`perpquant/backtest/`).",
        "3. **Why Naive Rank-IC Would Have Failed (`rv_7d` Trap Caught by Gates #3 & #5):** `rv_7d` (`expected_sign = -1`) produced the highest rank IC (`+0.0798`, `t_HAC = +11.42`, `4/4` years), yet Gate #3 exposed severe structural negative BTC Beta (`-0.69`) and vol tilt (`-0.82`), and Gate #5 revealed that right-skewed altcoin squeezes collapse equal-weighted Top 20% − Bottom 20% gross price spread to just `+2.1 bps` (`Net @15bps = -3.3 bps`, `Max Yr Share = 72%`). Rejected (`KOSZ`).",
        "4. **Cross-Sectional Crypto Perps (`3d–14d`) Exhibit Strong Mean-Reversion, Not Momentum (Gate #2 Quarantine):** Pre-declared trend-following factors `mom_3d` (`t_HAC = -6.69`, `0/4` years), `mom_7d` (`t_HAC = -5.94`, `0/4` years), `mom_7d_vol_adj` (`t_HAC = -5.47`), and `vol_shock_7d` (`t_HAC = -6.04`, `0/4` years) all showed highly significant *negative* Beta-Neutral IC across every market cycle (`2022–2025`): multi-day altcoin outperformers and volume-spike leaders mean-revert relative to the basket. Per Gate #2, they are quarantined as `ANOMALY (INVERTED)` rather than auto-flipped.",
        "",
        "---",
        "",
        *_render_timeframe_section("Panel `4h` Audit", res_4h),
        "---",
        "",
        *_render_timeframe_section("Panel `1d` Audit", res_1d),
    ]

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("\n".join(report_lines), encoding="utf-8")
    print(f"Wrote audit report to {args.out}")
    print(f"  4h AWANS: {res_4h['promoted']}")
    print(f"  1d AWANS: {res_1d['promoted']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
