# crypto-perp-quant (`v2.0.0` — Closed Research Release)

![Status](https://img.shields.io/badge/v2.0.0-closed%20(Discovery%20KILL)-ef4444?style=flat-square)
![Dataset](https://img.shields.io/badge/dataset-2022--2026%20%7C%2028%20OKX%20Perps%20%7C%200%20gaps-38bdf8?style=flat-square)
![Stack](https://img.shields.io/badge/stack-Python%203.11%20%2B%20Polars-6366f1?style=flat-square)
![Lockbox](https://img.shields.io/badge/2026%20Lockbox-UNTOUCHED-10b981?style=flat-square)

Multi-regime quantitative research and systematic backtesting framework for liquid **OKX crypto perpetual futures** (`1h / 4h / 1d`, `2022–2026`), built exclusively on **Python 3.11 + Polars** with strict anti-look-ahead, dollar/beta-neutral portfolio projection, and full Taker fee + 8-hour funding accounting.

> [!IMPORTANT]
> **`v2.0.0` Official Verdict: `KILL` on Discovery (`2022–2025`).**  
> All three frozen cross-sectional market-neutral strategies (`S1_CARRY`, `S2_FLOW`, `S3_BLEND_50_50`) failed the Stage 3 Kill-Criteria (`Net Sharpe >= 1.0` at `15 bps RT`). In strict adherence to research discipline, the **`2026` Lockbox Holdout remains completely untouched**, and **Stage 4 (`perpquant/execution/`) was NOT started**.

---

## Universe (`28` Liquid OKX Perpetuals + `3` Coinbase Spot Pairs)

Each perpetual contract starts on its actual OKX listing date (zero survivorship backfilling):

- **22 assets from `2022-01-01`:** `AAVE`, `ADA`, `ATOM`, `AVAX`, `BCH`, `BTC`, `CRV`, `DOGE`, `DOT`, `ETC`, `ETH`, `FIL`, `LINK`, `LTC`, `MANA`, `NEAR`, `SAND`, `SOL`, `TRX`, `UNI`, `XLM`, `XRP`
- **6 post-2022 listings (actual listing dates):** `OP` (`2022-06`), `APT` (`2022-10`), `ARB` (`2023-03`), `SUI` (`2023-05`), `TIA` (`2023-10`), `INJ` (`2023-11`)
- **Coinbase Spot (`1h`, `2022–2026`):** `BTC-USD`, `ETH-USD`, `SOL-USD`

---

## `v2.0.0` Research Summary (Stages 1–3)

| Stage | Scope & Method | Key Empirical Findings | Gate Verdict | Report |
| :---: | :--- | :--- | :---: | :--- |
| **Stage 1** (`ingest`) | `2022-01-01` → `2026-12-06` (`1,801` days), OKX OHLCV/Mark/Index/Funding + Binance Futures Taker Flow & Funding Archive + Coinbase Spot (`1h / 4h / 1d`). | `1,144,390` `1h` bars, `0` gaps, `0` duplicates, `0` `NaN/Inf`, `100%` Mark/Index & Coinbase coverage, `100.0%` funding timestamp match on `27/28` pairs (`SAND` 4h/8h overlap `corr = 0.945`). Covers `-64.2%` (2022), `+155.6%` (2023), `+121.2%` (2024), `-6.4%` (2025), and `-47.0%` (2026 Lockbox). | **PASS** | [v2_00_data_quality_2022_2026.md](research/reports/v2_00_data_quality_2022_2026.md) |
| **Stage 2** (`factors`) | `14` pre-signed leak-free factors on Discovery `2022–2025` (`4h` & `1d`), Beta-Neutral target, Newey-West HAC, non-overlapping check, turnover & `|corr| < 0.60` gate. | `funding_carry_3d` (`-1`) cleared all 6 gates on `4h` (`t_HAC = +5.63`) and `1d` (`t_HAC = +4.22`, `4/4` years). `flow_price_div_3d` (`+1`, `t_HAC = +7.11` / `+6.52`, `corr = 0.08` vs carry) showed strong orthogonal price alpha requiring turnover control. `rv_7d` (`Beta Corr = -0.69`, negative net spread) and inverted `3d–7d` momentum (`ANOMALY (INVERTED)`) were filtered out. | **PASS** | [v2_01_factor_ic_audit.md](research/reports/v2_01_factor_ic_audit.md) |
| **Stage 3** (`backtest`) | Bar-by-bar simulation (`gross = 1.0x`, `inverse-vol`, Dollar & BTC Beta-Neutral, `15%` leg cap, weight drift, `no_trade_buffer`) on Discovery `2022–2025` across `15 bps RT`, `10 bps RT`, liquidity-tiered costs, and `-20%` funding haircut. | Achieved exact market neutrality (`Realized BTC Beta = 0.00..+0.01`, `0` unfunded bars). `S3_BLEND_50_50` produced genuine gross alpha (`+40.2%` on `1d`, `+60.1%` on `4h`), strong in `Bear + Sideways` (`+46.5%` on `1d` / `+44.0%` on `4h`), but was eroded by Taker execution costs (`-29.4%` to `-34.0%` at `15 bps RT`; `-35.2%` to `-40.2%` liquidity-tiered) and contrarian short losses during parabolic `Bull` regimes (`-35.6%` on `1d`, `-17.8%` on `4h`), resulting in **`Net Sharpe = +0.19` (`1d`) / `+0.48` (`4h`) < `1.0`**. | **KILL** | [v2_02_backtest_discovery.md](research/reports/v2_02_backtest_discovery.md) |
| **Stage 4** (`execution`) | OKX V5 live/demo execution & RiskGuard. | **Intentionally not started** — blocked by Stage 3 Kill-Criteria (`Net Sharpe < 1.0`). Lockbox `2026` remains untouched. | **BLOCKED** | — |

---

## Project Structure

```text
crypto-perp-quant/
├── pyproject.toml                         # Editable package config (perpquant), pytest & ruff
├── perpquant/
│   ├── ingest/                            # 2022–2026 ingestion, funding splicing, 1h/4h/1d panels & QA
│   ├── factors/                           # Ex-ante universe mask, 14 pre-signed factors, BTC beta & IC audit
│   ├── backtest/                          # Bar-by-bar engine, dollar/beta-neutral projection, cost & stress models
│   └── execution/                         # Placeholder only (not implemented per Stage 3 KILL verdict)
├── research/
│   ├── studies/
│   │   ├── v2_00_data_quality_audit.py
│   │   ├── v2_01_factor_ic_audit.py
│   │   └── v2_02_backtest_discovery.py
│   └── reports/
│       ├── v2_00_data_quality_2022_2026.md
│       ├── v2_01_factor_ic_audit.md
│       └── v2_02_backtest_discovery.md
├── tests/                                 # 17 automated tests (ingest, anti-leak factors, backtest accounting)
├── data/
│   ├── raw/                               # Raw Parquet streams (gitignored; snapshot in GitHub Releases)
│   └── processed/                         # Normalized 1h / 4h / 1d panels (gitignored)
├── docs/
│   └── v1_archive/                        # Archived post-mortem & audit reports from v1.0.0
├── requirements.txt
└── README.md
```

---

## Quick Start & Reproduction

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"

# Run full test suite (17 tests across ingest, factors, and backtest)
pytest -v

# Reproduce Stage 1-3 Discovery reports (requires data/ from GitHub Release or `perpquant.ingest run`)
python research/studies/v2_00_data_quality_audit.py
python research/studies/v2_01_factor_ic_audit.py
python research/studies/v2_02_backtest_discovery.py
```

---

## Research History (`v1.0.0` Archive)

Phase 1 (`v1.0.0`, frozen on branch `archive/v1-microstructure` and tag `v1.0.0`) tested whether a custom multi-venue HFT/microstructure pipeline (`1s–15m` bars, L2 orderbook depth & walls, liquidations, positioning, Coinbase Spot, and RSS news over `27.33` continuous days / `70.67 GB` Parquet across `BTC`, `ETH`, `SOL`) could produce a net-profitable strategy under retail OKX execution costs. It was formally closed as a documented negative result after isolating four classic econometric traps and confirming that surviving `15m` alpha (`+3.7` to `+5.1 bps` gross) could not clear retail execution costs.

- **Post-Mortem & v2.0 Rationale:** [docs/v1_archive/POST_MORTEM_V1.md](docs/v1_archive/POST_MORTEM_V1.md)
- **Study #01 — Factor Audit:** [Markdown](docs/v1_archive/01_factor_audit.md) | [HTML](docs/v1_archive/01_factor_audit.html)
- **Study #02 — Event Studies (L2 Walls, Liquidations, RSS News):** [Markdown](docs/v1_archive/02_event_studies.md) | [HTML](docs/v1_archive/02_event_studies.html)
