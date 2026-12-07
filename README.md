# crypto-perp-quant

Multi-regime quantitative research and systematic trading framework for liquid **OKX crypto perpetual futures** (`4h / 1d`, `2022–2026`).

Built on **Python 3.11 + Polars** with leak-free factor definitions and strict **Walk-Forward** validation accounting for retail **Taker execution fees** and **8-hour funding rate** cash flows.

---

## Architecture (`v2.0`)

`v2.0` targets liquid cross-sectional market-neutral and multi-regime perpetual futures strategies on `4h` and `1d` horizons across a 20-asset basket of liquid OKX swaps (`2022–2026` full market cycle: bear, consolidation, bull, and drawdowns), where expected directional/rotational moves (`150–600 bps`) dwarf retail Taker fees (`8–10 bps` round-trip).

### Project Structure

```text
crypto-perp-quant/
├── pyproject.toml            # Editable package config (perpquant), pytest & ruff settings
├── perpquant/                # Core quantitative package
│   ├── ingest/               # 2022–2026 ingestion, funding splicing, 1h/4h/1d normalization & QA
│   ├── factors/              # Leak-free cross-sectional & regime factor definitions (Polars)
│   ├── backtest/             # Walk-Forward engine with Taker fees + 8h funding accounting
│   └── execution/            # Future OKX V5 execution & RiskGuard module
├── research/
│   ├── studies/              # Reproducible v2.0 empirical study scripts
│   └── reports/              # Generated v2.0 research reports (.md / .html)
├── tests/                    # Automated test suite (unittest / pytest)
├── data/
│   ├── raw/                  # Raw downloaded Parquet datasets (gitignored)
│   └── processed/            # Normalized 1h / 4h / 1d multi-asset panels (gitignored)
├── docs/
│   └── v1_archive/           # Final post-mortem & audit reports from v1.0.0
├── requirements.txt          # Minimal v2.0 Python dependencies
└── README.md
```

---

## Quick Start

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"

# Run unit tests
python -m unittest discover -s tests -v

# Run 30-day smoke test (fetch -> normalize 1h/4h/1d -> quality -> funding overlap audit)
python -m perpquant.ingest run --symbols BTC,ETH,SOL --days 30 --end 2026-12-06T23:59:59Z

# Full 2022-2026 universe ingestion (20 liquid OKX perpetuals)
python -m perpquant.ingest run
```

---

## Research History (`v1.0.0` Archive)

Phase 1 (`v1.0.0`, frozen on branch `archive/v1-microstructure` and tag `v1.0.0`) tested whether a custom multi-venue HFT/microstructure pipeline (`1s–15m` bars, L2 orderbook depth & walls, liquidations, positioning, Coinbase Spot, and RSS news over `27.33` continuous days / `70.67 GB` Parquet across `BTC`, `ETH`, `SOL`) could produce a net-profitable strategy under retail OKX execution costs.

**Phase 1 was formally closed as a documented negative result** after two rigorous empirical audits:

- **Execution-cost barrier:** Only one factor (`cb_premium_z24h` at `15m`) survived all econometric gates (VIF adjustment, 4/4 weekly stability, per-asset significance, zero look-ahead), yielding `+3.7` to `+5.1 bps` gross `Q5–Q1` spread—insufficient to clear retail Taker fees (`8–10 bps` RT) and exposed to adverse selection under passive Maker execution.
- **Single-regime trap:** The `27.33`-day window spanned a single deep bear regime (`BTC -37.3%`), leaving insufficient statistical power and effective independent assets (`M_eff ≈ 1.11` due to `0.84–0.86` intraday correlation) for higher-horizon modeling.
- **Documented econometric pitfalls:** The audit isolated four classic backtesting traps (unadjusted pooled VIF inflation, USD-denominated Open Interest price leakage, `60s` look-ahead bias in L2 wall `ABSORBED` labels, and RSS news reverse causality from post-move recaps).

### Archived v1.0.0 Reports

- **Post-Mortem & v2.0 Rationale:** [docs/v1_archive/POST_MORTEM_V1.md](docs/v1_archive/POST_MORTEM_V1.md)
- **Study #01 — Factor Audit:** [docs/v1_archive/01_factor_audit.md](docs/v1_archive/01_factor_audit.md) | [HTML](docs/v1_archive/01_factor_audit.html)
- **Study #02 — Event Studies (L2 Walls, Liquidations, RSS News):** [docs/v1_archive/02_event_studies.md](docs/v1_archive/02_event_studies.md) | [HTML](docs/v1_archive/02_event_studies.html)
