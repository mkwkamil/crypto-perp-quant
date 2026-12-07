# crypto-perp-quant · `v1.0.0` Microstructure Archive

![Status](https://img.shields.io/badge/status-archived%20(negative%20result)-f59e0b?style=flat-square)
![Dataset](https://img.shields.io/badge/dataset-27.33%20days%20%7C%2070.67%20GB%20Parquet-38bdf8?style=flat-square)
![Stack](https://img.shields.io/badge/stack-Python%203.11%20%2B%20Polars%20%2B%20Lightweight%20Charts%20v5-6366f1?style=flat-square)
![Venues](https://img.shields.io/badge/venues-OKX%20%C2%B7%20Binance%20%C2%B7%20Bybit%20%C2%B7%20Coinbase-10b981?style=flat-square)

> [!NOTE]
> This branch (`archive/v1-microstructure`) freezes **Phase 1** of the project: high-frequency multi-venue microstructure collection (`1s–15m`), L2 orderbook analysis, liquidations, Coinbase Spot flow, and RSS news event studies. Active development of **v2.0** (`4h / 1d`, `2022–2026`, liquid OKX perpetuals basket) lives on **`master`**.

---

## Key Metrics at a Glance

| Dataset Window | Raw Storage | Streams & Venues | Instruments | Effective Independent Assets | Final Verdict |
| :---: | :---: | :---: | :---: | :---: | :---: |
| **`27.33` days** (`0` gaps) | **`70.67 GB`** (`704,676` Parquet files) | **`20`** (OKX, Binance, Bybit, Coinbase, RSS) | **`BTC` · `ETH` · `SOL`** | **`M_eff ≈ 1.11`** (`VIF ≈ 2.70`) | **Closed (Net Edge < 0)** |

---

## System Architecture

```mermaid
flowchart LR
    subgraph VPS["1. Collector (VPS 24/7)"]
        FEEDS["OKX · Binance · Bybit<br/>Coinbase Spot · RSS/Fed/SEC"] --> PARQUET["Apache Parquet (zstd)<br/>~2.5 GB / day"]
        PARQUET --> GDRIVE["Google Drive Backup<br/>Hourly · MD5 Verified"]
        VPS_OPS["Telegram Alerts<br/>Daily Health Report"]
    end

    subgraph LOCAL["2. Analyzer (Local Mac · Polars)"]
        SYNC["scripts/sync_data.sh"] -.->|rsync| PARQUET
        SYNC --> LOADER["MarketDataLoader<br/>1s Base Disk Cache"]
        LOADER --> FEATURES["FeatureEngine<br/>Global/Spot CVD · L2 Walls · News Drift"]
        FEATURES --> API["ThreadingHTTP API<br/>LRU RAM Cache (~1 ms)"]
        API --> UI["Web Terminal<br/>Lightweight Charts v5 (Offline)"]
    end

    subgraph RESEARCH["3. Empirical Audits & Verdict"]
        FEATURES --> S1["Study #01<br/>Factor Audit (VIF + WF)"]
        FEATURES --> S2["Study #02<br/>L2 Walls · Liq · RSS"]
        S1 & S2 --> PM["Post-Mortem v1.0<br/>Pivot to v2.0 (4h / 1d)"]
    end
```

---

## Empirical Verdict (`v1.0.0` Post-Mortem)

Phase 1 tested whether a custom multi-venue microstructure pipeline (`2026-11-09` → `2026-12-06`) could deliver positive net expectancy on `1s–15m` horizons under retail OKX execution fees (`8–10 bps` Taker round-trip, `~2 bps` Maker + adverse selection).

**Conclusion: formally closed as a documented negative result.**

- **Execution-cost barrier:** Only one factor (`cb_premium_z24h` at `15m`) survived all econometric gates (VIF adjustment, 4/4 weekly stability, per-asset significance, zero look-ahead): `IC = +0.0684`, VIF-corrected `t = +3.63`. Its gross `Q5–Q1` spread of **`+3.7` to `+5.1 bps`** cannot clear retail Taker fees (`8–10 bps` RT), while passive Maker execution is eroded by adverse selection and partial fills.
- **Single-regime trap:** All `27.33` days fell within a single deep bear regime (`BTC -37.3%`, `ETH -31.5%`, `SOL -28.2%`, `>$7.8B` liquidations), leaving insufficient statistical power and cross-asset independence (`0.84–0.86` intraday correlation) for higher-horizon modeling.

### Four Documented Econometric Pitfalls

| # | Methodological Trap | Naive Result (Before Fix) | True Result (After Fix) | Root Cause |
| :-: | :--- | :--- | :--- | :--- |
| **1** | **Unadjusted `POOLED` t-stats** | `SHORT_CASCADE 4h`: `t = +2.85` | **`t = +1.76`** (`|t| < 2.0` on all horizons) | Intraday correlation `0.84–0.86` yields `VIF ≈ 2.70` (`M_eff ≈ 1.11`), inflating naive t-stats by `~1.64×`. |
| **2** | **USD-denominated Open Interest** | `oi_chg_1h` corr `-0.801` with price | In base coins: **`IC = -0.0086` (`t = -0.11`)** | `OI_USD = OI_coins × price` leaked pure price returns into the positioning feature. |
| **3** | **L2 Wall `ABSORBED` Look-Ahead** | `ABSORBED 1m`: **`+7.11 bps`**, `WR 80.4%`, `t = +25.46` | Post-confirmation (`+60s`): **`post_15m = -0.31 bps`** | Label required `60s` after wall disappearance to confirm no `2 bps` break; the entire move occurred before confirmation. |
| **4** | **RSS News Reverse Causality** | `BitcoinMagazine`: `vol_ratio_15m = 1.45×` | After removing `34.3%` recaps: **`1.04×`** (`Fresh Clean: 0.86×`) | Crypto RSS outlets publish recaps *after* `≥60 bps` moves; sentiment had `t = -0.67..+0.15`. |

### Research Reports

- **Post-Mortem & v2.0 Rationale:** [research/POST_MORTEM_V1.md](research/POST_MORTEM_V1.md)
- **Study #01 — Multi-Venue Factor Audit:** [Markdown](research/reports/01_factor_audit.md) · [Interactive HTML](research/reports/01_factor_audit.html)
- **Study #02 — Event Studies (L2 Walls, Liquidations, RSS):** [Markdown](research/reports/02_event_studies.md) · [Interactive HTML](research/reports/02_event_studies.html)

---

## Repository Structure

```text
crypto-perp-quant/ (archive/v1-microstructure)
├── collector/                 # Autonomous 24/7 VPS collector (OKX, Binance, Bybit, Coinbase, RSS)
│   ├── collector_service.py   # Async WS/REST ingestion writing zstd-compressed Parquet partitions
│   ├── cloud_backup.sh        # Hourly Google Drive backup of completed UTC days (rclone + MD5)
│   ├── manage_pairs.sh        # Zero-downtime pair hot-reload CLI
│   ├── deploy_server.sh       # Ubuntu systemd + logrotate installer
│   └── README.md              # Collector deployment & operations guide
├── analyzer/                  # Local Polars research engine, HTTP API & Web Terminal
│   ├── loader.py              # MarketDataLoader: unified multi-venue bars (1s base disk cache)
│   ├── features.py            # L2 liquidity wall lifecycle, news drift, Global CVD divergences
│   ├── server.py              # Local ThreadingHTTP API with LRU RAM cache (~1 ms warm)
│   └── ui/                    # Zero-build offline dashboard (TradingView Lightweight Charts v5.2.1)
├── research/                  # Reproducible Phase 1 econometric studies & reports
│   ├── POST_MORTEM_V1.md      # Executive post-mortem & v2.0 transition rationale
│   ├── study_01_factor_audit.py
│   ├── study_02_event_studies.py
│   └── reports/               # Final reports (.md, .html) and raw study outputs (.json)
├── scripts/                   # Local macOS operational scripts (auto-resolve repo root)
│   ├── setup_cloud_backup.sh  # Renew Google Drive OAuth token via SSH tunnel (every 7 days)
│   ├── sync_data.sh           # Incremental rsync of Parquet partitions from VPS
│   ├── setup_alerts.sh        # Configure Telegram alerts & daily health report on VPS
│   └── restore_from_drive.sh  # Restore local data/ directory from Google Drive tarballs
├── tests/                     # Unit test suite (71 tests across loader, features, API, feeds)
└── requirements.txt           # Local research environment dependencies (polars, pyarrow)
```

---

## Cloud Collector Operations (`scripts/`)

The VPS collector runs 24/7 and archives completed UTC days hourly to Google Drive with MD5 verification. All scripts in `scripts/` resolve `.collector_host` and `data/` relative to the repository root:

```bash
# Renew Google Drive OAuth token on the VPS (required every 7 days in OAuth testing mode)
./scripts/setup_cloud_backup.sh

# Incremental rsync of Parquet partitions from VPS to local Mac (pass server IP on first run)
./scripts/sync_data.sh [SERVER_IP]

# Configure Telegram failure alerts and daily status summary
./scripts/setup_alerts.sh

# Restore local data/ partitions from a downloaded Google Drive backup folder
./scripts/restore_from_drive.sh /path/to/okx-collector-data
```

---

## Local Setup, CLI & Tests

```bash
# 1. Create virtual environment (Python 3.11+)
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# 2. Run unit test suite (uses synthetic datasets — no raw Parquet required)
./.venv/bin/python -m unittest discover -s tests -v

# 3. Analyzer CLI & local web terminal (http://127.0.0.1:8080)
./.venv/bin/python -m analyzer coverage
./.venv/bin/python -m analyzer bars --inst BTC --interval 5m --start 6h
./.venv/bin/python -m analyzer ui

# 4. Reproduce Phase 1 research audits
./.venv/bin/python research/study_01_factor_audit.py
./.venv/bin/python research/study_02_event_studies.py
```

For VPS deployment and collector configuration details, see [collector/README.md](collector/README.md).
