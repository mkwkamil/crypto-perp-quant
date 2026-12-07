# Stage 1 — Multi-Regime Dataset Audit & Gate #1 Report (`v2.0`, `2022–2026`)

**Generated:** `2026-12-07 20:00 UTC`  
**Verdict:** **PASS (Gate #1 Approved)**  
**Time Window:** `2022-01-01 00:00 UTC` → `2026-12-06 23:00 UTC` (`1,801` UTC days)  
**Universe:** `28` liquid OKX USDT-margined perpetual swaps (actual listing dates, zero survivorship backfilling)  
**Storage Footprint (`zstd` Parquet):** `data/raw = 123.5 MB` · `data/processed = 182.8 MB` (`panel_1h: 138.3 MB`, `panel_4h: 37.3 MB`, `panel_1d: 7.2 MB`)

---

## 1. Gate #1 Acceptance Checklist

| Check | Metric Across All 28 Pairs | Result | Status |
| :--- | :--- | ---: | :-: |
| **Time-series continuity (`1h`)** | Missing bars (`MISS`) / Gaps (`GAPS`) between listing & end | `0` / `0` | **PASS** |
| **Timestamp uniqueness** | Duplicate `(symbol, open_ts)` across `1h / 4h / 1d` | `0` | **PASS** |
| **Numerical & price sanity** | Non-positive prices (`<= 0`) / `NaN` or `Inf` rows | `0` / `0` | **PASS** |
| **OKX Mark & Index alignment** | Missing `mark_close` / `index_close` rows across `1,144,390` `1h` bars | `0` / `0` (`100.00%`) | **PASS** |
| **Coinbase Spot (`BTC/ETH/SOL`)** | Missing `1h` spot candles over `43,224` hours (`CB_GAP`) | `0` (`100.00%`) | **PASS** |
| **Binance Futures Taker Flow** | Missing `binance_delta_quote` rows (`1,144,390` `1h` bars) | `13` (`13` pre-Binance listing hrs on `OP/APT/ARB`; `0` interior gaps) | **PASS** |
| **Funding coverage (`funding_covered`)** | Unfunded `1h` bars (`null`, never fake `0.0`) | `5` (`4h` on `OP` + `1h` on `TIA` on listing day prior to 1st settlement) | **PASS** |

---

## 2. Multi-Regime Coverage & Cross-Sectional Breadth (`2022–2026`)

> **Research Split Reminder:** Years **`2022–2025`** constitute the **Discovery Window** (`4` full market cycles); **`2026`** is frozen as the **Out-of-Sample Lockbox Holdout**.

| Year | Role | Active Perps | Complete `1d` Bars | OKX Quote Vol ($B) | BTC Open ($) | BTC Close ($) | BTC Range ($ Low – $ High) | BTC Return |
| :-: | :--- | :-: | ---: | ---: | ---: | ---: | :---: | ---: |
| **2022** | Discovery | `24` | `8,316` | `$3,832.8B` | `$46,214` | `$16,545` | `$15,439 – $48,195` | `-64.2%` |
| **2023** | Discovery | `28` | `9,375` | `$3,558.2B` | `$16,546` | `$42,298` | `$16,504 – $44,747` | `+155.6%` |
| **2024** | Discovery | `28` | `10,248` | `$6,594.2B` | `$42,298` | `$93,579` | `$38,551 – $108,417` | `+121.2%` |
| **2025** | Discovery | `28` | `10,220` | `$8,928.4B` | `$93,579` | `$87,593` | `$74,505 – $126,174` | `-6.4%` |
| **2026** | **LOCKBOX (Holdout)** | `28` | `9,520` | `$5,571.3B` | `$87,593` | `$46,405` | `$40,762 – $97,900` | `-47.0%` |

---

## 3. Per-Asset Inventory (`1h`, `4h`, `1d` & Cross-Venue Completeness)

| Symbol | First `1h` Bar (UTC) | `1h` Rows | `4h` Rows (`INC`) | `1d` Rows (`INC`) | Mark/Idx Null | Bin Null | Funding Events (`OKX` / `Bin`) | Unfunded `1h` | OKX 5Y Vol ($B) |
| :--- | :---: | ---: | ---: | ---: | :-: | ---: | ---: | ---: | ---: |
| **`AAVE`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$95.3B` |
| **`ADA`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$166.6B` |
| **`APT`** | `2022-10-19 01:00` | `36,239` | `9,060` (`1`) | `1,510` (`1`) | `0/0` | `1` | `4,530` (`287` / `4243`) | `0` | `$103.2B` |
| **`ARB`** | `2023-03-23 14:00` | `32,506` | `8,127` (`1`) | `1,355` (`1`) | `0/0` | `1` | `4,064` (`287` / `3777`) | `0` | `$92.9B` |
| **`ATOM`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$57.5B` |
| **`AVAX`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$115.5B` |
| **`BCH`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$159.5B` |
| **`BTC`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$10,648.4B` |
| **`CRV`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$91.1B` |
| **`DOGE`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$1,002.5B` |
| **`DOT`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$95.0B` |
| **`ETC`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$142.4B` |
| **`ETH`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$12,252.1B` |
| **`FIL`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$158.1B` |
| **`INJ`** | `2023-11-30 11:00` | `26,461` | `6,616` (`1`) | `1,103` (`1`) | `0/0` | `0` | `3,308` (`287` / `3021`) | `0` | `$26.0B` |
| **`LINK`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$140.8B` |
| **`LTC`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$225.8B` |
| **`MANA`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$22.9B` |
| **`NEAR`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$103.7B` |
| **`OP`** | `2022-06-01 03:00` | `39,597` | `9,900` (`1`) | `1,650` (`1`) | `0/0` | `11` | `4,950` (`287` / `4663`) | `4` | `$124.2B` |
| **`SAND`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,599` (`483` / `5116`) | `0` | `$46.5B` |
| **`SOL`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,478` (`287` / `5191`) | `0` | `$1,537.5B` |
| **`SUI`** | `2023-05-05 03:00` | `31,485` | `7,872` (`1`) | `1,312` (`1`) | `0/0` | `0` | `3,936` (`287` / `3649`) | `0` | `$231.5B` |
| **`TIA`** | `2023-10-31 18:00` | `27,174` | `6,794` (`1`) | `1,133` (`1`) | `0/0` | `0` | `6,793` (`574` / `6219`) | `1` | `$63.9B` |
| **`TRX`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$47.6B` |
| **`UNI`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$101.5B` |
| **`XLM`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$47.2B` |
| **`XRP`** | `2022-01-01 00:00` | `43,224` | `10,806` (`0`) | `1,801` (`0`) | `0/0` | `0` | `5,403` (`287` / `5116`) | `0` | `$587.5B` |

### Edge-Case Audit Notes (Verified Clean)
1. **Partial initial `4h` / `1d` listing bars (`INC = 1` on `APT, ARB, INJ, OP, SUI, TIA`):** These 6 assets listed intraday on OKX (e.g. `ARB` at `14:00 UTC`, `OP` at `03:00 UTC`). Their very first `4h`/`1d` bucket has `bar_complete = False` and is automatically excluded by `perpquant/factors/universe.py` (which requires both `bar_complete == True` and a 30-day warm-up).
2. **Listing-day `unfunded_bars` (`OP = 4`, `TIA = 1`):** Occur strictly during the initial hours on listing day prior to the contract's first funding settlement. Marked `funding_covered = False` (`funding_rate_event = null`, never fake `0.0`).
3. **Listing-day `bin_null` (`OP = 11`, `APT = 1`, `ARB = 1`):** OKX listed these 3 swaps 1–11 hours earlier than Binance USD-M Futures; `binance_delta_quote` remains `null` (not `0.0`) for those initial hours. An archival 120-hour hole in `data.binance.vision` Feb/Apr 2022 monthly ZIPs on 9 pairs (`FIL, LTC, MANA, NEAR, SAND, SOL, TRX, XLM, XRP`) was automatically detected and healed to `0` missing bars via Binance `/fapi/v1/klines`.

---

## 4. OKX vs. Binance Vision Funding Overlap Audit (~96-Day Window)

OKX V5 public `/api/v5/public/funding-rate-history` retains ~96 days (`287` 8h settlements; `574` 4h settlements on `TIA`). Prior history (`2022-01` → `2026-09-02`) is spliced from `data.binance.vision` monthly `fundingRate` archives (`funding_source = "binance_archive"`) after snapping `<=11 ms` settlement jitter to the exact UTC hour.

| Symbol | OKX Rows | Binance Rows | Overlap Matched | Timestamp Match | Mode Interval | OKX Mean (bps) | Binance Mean (bps) | MAE (bps) | Pearson Corr |
| :--- | ---: | ---: | :---: | ---: | :-: | ---: | ---: | ---: | ---: |
| **`BTC`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.46` | `+0.49` | `0.24` | `0.626` |
| **`ETH`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.29` | `+0.36` | `0.29` | `0.682` |
| **`SOL`** | `287` | `5,480` | `287/287` | `100.0%` | `8h` | `+0.25` | `+0.31` | `0.28` | `0.772` |
| **`XRP`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.39` | `+0.39` | `0.28` | `0.705` |
| **`DOGE`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.48` | `+0.45` | `0.31` | `0.632` |
| **`ADA`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.25` | `+0.21` | `0.42` | `0.768` |
| **`AVAX`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.16` | `+0.20` | `0.31` | `0.835` |
| **`LINK`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.43` | `+0.48` | `0.32` | `0.643` |
| **`DOT`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `-0.13` | `+0.12` | `0.54` | `0.738` |
| **`UNI`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.53` | `+0.52` | `0.32` | `0.585` |
| **`LTC`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.44` | `+0.42` | `0.35` | `0.608` |
| **`BCH`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.09` | `+0.07` | `0.53` | `0.656` |
| **`ATOM`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `-0.62` | `-0.22` | `1.07` | `0.554` |
| **`NEAR`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.50` | `+0.57` | `0.39` | `0.518` |
| **`APT`** | `287` | `4,532` | `287/287` | `100.0%` | `8h` | `+0.08` | `+0.11` | `0.60` | `0.567` |
| **`ARB`** | `287` | `4,065` | `287/287` | `100.0%` | `8h` | `+0.06` | `+0.08` | `0.56` | `0.536` |
| **`OP`** | `287` | `4,950` | `287/287` | `100.0%` | `8h` | `-0.07` | `-0.03` | `0.72` | `0.576` |
| **`SUI`** | `287` | `3,941` | `287/287` | `100.0%` | `8h` | `+0.34` | `+0.34` | `0.33` | `0.769` |
| **`TIA`** | `574` | `6,793` | `574/574` | `100.0%` | `4h` | `-0.08` | `+0.04` | `0.42` | `0.517` |
| **`INJ`** | `287` | `4,721` | `287/287` | `100.0%` | `8h` | `-0.06` | `+0.07` | `0.73` | `0.647` |
| **`XLM`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.01` | `+0.11` | `0.46` | `0.773` |
| **`TRX`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `-1.81` | `-1.31` | `1.11` | `0.754` |
| **`AAVE`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.23` | `+0.42` | `0.39` | `0.662` |
| **`ETC`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.41` | `+0.45` | `0.46` | `0.501` |
| **`FIL`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.29` | `+0.28` | `0.47` | `0.516` |
| **`CRV`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `+0.52` | `+0.37` | `0.46` | `0.544` |
| **`SAND`** | `483` | `5,405` | `287/483` | `59.4%` | `4h` | `-3.08` | `-4.41` | `1.99` | `0.945` |
| **`MANA`** | `287` | `5,405` | `287/287` | `100.0%` | `8h` | `-0.69` | `-0.37` | `0.81` | `0.963` |

- **27 of 28 pairs** exhibit **100.0% timestamp alignment** (`287/287` on 8h contracts; `574/574` on `TIA`, where both OKX and Binance run an identical 4h schedule).
- **`SAND` (`287/483`, `corr = 0.945`):** OKX switched `SAND-USDT-SWAP` to 4h funding for part of Q4 2026 while Binance remained on 8h (`287/287` of Binance's 8h settlements match OKX with `0.945` correlation; the extra `196` settlements are native OKX 4h settlements, preserved accurately by `funding_count`).
- **Zero overlap leakage:** `0` `binance_archive` rows appear inside any symbol's native OKX retention window.
