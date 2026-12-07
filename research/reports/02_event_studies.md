# Badanie #02: Event Studies — Ściany L2 (OKX/Binance/Bybit), Kaskady Likwidacji i Audyt 3 184 Newsów (Rewizja v1.0 — Zamknięcie Etapu)

**Data wygenerowania:** 2026-12-07 | **Zakres danych:** `2026-11-09 12:06 UTC` → `2026-12-06 20:05 UTC` (`27.33` dnia, `0` luk)  
**Instrumenty:** `BTC`, `ETH`, `SOL` | **Giełdy L2:** `OKX`, `Binance`, `Bybit`  
**Status metodologiczny:** Rewizja końcowa `v1.0` (korekta `VIF = 2.70` dla statystyk `POOLED`, jawne zwroty *post-confirmation* `1m→5m/15m/1h`, ścisłe `.shift(1)` i `LIQ_MIN_USD` w kaskadach, test `fresh_vol_ratio_15m` per źródło newsów).  
**Powiązane pliki:**
- Skrypt badawczy: [study_02_event_studies.py](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/study_02_event_studies.py)
- Interaktywny raport wizualny (HTML): [02_event_studies.html](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/02_event_studies.html)
- Surowe metryki (JSON): [02_event_studies_data.json](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/02_event_studies_data.json)
- Post-Mortem etapu `v1.0`: [POST_MORTEM_V1.md](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/POST_MORTEM_V1.md)

---

> [!IMPORTANT]
> **Główny wniosek z rewizji końcowej Badania #02 (Wynik Negatywny):**
> Po usunięciu wszystkich błędów metodologicznych (**label look-ahead** `break_window_s = 60s` w `ABSORBED`, **VIF = 2.70** dla korelacji między aktywami w `POOLED`, **shift(1)** w Z-score likwidacji oraz **reverse causality** w recapach RSS) **żaden z badanych sygnałów zdarzeniowych na krótkich interwałach nie generuje statystycznie istotnej, tradable przewagi pokrywającej detaliczne koszty egzekucji na OKX (`8–10 bps` Taker RT, `~2 bps` Maker RT + *adverse selection*)**:
> 1. **`ABSORBED` L2 (`N = 1 966`):** Pozorny wynik `+7.11 bps` (`t = +25.46`) w pierwszej minucie to w 100% efekt okna weryfikacji etykiety (`break_window_s = 60s`). Czyste zwroty *post-confirmation* są statystycznie nieistotne: `post_5m = +1.07 bps` (`t = +1.52`, WR `50.3%`), `post_15m = -0.31 bps` (`t = -0.28`), `post_1h = -0.66 bps` (`t = -0.31`).
> 2. **Kaskady likwidacji (`POOLED` po korekcie `VIF = 2.70`):** Po uwzględnieniu korelacji BTC/ETH/SOL (`M_eff ≈ 1.11`) **żaden horyzont nie przekracza `|t| ≥ 2.0`**: `SHORT_CASCADE` spada z pozornego `t = +2.40` (1h) / `+2.85` (4h) do **`t = +1.40` (1h)** i **`t = +1.76` (4h)**; `LONG_CASCADE` ma `t = -1.03` (1h) i `-1.30` (4h).
> 3. **Newsy RSS (`3 184` rekordów):** Nawet pozornie najsilniejszy portal `BitcoinMagazine` (`1.45×` zmienności bazowej na wszystkich artykułach) po odfiltrowaniu recapów spada do **`1.04×`** (`fresh_n = 135`) — czysta norma rynkowa. Jedynym realnym katalizatorem zmienności pozostaje oficjalny kanał **`FedReserve`** (`fresh_vol_ratio_15m = 1.48×`, `N = 12`).

---

## 1. Filar I: Event Study Ścian L2 (`OKX`, `Binance`, `Bybit`)

### 1.1 Metodologia (Higiena Zdarzeń i Korekta `break_window_s = 60s`)
Przeskanowaliśmy pełny orderbook L2 na wszystkich 3 giełdach (w 2-godzinnych oknach) z progami: `BTC ≥ $1.5M`, `ETH ≥ $1.0M`, `SOL ≥ $0.5M`. Z `600 643` surowych epizodów po klastrowej deduplikacji (`cooldown = 5 min`) pozostało **`107 964` niezależnych zdarzeń**.

Ponieważ detektor w [features.py](file:///Users/kamilporebski/PycharmProjects/OKX-agent/analyzer/features.py#L376-L386) wymaga `break_window_s = 60s` po zniknięciu ściany (`eff_end`), aby rozstrzygnąć między `ABSORBED` a `BROKEN`, momentem realnie dostępnym do wejścia w pozycję na żywo jest **`t = eff_end + 60s`**. Dlatego w poniższej tabeli oddzielamy obciążony zwrot `0→1m` od czystych zwrotów *post-confirmation* (`post_5m = def_5m - def_1m`, `post_15m = def_15m - def_1m`, `post_1h = def_1h - def_1m`).

### 1.2 Tabela Główna: Wyniki Pooled wg Statusu Ściany (Raw 1m vs Czyste Post-Confirmation)

| Status ściany | N (OKX / Bin / Byb) | 1m Raw *(bias!)* | **post_5m (`1m→5m`)** | post_5m WR / t-stat | **post_15m (`1m→15m`)** | post_15m WR / t-stat | **post_1h (`1m→1h`)** | post_1h t-stat |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`ABSORBED`** | **1 966** (511 / 1 126 / 329) | `+7.11` (`t=+25.46`) | **`+1.07 bps`** | `50.3%` / `+1.52` | **`-0.31 bps`** | `49.4%` / `-0.28` | **`-0.66 bps`** | `-0.31` |
| **`BROKEN`** | **10 920** (3 658 / 5 246 / 2 016) | `-1.28` (`t=-7.41`) | **`+0.66 bps`** | `52.2%` / `+2.05` | **`+0.58 bps`** | `51.8%` / `+1.09` | **`-1.46 bps`** | `-1.46` |
| **`FADED_AT_TOUCH`** | **16 797** (4 469 / 7 708 / 4 620) | `-0.26` (`t=-2.12`) | **`+0.22 bps`** | `49.8%` / `+0.97` | **`+0.18 bps`** | `50.0%` / `+0.47` | **`-0.17 bps`** | `-0.22` |
| **`SPOOFED`** | **23 360** (7 032 / 10 046 / 6 282) | `-0.04` (`t=-0.49`) | **`+0.15 bps`** | `49.7%` / `+0.90` | **`+0.05 bps`** | `49.6%` / `+0.18` | **`-0.32 bps`** | `-0.54` |
| **`MOVED`** | **54 921** (26 460 / 14 385 / 14 076) | `-0.04` (`t=-0.75`) | **`-0.07 bps`** | `48.8%` / `-0.69` | **`+0.01 bps`** | `49.5%` / `+0.05` | **`-0.15 bps`** | `-0.39` |

### 1.3 Anatomia pułapki `break_window_s = 60s`

```mermaid
flowchart LR
    A["t = end_ts<br/>Ściana zniknęła z orderbooka<br/>(fill_ratio >= 0.25)"] --> B["Okno weryfikacji: 0s -> +60s<br/>(WallConfig.break_window_s = 60s)<br/>Czy cena przebiła o 2 bps?"]
    B -->|NIE przebiła| C["Etykieta: ABSORBED<br/>0->1m: +7.11 bps (t=+25.46)<br/>100% LABEL LOOK-AHEAD"]
    B -->|TAK przebiła| D["Etykieta: BROKEN<br/>0->1m: -1.28 bps (t=-7.41)<br/>100% LABEL LOOK-AHEAD"]
    C --> E["t = end_ts + 60s (start tradingu)<br/>post_5m = +1.07 bps (t=+1.52)<br/>post_15m = -0.31 bps (t=-0.28)"]
```

### 1.4 Konfluencja L2 × `cb_premium_z24h` i Newsy na czystym `post_15m` (`1m→15m`)

| Status L2 | CB Zgodne `post_15m` (N) | CB Zgodne WR / t-stat | CB Sprzeczne `post_15m` (N) | CB Sprzeczne WR / t-stat | Spread CB (bps) | Bez Newsa `post_15m` (N) | Okno Newsa `post_15m` (N) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`ABSORBED`** | `-1.15 bps` (616) | `48.4%` / `-0.57` | `+0.77 bps` (467) | `51.2%` / `+0.31` | `-1.92` | `-3.22 bps` (730) | `+1.41 bps` (1 236) |
| **`BROKEN`** | **`+2.88 bps`** (3 564) | `54.9%` / **`+3.02`** | **`-1.57 bps`** (2 741) | `48.3%` / `-1.30` | **`+4.45`** | `+1.20 bps` (4 001) | `+0.23 bps` (6 916) |
| **`FADED_AT_TOUCH`** | `+1.58 bps` (4 716) | `52.5%` / `+2.10` | `-0.80 bps` (4 685) | `47.6%` / `-0.96` | `+2.38` | `+0.30 bps` (5 929) | `+0.12 bps` (10 865) |
| **`SPOOFED`** | `+1.20 bps` (6 228) | `51.6%` / `+1.95` | `-0.73 bps` (6 439) | `48.4%` / `-1.21` | `+1.93` | `+0.51 bps` (8 425) | `-0.20 bps` (14 931) |
| **`MOVED`** | `+0.52 bps` (13 878) | `51.3%` / `+1.23` | `-0.80 bps` (14 019) | `47.6%` / `-1.89` | `+1.32` | `-0.03 bps` (22 275) | `+0.03 bps` (32 630) |

**Wniosek z Filaru I:** Po oczyszczeniu z 60-sekundowego *label look-ahead* jedynym statystycznie widocznym zjawiskiem jest przeniesienie sygnału `cb_premium_z24h` z Badania #01 na wybite ściany (`BROKEN` × `cb_aligned_post_15m`: `+2.88 bps`, spread `+4.45 bps`). Jest to jednak kwota **poniżej prowizji Taker (`8–10 bps`)** i zbyt wąska na detaliczny Maker (`~2 bps` + *adverse selection*).

---

## 2. Filar II: Event Study Kaskad Likwidacji (`5m`, Rolling 7d `shift(1)`, `Z ≥ 4.0`, `VIF = 2.70`)

### 2.1 Metodologia (Zero Look-Ahead + Korekta VIF)
Na świecach 5m policzyliśmy Z-score wolumenu likwidacji ze ścisłym przesunięciem średniej i odchylenia standardowego o 1 świecę wstecz (`.shift(1)`), wymusiliśmy minimalną wartość kaskady (`LIQ_MIN_USD`: `BTC ≥ $500k`, `ETH ≥ $300k`, `SOL ≥ $100k`), `cooldown = 30 min`, a dla wszystkich zagregowanych statystyk `POOLED` zastosowaliśmy korektę **`POOLED_CROSS_ASSET_VIF = 2.70`** (zgodnie z Badaniem #01). Próg konfluencji `cb_premium_z24h` ujednolicono do `|cb_z| > 0.5`.

### 2.2 Wyniki Pooled (t-stat po korekcie VIF=2.70) oraz Per-Asset

| Typ kaskady | Widok | N | Mediana Liq (USD) | 5m Mean (bps) | 15m Mean (bps) | 1h Mean / Med (bps) | 1h WR / **t-stat** | 4h Mean / Med (bps) | **4h t-stat** |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`LONG_CASCADE`** *(kupno dołka)* | **POOLED (VIF)** | **129** | — | `-14.66` | `-13.25` | `-18.94` / `-3.00` | `48.1%` / **`-1.03`** | `-61.32` / `-4.44` | **`-1.30`** |
| `LONG_CASCADE` | BTC | 50 | `$14.70M` | `-15.89` | `-17.81` | `-33.69` / `-11.11` | `42.0%` / `-1.77` | `-80.45` / `+5.60` | `-1.76` |
| `LONG_CASCADE` | ETH | 34 | `$14.00M` | `-6.99` | `-12.22` | `-13.42` / `-8.54` | `47.1%` / `-0.64` | `-54.76` / `-0.47` | `-1.01` |
| `LONG_CASCADE` | SOL | 45 | `$1.79M` | `-19.09` | `-8.97` | `-6.73` / `+7.34` | `55.6%` / `-0.37` | `-45.02` / `-12.77` | `-0.88` |
| **`SHORT_CASCADE`** *(squeeze fade)* | **POOLED (VIF)** | **173** | — | `+5.44` | `+9.28` | `+20.06` / `+24.76` | `64.2%` / **`+1.40`** | `+48.36` / `+29.18` | **`+1.76`** |
| `SHORT_CASCADE` | BTC | 54 | `$4.69M` | `+3.30` | `+9.59` | `+28.68` / `+43.73` | `72.2%` / `+1.86` | `+79.02` / `+61.52` | `+3.06` |
| `SHORT_CASCADE` | ETH | 55 | `$3.18M` | `+5.80` | `+9.76` | `+19.54` / `+24.16` | `61.8%` / `+1.30` | `+39.47` / `+42.62` | `+1.31` |
| `SHORT_CASCADE` | SOL | 64 | `$0.48M` | `+6.93` | `+8.62` | `+13.24` / `+20.71` | `59.4%` / `+0.89` | `+29.70` / `+4.15` | `+0.98` |

**Konfluencja z `cb_premium_z24h` (`|cb_z| > 0.5`, t-stat po korekcie `VIF = 2.70`):**
- `LONG_CASCADE`: `cb_confirmed_15m = -2.18 bps` (`N=75`, `t = -0.13`), `cb_against_15m = -51.21 bps` (`N=12`, `t = -1.15`).
- `SHORT_CASCADE`: `cb_confirmed_1h = +27.08 bps` (`N=102`, WR `67.6%`, **`t = +1.47`**), `cb_against_1h = +41.76 bps` (`N=25`, `t = +1.17`).

**Wniosek z Filaru II:** Korekta `VIF = 2.70` obnażyła iluzję istotności w danych `POOLED`. Na 27.33 dnia (i zaledwie ~54 zdarzeń na aktywo w jednym reżimie głębokiej bessy `-37.30%`) **żaden horyzont `POOLED` ani konfluencja z CB Premium nie przekracza `|t| ≥ 2.0`**. Jedyny wynik powyżej `2.0` (`BTC SHORT_CASCADE 4h`, `t = +3.06`) jest bezpośrednim odbiciem spadkowego trendu BTC w tym konkretnym miesiącu.

---

## 3. Filar III: Audyt 3 184 Newsów (Higiena Czasu i Weryfikacja `fresh_vol_ratio_15m`)

### 3.1 Lejek Czyszczenia Newsów (`first_seen_ts` wyłącznie)
- Surowe rekordy: **`3 184`** → Live bez backfillu: **`3 129`** (`-55`) → Unikalne (Jaccard ≥ 0.40 w 6h): **`3 000`** (`-129`) → Świeże bez recapów i bez ruchu ≥ 60 bps przed publikacją: **`1 970`** (**`-1 030` = 34.3% artykułów wtórnych!**).
- Opóźnienie `published_at → first_seen_ts`: mediana **`0.9 min`**, `p75 = 1.6 min`, `p90 = 6.1 min`, ponad 15 min: **`2.7%`**.

### 3.2 Volatility Kill-Switch: Weryfikacja Źródeł Przed i Po Odfiltrowaniu Recapów

Baseline rynkowy BTC: `|ret_15m| = 26.65 bps` (mediana `15.31 bps`), `|ret_1h| = 52.82 bps`.

```mermaid
xychart-beta
    title "Zmienność BTC 15m po newsie PO usunięciu recapów (fresh_vol_ratio_15m, 1.00 = norma)"
    x-axis ["FedReserve", "BitcoinMag", "TheBlock", "Decrypt", "TheDefiant", "CryptoSlate", "CoinTelegr"]
    y-axis "Fresh Vol Ratio 15m (x baseline)" 0.7 --> 1.6
    bar [1.48, 1.04, 0.86, 0.86, 0.85, 0.82, 0.81]
```

| Źródło / Koszyk | N All | Vol Ratio 15m (All) | **N Fresh** *(bez recapów)* | **Fresh Vol Ratio 15m** | Werdykt po usunięciu *Reverse Causality* |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **`FedReserve`** *(oficjalny)* | 14 | `1.35×` | **12** | **`1.48×`** | **Jedyny realny katalizator makro** *(wzrost po oczyszczeniu!)* |
| `Official (FedReserve + SEC)` | 17 | `1.24×` | — | — | Selektywny kill-switch (`< 1%` czasu) |
| **`BitcoinMagazine`** | 231 | `1.45×` *(pułapka!)* | **135** | **`1.04×`** | **Fałszywy alarm — 1.45× było efektem recapów!** |
| `TheBlock` | 344 | `1.07×` | 218 | `0.86×` | Poniżej normy rynkowej |
| `Decrypt` | 302 | `0.97×` | 203 | `0.86×` | Poniżej normy rynkowej |
| `TheDefiant` | 1 192 | `1.15×` | 773 | `0.85×` | Poniżej normy rynkowej |
| `CryptoSlate` | 516 | `1.06×` | 354 | `0.82×` | Poniżej normy rynkowej |
| `CoinTelegraph` | 395 | `0.94×` | 271 | `0.81×` | Poniżej normy rynkowej |
| *Wszystkie świeże (`Fresh Clean`)* | *3 000* | *`1.10×`* | ***1 970*** | ***`0.86×`*** | *Dowód na odwróconą przyczynowość w krypto-RSS* |

### 3.3 Post-News Directional Drift (`High Impact Fresh`, `N = 155`)
- `15m`: `-1.79 bps` (WR `49.0%`, `t = -0.67`) | `1h`: `+0.88 bps` (WR `52.3%`, `t = +0.13`) | `4h`: `+1.93 bps` (WR `49.0%`, `t = +0.15`).
- **Wniosek:** Sentyment słownikowy z nagłówków RSS ma zerową moc predykcyjną, a wszystkie 6 portali krypto-RSS (włącznie z `BitcoinMagazine`) po odfiltrowaniu recapów nie generuje ponadnormatywnej zmienności.

---

## 4. Formalne Zamknięcie Badania #02 i Całego Etapu `v1.0`

Na podstawie pełnego audytu Badania #01 (v1.1) oraz skorygowanego Badania #02 (v1.0) **oficjalnie zamykamy linię badawczą `v1.0` (mikrostruktura `1s–15m`, orderbook L2, kaskady likwidacji i newsy RSS)** jako udokumentowany, rygorystyczny **wynik negatywny**:

1. **Brak ekonomicznie tradable alfy po kosztach:** Po wyeliminowaniu *label look-ahead* (`break_window_s = 60s`), korelacji między aktywami (`VIF = 2.70`), artefaktu `OI` w USD oraz *reverse causality* w newsach, jedynym statystycznie stabilnym sygnałem pozostał `cb_premium_z24h` na 15m (`+3.7` do `+5.1 bps` brutto, lub `+4.45 bps` w konfluencji z `BROKEN` L2) — co przy detalicznych prowizjach OKX (`8–10 bps` Taker RT, `~2 bps` Maker RT + ryzyko *adverse selection*) nie pozwala na budowę trwale zyskownej strategii.
2. **Niewystarczająca różnorodność reżimów:** `27.33` dnia (`70.67 GB`) obejmuje wyłącznie jeden reżim głębokiej bessy (`BTC -37.30%`), co uniemożliwia wiarygodną walidację strategii na wyższych horyzontach oraz trenowanie modeli ML bez przeuczenia.
3. **Kierunek dalszych prac (`v2.0`):** Pełne uzasadnienie przejścia do nowej architektury `v2.0` (wieloletnie dane `2022–2026`, interwały `4h / 1d`, szeroki koszyk płynnych perpów OKX, gdzie koszty egzekucji stanowią ułamek oczekiwanego ruchu) zostało udokumentowane w [POST_MORTEM_V1.md](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/POST_MORTEM_V1.md).
