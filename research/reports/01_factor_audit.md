# Badanie #01: Mapa Reżimów i Audyt 18 Czynników Mikrostruktury (Alpha Factor Audit)

**Data badania:** 2026-12-06  
**Zakres danych:** `2026-11-09 12:06 UTC` → `2026-12-06 20:05 UTC` (**27.33 pełnych dób / 656.0 h**)  
**Zbadane instrumenty:** `BTC`, `ETH`, `SOL` (okno bazowe `15m`, ponad **7 500–7 869** obserwacji na czynnik)  
**Pliki powiązane:**  
- Interaktywny pulpit wykresów: [01_factor_audit.html](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/01_factor_audit.html)  
- Reprodukowalny skrypt Polars: [study_01_factor_audit.py](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/study_01_factor_audit.py)  
- Surowe metryki JSON: [01_factor_audit_data.json](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/01_factor_audit_data.json)

---

> [!IMPORTANT]
> **Główny cel Badania #01:** Zanim wytrenujemy jakikolwiek model Machine Learning, musimy sprawdzić **każdą cechę osobno** pod kątem czystej mocy predykcyjnej, stabilności w czasie i opłacalności po prowizjach giełdowych. Zaczynamy również naszą wspólną naukę rzemiosła *quant research*.

---

## 1. Mapa Reżimów: Co wydarzyło się w ciągu tych 27.3 dni?

Twoje **70.67 GB** danych (704 676 plików Parquet, 0.0 minut luk) uchwyciło **brutalny, wielofalowy rynek niedźwiedzia** z ostrymi odbiciami i kaskadami likwidacji na ponad **\$7.8 mld USD**:

| Aktywo | Start (9.11) | Koniec (6.12) | Zmiana | Szczyt (High) | Dołek (Low) | Max Drawdown | Obrót Perps | Likwidacje Long / Short | Średnia CB Premia |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTC** | `$74 532.5` | `$46 729.5` | **-37.30%** | `$75 549.4` *(9.11 15:00)* | `$40 762.0` *(5.12 13:00)* | **-46.05%** | **\$930.63B** | **\$3 508.4M** / \$1 346.9M | `-10.49 bps` |
| **ETH** | `$2 117.75` | `$1 450.91` | **-31.49%** | `$2 150.94` *(9.11 15:00)* | `$1 242.15` *(5.12 13:00)* | **-42.25%** | **\$514.23B** | **\$1 836.9M** / \$690.8M | `-11.38 bps` |
| **SOL** | `$86.43` | `$62.07` | **-28.18%** | `$88.01` *(9.11 15:00)* | `$51.64` *(4.12 23:00)* | **-41.32%** | **\$89.16B** | **\$365.1M** / \$116.8M | `-10.73 bps` |

### Rozbicie BTC na 4 tygodnie badawcze (`W1` – `W4`)

| Tydzień | Otwarcie → Zamknięcie | Zwrot | Min – Max | Obrót | Perp Delta | Spot Delta (BIN+CB) | Liq Long / Short | Śr. CB Premia |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **W1 (9–15.11)** | `$74 532 → $65 311` | **-12.37%** | `$61.9k – $75.5k` | \$181.32B | `-$5 198.9M` | `-$1 043.1M` | \$782.5M / \$158.0M | `-10.60 bps` |
| **W2 (16–22.11)** | `$65 311 → $61 240` | **-6.23%** | `$55.1k – $65.7k` | \$219.55B | `-$1 761.7M` | `-$473.1M` | \$710.8M / \$335.7M | `-16.20 bps` |
| **W3 (23–29.11)** | `$61 240 → $59 973` | **-2.07%** | `$57.3k – $64.6k` | \$176.35B | **`+$686.1M`** | **`-$183.3M`** | \$312.4M / \$287.5M | `-13.34 bps` |
| **W4 (30.11–6.12)** | `$59 973 → $46 730` | **-22.08%** | `$40.8k – $61.5k` | **\$353.41B** | `-$7 523.5M` | `-$180.5M` | **\$1 702.8M** / \$565.7M | **`-1.68 bps`** |

> [!TIP]
> **Pierwsza lekcja z samej anatomii makro (zanim policzyliśmy choćby jeden wskaźnik!):**
> Spójrz na **W3 (23–29 listopada)**: rynek zatrzymał się w konsolidacji (`-2.07%`), a agresywni spekulanci na kontraktach perpetuals kupili netto **`+$686.1M`**. Ale **Spot Delta (`-$183.3M`) oraz Coinbase Premia (`-13.34 bps`) wciąż były ujemne**! W kolejnym tygodniu **W4** nastąpiła kapitulacja do `$40 762` (`-22.08%`, `\$1.7B` likwidacji Longów). Zwróć też uwagę, że w **W4** podczas paniki na perpsach (`-$7.52B` delty!) sprzedaż na Spocie niemal wygasła (`-$180.5M`), a średnia **CB Premia podskoczyła z `-13.34` do `-1.68 bps`** — amerykańskie instytucje przestały sypać i zaczęły skupować kapitulację.

---

## 2. Akademia Quant Tradera: Narzędzia, Których Dzisiaj Używamy

Zanim obejrzysz tabele wyników, musisz perfekcyjnie rozumieć 6 pojęć — to one oddzielają rzetelną analizę ilościową od losowego zgadywania:

1. **Zero Look-Ahead Bias (Zakaz patrzenia w przyszłość):**
   - Każda cecha wyliczona na świecy $t$ używa **wyłącznie** danych do zamknięcia świecy $t$ (`closed = True`). Przyszły zwrot (target) liczymy ściśle od zamknięcia świecy $t$ do $t+h$:
     $$R_{t \to t+h} = \left(\frac{C_{t+h}}{C_t} - 1\right) \times 10\,000 \text{ [bps]}$$
   - *(Przypomnienie: $1\text{ bps} = 0.01\%$, czyli $100\text{ bps} = 1.00\%$).*

2. **Rolling Z-Score (Standaryzacja krocząca):**
   - Surowe wartości (np. *Spot Delta = +\$5M*) mają inne znaczenie przy niskiej i wysokiej zmienności oraz inną skalę dla BTC i SOL. Dlatego normalizujemy je do odchyleń standardowych w oknie ostatnich 24 godzin (96 świec `15m`):
     $$z_t = \frac{x_t - \mu_{t,\,96}}{\sigma_{t,\,96}}$$
   - Jeśli $z_t = +2.0$, oznacza to zdarzenie występujące rzadziej niż w ~2.5% świec ostatniej doby.

3. **Rank IC (Information Coefficient — Korelacja Spearmana):**
   - Zamiast zwykłej korelacji Pearsona (którą psuje jeden skrajny pik podczas krachu), używamy **korelacji rang Spearmana** między wartością czynnika $X_t$ a przyszłym zwrotem $R_{t \to t+h}$.
   - **Jak czytać Rank IC?** W tradingu intraday na 15m/1h **$\text{IC} = 0.03$ to dobry sygnał, $\text{IC} = 0.05$ to bardzo silny sygnał, a $\text{IC} > 0.08$ to rzadki, elitarny poziom**. Dlaczego tak małe liczby mają wielką moc? Mówi o tym *Fundamental Law of Active Management*:
     $$\text{IR} \approx \text{IC} \times \sqrt{B}$$
     gdzie $B$ to liczba niezależnych zagrań w roku. Jeśli masz choćby $\text{IC} = 0.05$, ale podejmujesz setki niezależnych decyzji, Twój wskaźnik Sharpe'a rośnie z pierwiastkiem z liczby transakcji.

4. **Korekta $t$-statystyki o autokorelację ($N_{\text{eff}}$):**
   - To pułapka, na której wykłada się większość początkujących: jeśli testujesz horyzont `4h` (16 świec) co każdą świecę `15m`, kolejne okna pokrywają się w 93.75%! Zwykły $t$-test udaje wtedy, że ma 4× lub 16× więcej obserwacji niż naprawdę.
   - Dlatego w tym badaniu dzielimy liczbę próbek przez długość horyzontu ($N_{\text{eff}} = N / h$):
     $$t_{\text{adj}} = \text{IC} \cdot \sqrt{\frac{N_{\text{eff}} - 2}{1 - \text{IC}^2}}$$
   - Dodatkowo liczymy **`IC Non-Overlap`** (tylko na rozłącznych oknach co $h$ świec). Sygnał uznajemy za statystycznie istotny, gdy $|t_{\text{adj}}| \ge 2.0$ (czyli prawdopodobieństwo przypadku $< 5\%$).

5. **Schodki Kwantylowe (`Q1 → Q5`) i Monotoniczność:**
   - Wewnątrz każdego aktywa dzielimy wszystkie świece na 5 równych koszyków po 20% według wartości czynnika: od najniższej (`Q1`) do najwyższej (`Q5`).
   - Dla każdego koszyka liczymy średni przyszły zwrot w bps. Idealny czynnik tworzy **schodek (monotoniczność $\pm 1.0$)**: zysk rośnie płynnie od `Q1` do `Q5` (lub maleje od `Q1` do `Q5`). Różnica **`Q5 - Q1`** mówi nam, ile punktów bazowych wynosi surowa przewaga na jedną transakcję.

6. **Próg Kosztów Transakcyjnych (Maker vs Taker Hurdle):**
   - W krypto nie handluje się za darmo. Jeśli wchodzisz i wychodzisz zleceniem **Taker (market)**, płacisz ok. **`8 bps`** w obie strony (lub więcej ze slippage). Jeśli wchodzisz zleceniem **Maker (limit)**, koszt spada do ok. **`0–2 bps`**. Jeśli średni spread `Q5 - Q1` na `15m` wynosi `+5 bps`, **Taker straci pieniądze, nawet mając `t-stat = +5.9`!**

---

## 3. Wyniki Empiryczne: Co Naprawdę Działa na Twoich Danych?

```mermaid
flowchart TD
    F["18 Zbadanych Czynników (9.11 - 6.12)"] --> T1["TIER 1: Silne i Stabilne"]
    F --> T2["TIER 2: Warunkowe / Do Konfluencji"]
    F --> N["SZUM / Zbędne na ciągłym 15m"]

    T1 --> C1["perp_basis_mean (4h IC=-0.094, SOL -0.164, Mono -1.0)"]
    T1 --> C2["cb_premium_z24h (15m IC=+0.068, t=+5.94, 4/4 tyg)"]
    T1 --> C3["retail_crowd_contrarian (4h IC=+0.088, 4/4 tyg)"]

    T2 --> C4["cvd_div_4h (BTC 1h IC=+0.105, Taker Net +1805 bps)"]
    T2 --> C5["bybit_buy_ratio_z (15m t=-2.14, 4/4 tyg)"]
    T2 --> C6["oi_price_overheat (4h IC=-0.055, 4/4 tyg)"]

    N --> C7["taker_imbalance (1h t=+0.03) / oi_chg_1h (80% kopia ceny)"]
```

### Tabela A: Ranking Głównych Czynników (`POOLED = BTC + ETH + SOL`, ok. `7 500–7 860` próbek)

#### Horyzont `15m` (Natychmiastowe echo przepływu instytucjonalnego)
| Czynnik | Rank IC | `t-stat` | `Q5-Q1` (bps) | Monot. | Tygodnie `W1..W4` | Bear IC | Recov IC | Kor. z `Rev1h` | Ocena |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`cb_premium_z24h`** | **`+0.0684`** | **`+5.94`** | `+3.7` | `0.9` | **4/4** (`+0.047..+0.082`) | `+0.0612` | **`+0.0857`** | `+0.220` | **TIER 1** *(tylko Maker / filtr)* |
| **`cb_premium_level`** | **`+0.0669`** | **`+5.83`** | `+5.1` | `0.9` | **4/4** (`+0.051..+0.087`) | `+0.0663` | **`+0.0727`** | `+0.233` | **TIER 1** *(tylko Maker / filtr)* |
| **`perp_basis_mean`** | **`-0.0471`** | **`-4.18`** | `+4.2` | `-0.7` | **4/4** (`-0.032..-0.068`) | `-0.0433` | `-0.0545` | `-0.042` | **TIER 1** *(niezależny od ceny)* |
| **`cvd_div_4h`** | `+0.0317` | `+2.79` | `+4.5` | `0.1` | 4/4 (`+0.001..+0.061`) | `+0.0527` | `-0.0078` | `+0.128` | TIER 2 *(zależny od reżimu)* |
| **`bybit_buy_ratio_z`** | `-0.0247` | `-2.14` | `+4.9` | `-1.0` | **4/4** (`-0.009..-0.048`) | `-0.0260` | `-0.0227` | `-0.094` | **TIER 1** *(kontrariański)* |
| `taker_imbalance` | `-0.0071` | `-0.63` | `-0.9` | `0.3` | 3/4 | `+0.0137` | `-0.0488` | `-0.266` | SZUM |

#### Horyzont `1h` i `4h` (Tu pojawiają się zyski pokrywające prowizje!)
| Czynnik | Horyzont | Rank IC | `t-stat` | `IC Non-Ovl` | `Q5-Q1` (bps) | Monot. | Tygodnie | Bear IC | Recov IC | Kor. z `Rev1h` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`cvd_div_4h`** | `1h` | **`+0.0614`** | **`+2.71`** | `+0.0603` | **`+19.8`** | `0.6` | 3/4 | **`+0.0925`** | `+0.0005` | `+0.128` |
| **`perp_basis_mean`** | `1h` | **`-0.0522`** | **`-2.31`** | `-0.0421` | **`+16.1`** | **`-1.0`** | 3/4 | `-0.0588` | `-0.0391` | **`-0.042`** |
| **`retail_crowd_contrarian`** | `1h` | **`+0.0438`** | `+1.90` | `+0.0245` | **`+21.5`** | `0.9` | **4/4** | `+0.0446` | `+0.0318` | **`-0.014`** |
| **`perp_basis_mean`** | `4h` | **`-0.0937`** | **`-2.07`** | `-0.0580` | **`+60.3`** | **`-1.0`** | **4/4** | **`-0.0982`** | **`-0.0852`** | **`-0.042`** |
| **`retail_crowd_contrarian`** | `4h` | **`+0.0884`** | `+1.92` | `+0.0521` | **`+72.0`** | `0.9` | **4/4** | `+0.1244` | `-0.0069` | **`-0.016`** |
| **`cvd_div_4h`** | `4h` | `+0.0767` | `+1.68` | `+0.0446` | `+45.2` | `0.9` | **4/4** | `+0.1271` | `-0.0181` | `+0.128` |
| **`oi_price_overheat`** | `4h` | `-0.0549` | `-1.20` | `-0.0588` | `+18.5` | `-0.9` | **4/4** | `-0.0847` | `+0.0066` | `+0.024` |

### Rozkład kwantyli (`Q1 → Q5`) dla `perp_basis_mean` (Horyzont `4h`, `POOLED`)

```xychart-beta
    title "Sredni zwrot 4h (bps) wedlug kwantyli Perp Basis (Q1=dyskonto, Q5=premia)"
    x-axis ["Q1 (Dyskonto)", "Q2", "Q3", "Q4", "Q5 (Wysoka Premia)"]
    y-axis "Zwrot 4h (bps)" -60 --> 20
    bar [8.12, -17.89, -24.19, -29.00, -52.22]
```

> Spójrz na te schodki: **`+8.12` → `-17.89` → `-24.19` → `-29.00` → `-52.22 bps`** (`Monotoniczność = -1.00`, **`Q5 - Q1 = +60.34 bps`**!). Ten sam efekt na **SOL `4h`** osiąga **`IC = -0.1642`** (`t = -2.11`, spread **`+89.32 bps`**, schodki `+27.84 → -1.22 → -29.09 → -31.46 → -61.48 bps`).

---

### Tabela B: Różnice Między Aktywami (`BTC` vs `ETH` vs `SOL`)

| Czynnik i Horyzont | **BTC** | **ETH** | **SOL** | Wniosek |
| :--- | :---: | :---: | :---: | :--- |
| **`cb_premium_z24h` (`15m`)** | **`IC=+0.0848 (t=4.26)`** | `IC=+0.0643 (t=3.22)` | `IC=+0.0592 (t=2.97)` | Najsilniejsze na BTC (instytucje USA handlują głównie BTC) |
| **`cvd_div_4h` (`1h`)** | **`IC=+0.1049 (t=2.67)`** | `IC=+0.0745 (t=1.90)` | `niskie` | Dywergencja CVD działa najsilniej na BTC (`+31.7 bps`) i ETH |
| **`perp_basis_mean` (`1h / 4h`)** | `IC=-0.0293` (`4h`) | `IC=-0.0954` (`4h`) | **`IC=-0.1642 (t=-2.11)`** | Im bardziej spekulacyjne aktywo (SOL), tym mocniej pęka zawyżony basis |
| **`retail_crowd_contrarian` (`4h`)** | `IC=+0.0473` | `IC=+0.0771` | **`IC=+0.1429 (+124.2 bps)`** | Detal na SOL jest najbardziej podatny na squeeze |

---

### Tabela C: Test Brutalnej Rzeczywistości — Prowizje na BTC (`1h` Non-Overlapping Q5 vs Q1)

Na **rozłącznych** 1-godzinnych oknach BTC (zero nakładania się transakcji, ~250 trejdów przez 27.3 dnia) zmierzyliśmy łączny wynik **Brutto** vs **Maker (`-2 bps`)** vs **Taker (`-8 bps`)**:

| Czynnik (`BTC 1h`) | Transakcje | Win Rate | Brutto (bps) | **Netto Maker (-2 bps)** | **Netto Taker (-8 bps)** |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`cvd_div_4h`** | 258 | **58.9%** | **`+3 869.4`** | **`+3 353.4`** | **`+1 805.4`** |
| **`bybit_buy_ratio_z`** *(odwrotny)* | 251 | **56.6%** | **`+2 180.2`** | **`+1 678.2`** | **`+172.2`** |
| **`cb_premium_level`** | 252 | 51.2% | `+1 884.3` | **`+1 380.3`** | **`-131.7`** |
| **`cb_premium_z24h`** | 249 | 52.2% | `+1 397.9` | `+899.9` | **`-594.1`** |
| **`oi_price_overheat`** | 259 | 59.5% | `+1 395.5` | `+877.5` | **`-676.5`** |

---

## 4. Tok Rozumowania Senior Quanta: Krytyczna Analiza Odkryć

1. **Dlaczego Coinbase Premium (`t = +5.94`) zarabia jako Maker, a przegrywa jako Taker?**
   - Gdy wieloryb na Coinbase Spot kupi duży blok BTC, cena na Coinbase wyskakuje ponad indeks OKX (`Q5`). W ciągu następnych 15 minut reszta giełd (`OKX/Binance/Bybit`) dogania Coinbase o średnio `+3.7` do `+8.1 bps`.
   - Gdybyś gonił ten sygnał zleceniem **market (Taker)** co godzinę, straciłbyś **`-131.7 bps`** do **`-594.1 bps`** na samych prowizjach! Wniosek: **Coinbase Premium to znakomity filtr kierunku oraz sygnał pod zlecenia limit (Maker), a nie samodzielny bot Takerowy na 15m.**

2. **Dlaczego `perp_basis_mean` i `retail_crowd_contrarian` działają tak czysto na `ETH/SOL` i `4h`?**
   - Korelacja obu czynników z ruchem ceny (`ret_1h_reversal`) wynosi zaledwie **`-0.042` i `-0.014`** (czyli wnoszą zupełnie nową informację, której nie ma na zwykłym wykresie świecowym!).
   - Gdy baza na perpach jest przegrzana (`mark > index`), lewarowani kupujący płacą coraz droższy koszt utrzymania długiej pozycji. W połączeniu z tłumem retailu zapakowanym w longi na Binance/Bybit tworzy to klasyczną bombę z opóźnionym zapłonem, która detonuje w horyzoncie `1h–4h` ze spreadem **`+60` do `+124 bps`**.

3. **Pułapka z `oi_chg_1h` (czego właśnie uniknęliśmy):**
   - Zwróć uwagę na kolumnę `Kor. z Rev1h` dla `oi_chg_1h`: wynosi aż **`-0.801`**! Dlaczego? Ponieważ `oi_usd = oi_w_monetach × cena`. Gdy cena rośnie, `oi_usd` rośnie mechanicznie niemal 1:1 z ceną, więc zmiana `oi_usd` udaje niezależną cechę, a w 80% powiela zwrot ceny! Natomiast **`oi_price_overheat`** używa znaku zmiany ceny × Z-score delty OI, dzięki czemu ma korelację z ceną tylko **`0.024`** — w przyszłym ML warto ponadto używać `oi` w monetach (`oi_okx + oi_binance + oi_bybit`), żeby całkowicie odciąć efekt mnożenia przez cenę.

4. **Ostrzeżenie w sprawie `cvd_div_4h` (uczciwość wobec reżimu):**
   - Na BTC `1h` **`cvd_div_4h`** osiągnęło aż **`+3 869.4 bps` brutto** (`+1 805.4 bps` nawet po Taker fees!), z bardzo wysokim Win Rate `58.9%`. Ale spójrz na rozbicie reżimowe: na próbie `POOLED 1h` w reżimie spadkowym (`Bear`) ma **`IC = +0.0925`**, a w odbiciach (`Recovery`) spada do **`+0.0005`** (na samym BTC trzyma się jednak na `+0.0560`). To bardzo ważna obserwacja: nie wiemy jeszcze na 100%, jak zachowa się w wielotygodniowej hossie — dlatego w modelu ML nie możemy polegać tylko na jednej cesze z `Bear`, lecz łączyć ją z cechami, które działają **w obu reżimach** (`perp_basis_mean`, `cb_premium_z24h`, `bybit_buy_ratio_z`).

5. **Dlaczego pojedyncze słupki `taker_imbalance`, `whale_imbalance` i `liq_net_exhaustion` wyszły słabo?**
   - Badanie #01 mierzyło je **na każdej kolejnej świecy `15m`** (przez 95% czasu te kolumny są bliskie zeru!). To dokładnie tak, jakby oceniać przydatność poduszki powietrznej po tym, co robi przez 99% jazdy bez wypadku.
   - Zjawiska takie jak **kaskada likwidacji**, **ściana L2 `ABSORBED`/`SPOOFED`** czy **news `HIGH IMPACT`** to **zdarzenia punktowe (Event Studies)** — i dokładnie tym zajmiemy się w **Badaniu #02**!

---

## 5. Podsumowanie Selekcji Cech & Następne Kroki

* **Wchodzą do zestawu bazowego ML (Tier 1 — stabilne w 4/4 tygodniach i niezależne od ceny):**
  1. `perp_basis_mean` (szczególnie horyzonty `1h–4h` i alty `ETH/SOL`)
  2. `cb_premium_z24h` & `cb_premium_level` (silny short-term lead na `15m–1h`, filtr instytucjonalny USA)
  3. `retail_crowd_contrarian` (kontrariański wskaźnik pozycjonowania na `1h–4h`)
  4. `bybit_buy_ratio_z` (kontrariański przepływ kont Bybit, `4/4` tygodnie)
* **Wchodzą jako cechy kontekstowe / warunkowe (Tier 2):**
  5. `cvd_div_4h` (bardzo wysoki zysk na BTC, wymaga filtrowania reżimu)
  6. `oi_price_overheat` (warto w kolejnym kroku zastąpić `oi` w USD na `oi` w monetach bazowych)
* **Odrzucamy w formie ciągłej `15m`:** surowy `taker_imbalance`, `ret_1h_reversal`, `binance_vs_okx_flow`, surowy `oi_chg_1h`.

### Jak otworzyć interaktywny raport wykresów?
Uruchom w terminalu na Macu:
```bash
open research/reports/01_factor_audit.html
```
Możesz tam klikaniem przełączać widok pomiędzy **`POOLED` / `BTC` / `ETH` / `SOL`** oraz horyzontami **`15m` / `1h` / `4h`**, oglądając na żywo ranking Rank IC i schodki kwantylowe `Q1–Q5`.

---

### Pytania do Ciebie przed Badaniem #02:
1. Przejrzyj wykresy w `01_factor_audit.html` i daj znać, które z powyższych pojęć (np. *dlaczego Maker vs Taker ma tak drastyczny wpływ*, *jak liczony jest `perp_basis_mean`*, albo *dlaczego `oi_chg_1h` nas oszukiwało*) chciałbyś jeszcze głębiej rozłożyć na czynniki pierwsze?
2. Gdy będziesz gotowy na **Badanie #02: Event Studies (Zdarzenia L2, Kaskady Likwidacji i Audyt 2 900 Newsów pod LLM)**, zbadamy, ile punktów bazowych dają:
   - Ściany `ABSORBED`, `BROKEN`, `SPOOFED` i `FADED_AT_TOUCH` na OKX, Binance i Bybit,
   - Nagłe skoki likwidacji (czy łapać odbicia po likwidacjach, czy grać z falą),
   - Wszystkie zgromadzone wiadomości makro (przygotowanie pod klasyfikację LLM).
