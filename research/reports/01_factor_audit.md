# Badanie #01 (v1.1 — Korekta Metodologiczna): Mapa Reżimów i Audyt 18 Czynników Mikrostruktury

**Data badania:** 2026-12-07 *(rewizja v1.1 po audycie ekonometrycznym)*  
**Zakres danych:** `2026-11-09 12:06 UTC` → `2026-12-06 20:05 UTC` (**27.33 pełnych dób / 656.0 h**)  
**Zbadane instrumenty:** `BTC`, `ETH`, `SOL` (ramka bazowa `15m`, `7 500–7 869` obserwacji)  
**Pliki powiązane:**  
- Interaktywny pulpit wykresów: [01_factor_audit.html](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/01_factor_audit.html)  
- Skrypt badawczy Polars: [study_01_factor_audit.py](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/study_01_factor_audit.py)  
- Surowe metryki JSON: [01_factor_audit_data.json](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/01_factor_audit_data.json)

---

> [!IMPORTANT]
> **Co zmieniono w rewizji v1.1 (lekcja rygoru statystycznego):**
> 1. **Korekta `t-stat` w `POOLED` o korelację krzyżową aktywów (`VIF`):** Średnia korelacja zwrotów BTC/ETH/SOL wynosi $\bar{\rho} \approx 0.84\text{--}0.86$, więc `VIF = 1 + 2\bar{\rho} \approx 2.70`, co oznacza, że 3 aktywa dają tylko **$M_{\text{eff}} \approx 1.11$** niezależnego aktywa (a nie $3.0$!). Poprzednie `t-stat` w `POOLED` były zawyżone o $\sim 1.65\times$.
> 2. **Korekta na wielokrotne testowanie ($K = 216$ testów):** Przy 18 czynnikach × 3 horyzontach × 4 widokach próg Bonferroniego dla $\alpha = 0.05$ wynosi $|t| \ge 3.68$.
> 3. **Przeliczenie OI na monety bazowe (`oi_okx + oi_binance + oi_bybit`):** Usunięcie artefaktu mnożenia przez cenę (`oi_usd`) obnażyło, że wcześniejszy sygnał `oi_price_overheat` na `4h` był złudzeniem — na OI w monetach spada do szumu (`IC = -0.0086`, `t = -0.11`).
> 4. **Pełny Walk-Forward Out-of-Sample w Tabeli C:** Zastąpiono globalne kwantyle `Q1/Q5` i dobór znaku *ex post* kroczącym oknem 7-dniowym (zero wiedzy z przyszłości).
> 5. **Uczciwa ocena horyzontu `4h`:** 27.33 dnia to tylko ~164 rozłączne okna `4h` w jednym reżimie bessy — **za mała próba do trenowania ML na `4h`**.

---

## 1. Mapa Reżimów: Anatomia 27.3 Dni (`9.11 – 6.12.2026`)

| Aktywo | Start (9.11) | Koniec (6.12) | Zmiana | Szczyt | Dołek | MaxDD | Obrót Perps | Liq L / S (\$M) | Śr. CB Premia |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTC** | `$74 532.5` | `$46 729.5` | **-37.30%** | `$75 549.4` | `$40 762.0` | **-46.05%** | **\$930.63B** | **3 508.4** / 1 346.9 | `-10.49 bps` |
| **ETH** | `$2 117.75` | `$1 450.91` | **-31.49%** | `$2 150.94` | `$1 242.15` | **-42.25%** | **\$514.23B** | **1 836.9** / 690.8 | `-11.38 bps` |
| **SOL** | `$86.43` | `$62.07` | **-28.18%** | `$88.01` | `$51.64` | **-41.32%** | **\$89.16B** | **365.1** / 116.8 | `-10.73 bps` |

### Rozbicie BTC na tygodnie (`W1` – `W4`)

| Tydzień | Otwarcie → Zamknięcie | Zwrot | Obrót | Perp Delta | Spot Delta | Liq L / S (\$M) | Śr. CB Premia |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **W1 (9–15.11)** | `$74 532 → $65 311` | **-12.37%** | \$181.32B | `-$5 198.9M` | `-$1 043.1M` | 782.5 / 158.0 | `-10.60 bps` |
| **W2 (16–22.11)** | `$65 311 → $61 240` | **-6.23%** | \$219.55B | `-$1 761.7M` | `-$473.1M` | 710.8 / 335.7 | `-16.20 bps` |
| **W3 (23–29.11)** | `$61 240 → $59 973` | **-2.07%** | \$176.35B | **`+$686.1M`** | **`-$183.3M`** | 312.4 / 287.5 | `-13.34 bps` |
| **W4 (30.11–6.12)** | `$59 973 → $46 730` | **-22.08%** | **\$353.41B** | `-$7 523.5M` | `-$180.5M` | **1 702.8** / 565.7 | **`-1.68 bps`** |

---

## 2. Diagnostyka Ekonometryczna (Dlaczego Korekty Były Konieczne)

1. **Korelacja między aktywami w `POOLED`:**
   - `15m`: $\bar{\rho} = 0.8407 \implies \text{VIF} = 2.681 \implies M_{\text{eff}} = 1.119$
   - `1h`: $\bar{\rho} = 0.8531 \implies \text{VIF} = 2.706 \implies M_{\text{eff}} = 1.109$
   - `4h`: $\bar{\rho} = 0.8597 \implies \text{VIF} = 2.719 \implies M_{\text{eff}} = 1.103$
   - Wzór na skorygowaną efektywną próbę i $t$-statystykę w `POOLED`:
     $$N_{\text{eff}} = \frac{N}{h \cdot (1 + (M - 1)\bar{\rho})}, \qquad t_{\text{adj}} = \text{IC} \cdot \sqrt{\frac{N_{\text{eff}} - 2}{1 - \text{IC}^2}}$$
2. **Test na OI w monetach bazowych (`oi_coins`):**
   - Korelacja `oi_chg_1h` z `ret_1h_reversal` spadła z **`-0.801`** do **`+0.057`** (problem mnożenia przez cenę całkowicie wyeliminowany).
   - Jednocześnie **`oi_price_overheat`** straciło całą pozorną moc predykcyjną na wszystkich horyzontach (`15m`: `t = +0.21`, `1h`: `t = +0.25`, `4h`: `t = -0.11`) → **przeniesione do SZUMU**.

---

## 3. Skorygowane Wyniki Empiryczne (`POOLED` z korektą `VIF`)

### Horyzont `15m` (jedyny horyzont z wysoką mocą statystyczną na 27 dniach)
| Czynnik | Rank IC | Skoryg. `t-stat` | `Q5-Q1` (bps) | Tygodnie | Bear IC | Recov IC | Werdykt v1.1 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`cb_premium_z24h`** | **`+0.0684`** | **`+3.63`** | `+3.7` | **4/4** | `+0.0612` | **`+0.0857`** | **TIER 1** *(BTC `t=4.26`, ETH `3.22`, SOL `2.97` — jedyny pewny sygnał na 3 aktywach)* |
| **`cb_premium_level`** | **`+0.0669`** | **`+3.56`** | `+5.1` | **4/4** | `+0.0663` | **`+0.0727`** | **TIER 1** *(silnie skorelowany z `z24h` — wybierzemy jedną wersję)* |
| **`perp_basis_mean`** | **`-0.0471`** | **`-2.55`** | `+4.2` | **4/4** | `-0.0433` | `-0.0545` | **TIER 2** *(działa spójnie na 15m, ale nie przechodzi Bonferroniego `3.68`)* |
| `cvd_div_4h` | `+0.0317` | `+1.70` | `+4.5` | 4/4 | `+0.0527` | `-0.0078` | Warunkowy *(tylko reżim Bear)* |
| `bybit_buy_ratio_z` | `-0.0247` | `-1.31` | `+4.9` | 4/4 | `-0.0260` | `-0.0227` | **Zdegradowany z TIER 1** *(po korekcie VIF nieistotny)* |

### Horyzont `1h` i `4h` (uwaga: na `4h` tylko ~164 rozłączne okna — za mało pod ML!)
| Czynnik | Horyzont | Rank IC | `IC Non-Ovl` | Skoryg. `t-stat` | `Q5-Q1` (bps) | Bear IC | Recov IC | Werdykt v1.1 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **`cvd_div_4h`** | `1h` | `+0.0614` | `+0.0603` | `+1.64` | `+19.8` | `+0.0925` | `+0.0005` | **TIER 2 (BTC-only `t=2.67`)**, zależny od reżimu Bear |
| **`perp_basis_mean`** | `1h` | `-0.0522` | `-0.0421` | `-1.40` | `+16.1` | `-0.0588` | `-0.0391` | **Alt-specific (SOL/ETH)** |
| **`perp_basis_mean`** | `4h` | `-0.0937` | `-0.0580` | `-1.25` | `+60.3` | `-0.0982` | `-0.0852` | **Alt-specific (SOL `t=-2.11`; na BTC `t=-0.37`, non-ovl `+0.0622`)** |
| `retail_crowd_contrarian` | `4h` | `+0.0884` | `+0.0521` | `+1.16` | `+72.0` | `+0.1244` | `-0.0069` | **Eksploracyjny** *(nie osiąga `|t|>=2` na żadnym aktywie z osobna)* |
| `oi_price_overheat` *(monety)* | `4h` | `-0.0086` | `-0.0211` | `-0.11` | `+1.2` | — | — | **SZUM** *(efekt zniknął po usunięciu ceny z `oi_usd`)* |

---

## 4. Tabela C (Wersja Uczciwa): Walk-Forward Out-of-Sample (`BTC 1h`, 7d Rolling)

Zamiast globalnych kwantyli z całego zbioru i doboru znaku *ex post*, na każdej rozłącznej godzinie `t` (po 7 dniach burn-in) progi `Q20/Q80` oraz znak `IC` są wyznaczane **wyłącznie z poprzednich 168 godzin**:

| Czynnik (`BTC 1h` Walk-Forward OOS) | Transakcje | Win Rate | Brutto (bps) | **Maker (-2 bps)*** | **Taker (-8 bps)** | Zmiana vs In-Sample |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **`cvd_div_4h`** | 200 | **53.5%** | **`+2 379.0`** | **`+1 979.0`** | **`+779.0`** | Spadek z `+1 805` do `+779` Taker *(wciąż dodatni, ale uwaga na reżim Bear)* |
| **`cb_premium_level`** | 211 | 48.3% | `+1 531.6` | `+1 109.6` | **`-156.4`** | Potwierdza rolę filtra / Makera *(Taker ujemny)* |
| **`cb_premium_z24h`** | 180 | 51.7% | `+855.7` | `+495.7` | **`-584.3`** | Potwierdza rolę filtra / Makera *(Taker ujemny)* |
| **`bybit_buy_ratio_z`** | 189 | 47.6% | `+276.5` | **`-101.5`** | **`-1 235.5`** | **Załamanie OOS** *(wcześniej `+172` Taker było artefaktem in-sample!)* |
| **`smart_vs_retail_ls`** | 183 | 47.0% | `-270.4` | `-636.4` | `-1 734.4` | **SZUM** |

> [!WARNING]
> **\*Zastrzeżenie dotyczące symulacji Maker (`-2 bps`):** Zakładanie stałego kosztu Maker `-2 bps` na świecach `15m/1h` jest górnym ograniczeniem optymistycznym — pomija **adverse selection** (zlecenia limit częściej wypełniają się, gdy cena jedzie przeciwko Tobie) oraz prawdopodobieństwo niewypełnienia zlecenia przy szybkim wybiciu. Realna egzekucja wymaga badania mikrostruktury L2 na poziomie ticków.

---

## 5. Finalna Selekcja po Korekcie v1.1 i Wytyczne do Badania #02

* **Jedyny w pełni zweryfikowany TIER 1 na wszystkich 3 aktywach:**
  - `cb_premium_z24h` (ew. `cb_premium_level`) na `15m` — `t = +3.63` po korekcie `VIF`, spójny `4/4` tygodnie, działa w Bear i Recovery, istotny osobno na BTC (`4.26`), ETH (`3.22`) i SOL (`2.97`). Spread `+3.7` do `+5.1 bps` oznacza, że to **filtr kierunku / sygnał kontekstowy**, nie samodzielny bot Takerowy.
* **TIER 2 / Warunkowe (wymagają dalszej walidacji na większej próbie lub konfluencji):**
  - `perp_basis_mean` (`15m` globalnie `t = -2.55`; na `4h` wyłącznie jako cecha altowa dla `SOL`).
  - `cvd_div_4h` (na `BTC 1h` dodatni w Walk-Forward OOS `+779 bps` Taker, ale zależny od reżimu spadkowego).
* **Zdegradowane / Odrzucone:** `bybit_buy_ratio_z` (załamanie OOS), `oi_price_overheat` i `oi_chg_1h` (po przeliczeniu na OI w monetach czysty szum), `retail_crowd_contrarian` (brak istotności na pojedynczych aktywach).

### Kierunek dla Badania #02 (Event Studies — wysoka liczebność $N$):
Zgodnie z wnioskami z v1.1, zamiast szukać sygnałów na niskoliczebnym `4h`, w **Badaniu #02** przechodzimy na **zdarzenia punktowe o dużym $N$**:
1. **Ściany L2 (`ABSORBED`, `BROKEN`, `SPOOFED`, `FADED_AT_TOUCH`)** na OKX, Binance i Bybit.
2. **Kaskady likwidacji** i krótkoterminowy lead-lag z `cb_premium_z24h`.
3. **Audyt ~2 900 newsów** przy rygorystycznym zachowaniu:
   - wyłącznie czas odbioru (`first_seen_ts` / `local_ts`), nigdy `published_at`,
   - deduplikacja i odfiltrowanie wtórnych artykułów opisujących ruch po fakcie,
   - badanie newsów najpierw jako **filtr kontekstowy dla zdarzeń L2** oraz **filtr zmienności / kill-switch**, a dopiero potem jako post-news drift dla top 1–3% zdarzeń `HIGH IMPACT`.
