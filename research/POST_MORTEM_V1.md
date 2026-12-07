# Post-Mortem Etapu v1.0 — Mikrostruktura 1s–15m, Orderbook L2 i Newsy RSS

**Status:** ZAMKNIĘTY (udokumentowany wynik negatywny)  
**Okres badawczy:** `2026-11-09 12:06 UTC` → `2026-12-06 20:05 UTC` (`27.33` dnia, `0` luk)  
**Wolumen danych:** `70.67 GB` surowych plików Parquet (`704 676` plików, 20 strumieni z OKX, Binance, Bybit, Coinbase Spot oraz RSS/Fed/SEC)  
**Instrumenty:** `BTC`, `ETH`, `SOL`  
**Raporty źródłowe:**
- [01_factor_audit.md](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/01_factor_audit.md) (Rewizja v1.1)
- [02_event_studies.md](file:///Users/kamilporebski/PycharmProjects/OKX-agent/research/reports/02_event_studies.md) (Rewizja końcowa v1.0)

---

## 1. Streszczenie Wykonawcze (Dlaczego zamykamy v1.0)

Wersja `v1.0` miała zweryfikować hipotezę, czy własny, wysokoczęstotliwościowy kolektor danych multi-venue (tick-by-tick trades, orderbook L2 z OKX/Binance/Bybit, likwidacje, pozycjonowanie, Coinbase Spot oraz newsy RSS) pozwala zbudować zyskowną strategię na krótkich interwałach (`1s–15m`) przy detalicznych kosztach egzekucji OKX (`8–10 bps` Taker round-trip, `~2 bps` Maker round-trip).

**Odpowiedź po dwóch pełnych, rygorystycznych badaniach (Badanie #01 i #02) brzmi: NIE.**

1. **Bariera kosztów egzekucji:** Jedynym czynnikiem, który przetrwał wszystkie testy ekonometryczne (korekta VIF, stabilność 4/4 tygodni, istotność na każdym aktywie z osobna oraz brak przecieku), jest `cb_premium_z24h` na horyzoncie `15m` (`IC = +0.0684`, VIF-corrected `t = +3.63`). Jego rozstęp kwantylowy `Q5–Q1` wynosi jednak **`+3.7` do `+5.1 bps` brutto** (oraz `+4.45 bps` w konfluencji z wybitymi ścianami `BROKEN` L2). Jest to za mało na egzekucję Taker (`-8` do `-10 bps`), a przy pasywnym Maker (`-2 bps`) przewagę pochłania *adverse selection* i niepełne wypełnienie zleceń limit.
2. **Jeden reżim rynkowy (`Single-Regime Trap`):** Całe 27.33 dnia przypadło na głęboką, wielofalową bessę (`BTC -37.30%`, `ETH -31.49%`, `SOL -28.18%`, ponad `$7.8B` likwidacji). Każdy kierunkowy efekt widoczny na `1h–4h` (jak `cvd_div_4h` czy `SHORT_CASCADE` na BTC 4h) jest silnie uwikłany w trend spadkowy tego jednego miesiąca i nie ma mocy statystycznej do trenowania modeli ML (`~164` rozłączne okna 4h).
3. **Asymetria kosztu infrastruktury vs zwrotu:** Utrzymywanie `70.67 GB` miesięcznie (~`850 GB/rok`) surowych danych L2/tickowych pod mikrostrukturę nie generuje na detalicznym rachunku przewagi uzasadniającej złożoność operacyjną.

---

## 2. Katalog 4 Zidentyfikowanych Pułapek Ekonometrycznych (Wartość Naukowa v1.0)

Największym kapitałem wyniesionym z etapu `v1.0` jest wyłapanie i udokumentowanie 4 klasycznych błędów, które w standardowych backtestach wygenerowałyby fałszywy „Święty Graal” i realne straty na produkcji:

| # | Pułapka metodologiczna | Pozorny wynik (przed korektą) | Rzeczywisty wynik (po korekcie) | Mechanizm błędu |
| :-: | :--- | :--- | :--- | :--- |
| **1** | **Brak korekty VIF w `POOLED`** (`BTC/ETH/SOL` traktowane jak 3 niezależne szeregi) | `SHORT_CASCADE 1h`: `t = +2.40`, `4h`: `t = +2.85`; `perp_basis_mean 4h`: pozornie TIER 1 | `SHORT_CASCADE 1h`: **`t = +1.40`**, `4h`: **`t = +1.76`** (`|t| < 2.0` na wszystkich horyzontach!) | Korelacja intraday `BTC/ETH/SOL = 0.84–0.86` daje **`VIF ≈ 2.70`** i efektywną liczbę niezależnych aktywów **`M_eff ≈ 1.11`** — zwykłe poolowanie sztucznie zawyża t-stat o `~1.64×`. |
| **2** | **Artefakt Open Interest w USD** (`OI_USD = OI_coins × price`) | `oi_chg_1h` korelacja `-0.801` z ceną; `oi_price_overheat` pozornie w TIER 2 | Po przeliczeniu na monety bazowe (`oi_okx + oi_binance + oi_bybit`): **`IC = -0.0086` (`t = -0.11`)** — czysty szum | Mnożenie OI przez cenę wstrzykiwało do cechy zwykły zwrot ceny (mechaniczny efekt mean-reversion/momentum, nie pozycjonowania). |
| **3** | **Label Look-Ahead w ścianach L2 `ABSORBED`** (`break_window_s = 60s`) | `ABSORBED 1m`: **`+7.11 bps`**, WR **`80.4%`**, **`t = +25.46`** (na Binance BTC wręcz WR `89.9%`) | Czysty zwrot *post-confirmation* (`t = end_ts + 60s`): `post_5m = +1.07 bps` (`t=+1.52`), **`post_15m = -0.31 bps` (`t=-0.28`)**, `post_1h = -0.66 bps` | Detektor wymaga 60 s po zniknięciu ściany, by sprawdzić, czy cena nie przebiła jej o `2 bps`. Cały zysk (`+7.11 bps`) realizuje się *zanim* bot pozna etykietę. Pozostałe 95 tys. ścian (`SPOOFED`, `FADED_AT_TOUCH`, `MOVED`) ma zwrot `~0.0 bps`. |
| **4** | **Reverse Causality w newsach RSS** (recapy pisane po ruchu + `published_at`) | `All Unique`: `vol_ratio_15m = 1.10×`; `BitcoinMagazine`: **`1.45×`** | Po usunięciu `34.3%` recapów (`1 030 / 3 000`): `Fresh Clean` = **`0.86×`**, `BitcoinMagazine` = **`1.04×`**; jedynie **`FedReserve` = `1.48×`** (`N = 12`). Sentyment RSS: `t = -0.67..+0.15` | Portale krypto-RSS piszą artykuły *w reakcji* na ruch ceny ≥ 60 bps, a zmienność klastruje się w czasie. Jednocześnie `2.7%` newsów przychodzi >15 min po `published_at`. |

Dodatkowo w Badaniu #01 zdemaskowaliśmy **in-sample bias w doborze kwantyli i znaku IC** (`bybit_buy_ratio_z` rozpadł się w Walk-Forward OOS do `-1 235.5 bps` Taker).

---

## 3. Formalne Uzasadnienie Przejścia do Architektury `v2.0`

Zamiast walczyć z firmami HFT o `3–5 bps` na 15-minutowych świecach w warunkach detalicznych prowizji i 27-dniowego okna, projekt przechodzi do architektury **`v2.0`** opartej na trzech filarach:

1. **Horyzonty `4h / 1d` (Marginalny wpływ prowizji):**
   - Na interwałach `4h` i `1d` typowe ruchy kierunkowe i rotacyjne wynoszą **`150–600 bps`**, dzięki czemu detaliczna prowizja Taker (`8–10 bps` RT) spada z >100% oczekiwanego zysku (jak na `15m`) do **~2–5% oczekiwanego ruchu**. Eliminuje to konieczność budowy złożonego silnika pasywnego Market-Makingu i problem *adverse selection*.
2. **Wieloletni zbiór wieloreżimowy (`2022–2026`, `4–5` lat):**
   - Zamiast `27.33` dnia w jednym reżimie bessy, `v2.0` będzie bazować na lekkich, historycznych danych OHLCV + Funding Rate + Open Interest (w monetach) + Basis z lat **`2022–2026`**, obejmujących pełne cykle rynkowe: **bessę (2022), konsolidację (2023), hossę (2024–2025) oraz korekty (2025–2026)**.
   - Zapewnia to realną moc statystyczną (`> 8 000` niezależnych świec `4h` i `> 1 400` świec `1d` na aktywo) do uczciwej walidacji Walk-Forward OOS i ewentualnych prostych modeli wieloczynnikowych.
3. **Szerszy koszyk płynnych perpetual futures na OKX (Cross-Sectional Alpha):**
   - Rozszerzenie uniwersum z 3 silnie skorelowanych aktywów (`BTC/ETH/SOL`, `M_eff ≈ 1.11`) do koszyka **`20–40` najpłynniejszych perpów OKX** otwiera dostęp do strategii **cross-sectional / market-neutral** (carry/funding, momentum, relative value, rotacja zmienności), w których ryzyko ogólnego kierunku rynku (beta BTC) jest zhedgowane, a liczba niezależnych zakładów rośnie wielokrotnie.

---

## 4. Zasady Archiwizacji `v1.0`
- Cały dorobek badawczy `v1.0` (kolektor, silnik `analyzer/`, Badanie #01 v1.1, Badanie #02 v1.0 oraz niniejszy `POST_MORTEM_V1.md`) zostaje zamrożony na osobnym branchu `archive/v1-microstructure` oraz tagu `v1.0.0`.
- Gałąź `main` zostanie następnie oczyszczona pod lekką, wieloletnią architekturę `v2.0`.
