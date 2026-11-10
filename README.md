# OKX Quantitative Intelligence & Trading System

Nowoczesny, modułowy system analityczno-tradingowy dla giełdy **OKX V5** (zarówno rynków Globalnych, jak i Europejskich w standardzie MiCA na `https://eea.okx.com`), zbudowany w architekturze **Monorepo**.

System opiera się na **odejściu od stratnego mikro-scalpingu** (gdzie częste transakcje są pożerane przez prowizje giełdowe i poślizgi) na rzecz **jakościowych, wysokoprawdopodobnych setupów** o korzystnym stosunku zysku do ryzyka (R:R), łączących mikrostrukturę arkusza L2 z napływem kapitału, likwidacjami oraz sentymentem newsów makro/krypto.

---

## Trzy Filary Architektury

Projekt został podzielony na trzy niezależne, wyspecjalizowane moduły:

```mermaid
flowchart LR
    subgraph Filar_1["1. COLLECTOR (Chmura 24/7)"]
        VPS["Hetzner VPS"] --> OKX_WS["OKX WebSocket (L2 400 + Trades + OI + Mark/Index + Likwidacje)"]
        VPS --> REST["OKX REST (books-full 5000, Rubik, ogłoszenia)"]
        VPS --> RSS["10 źródeł newsów RSS/Atom"]
        VPS --> XV["Binance + Bybit (transakcje, OI, funding, likwidacje)"]
        XV --> PARQUET
        VPS -.->|alarmy + raport dzienny| TG["Telegram"]
        OKX_WS --> PARQUET["Partycje Apache Parquet (zstd)"]
        REST --> PARQUET
        RSS --> PARQUET
        PARQUET -->|co godzinę, zakończone dni, MD5| GDRIVE["Google Drive (okx-collector-data)"]
    end

    subgraph Filar_2["2. ANALYZER (Lokalny Mac)"]
        SYNC["./sync_data.sh"] -.->|Rsync / Parquet| PARQUET
        SYNC --> POLARS["Szybki Silnik Polars & Arrow"]
        POLARS --> RESEARCH["Badanie Zależności i Wzorców"]
        POLARS --> DASHBOARD["Interaktywny Dashboard Web GUI"]
    end

    subgraph Filar_3["3. TRADER (Egzekucja)"]
        RESEARCH --> SIGNALS["Wysokoprawdopodobne Sygnały (Confluence)"]
        SIGNALS --> EXEC["Egzekucja Maker (Post-Only) OKX API"]
        EXEC --> RISK["Zarządzanie Ryzykiem & RiskGuard"]
    end
```

---

### I. Collector (Zdalna Chmura / VPS 24/7)
Dedykowany mikroserwis działający w odizolowanym katalogu [`collector/`](collector/).
- **Zadanie:** Nieprzerwane gromadzenie danych rynkowych (top-50 L2 co ~100 ms, pełne 400 poziomów co 5 s, 5000 poziomów co 60 s, transakcje, funding, likwidacje, open interest, mark/index price, statystyki Rubik, newsy i ogłoszenia OKX, a do tego transakcje, funding, OI i likwidacje z Binance i Bybit) do partycji Apache Parquet z kompresją zstd. Ok. 2,3–2,4 GB/dzień.
- **Alerty:** Telegram (awarie, brak danych, backup, przypomnienie o logowaniu Google, raport dzienny), konfiguracja: `./setup_alerts.sh`.
- **Kopie danych:** zakończone dni (UTC) trafiają co godzinę automatycznie na Google Drive (weryfikacja MD5); na Maca dane pobiera `./sync_data.sh`. Serwer usuwa stare dni dopiero wtedy, gdy brakuje miejsca i dzień jest już na Macu lub w chmurze.
- **Odizolowanie:** Zero zależności od dashboardu, wykresów czy algorytmów egzekucyjnych.
- **Zarządzanie:** Dynamiczny hot-reload śledzonych par bez restartu procesu (`./manage_pairs.sh {list|add|remove}`).
- *Szczegółowa dokumentacja i instrukcja wdrożenia:* zobacz [**`collector/README.md`**](collector/README.md).

---

### II. Analyzer & Research (Lokalny Mac / Data Science)
Środowisko analityczne wykorzystujące pełną moc procesorów Apple Silicon i biblioteki `Polars`.
- **Lokalna analiza milionów rekordów:** Zamiast obciążać słaby serwer VPS ciężkimi zapytaniami, zsynchronizowane pliki Parquet są przetwarzane lokalnie z prędkością wielu gigabajtów na sekundę.
- **Korelacja z newsami i sentymentem:** Badanie wpływu nagłówków rynkowych (FOMC, CPI, ETF, regulacje, hacki) na nagłe skoki wolumenu i wyczerpanie płynności.
- **Wykrywanie absorpcji i anomalii L2:** Analiza wskaźników mikrostruktury:
  - *Order Flow Imbalance (OFI)* oraz *Cumulative Volume Delta (CVD)*
  - *Microprice* i odchylenia od ceny środkowej (Mid Price)
  - Notional transakcji wielorybów (próg kwotowy w USD z uwzględnieniem mnożnika kontraktów)
  - Śledzenie wyczerpania knotów świec (*wick exhaustion*) oraz asymetrii arkusza
- **Wizualizacja:** Webowy dashboard analityczny na żywo i przeglądarka sesji historycznych.

---

### III. Trader & Execution (Egzekucja i Zarządzanie Pozycją)
Moduł odpowiedzialny za precyzyjne wyznaczanie wejść i wyjść oraz egzekucję na giełdzie OKX.
- **Odejście od overtradingu:** Eliminacja częstych, wąskich zasileń kapitału na rzecz rzadszych, ale znacznie pewniejszych transakcji z solidnym fundamentem (confluence wskaźników).
- **Egzekucja Maker (Post-Only):** Minimalizacja kosztów transakcyjnych (BPS) poprzez wystawianie zleceń pasywnych z dynamicznym dostosowywaniem do kolejki arkusza (Order Pegging).
- **Rygorystyczny RiskGuard:** Zabezpieczenie przed nagłymi rozszerzeniami spreadu, poślizgiem cenowym oraz automatyczny Kill-Switch chroniący kapitał dzienny.

---

## Szybki Start (Workflow Pracy na Macu)

### 1. Pobranie najnowszych danych z serwera w chmurze
W katalogu głównym projektu na Macu uruchom przygotowany skrypt:
```bash
# Za pierwszym razem podaj IP serwera (zostanie zapamiętany w .collector_host):
./sync_data.sh TWÓJ_IP_SERWERA

# Kolejne synchronizacje wykonujesz już jednym poleceniem:
./sync_data.sh
```
Skrypt zaktualizuje lokalną bazę Parquet w folderze `data/` (pomijając dni pobrane wcześniej) i wyświetli status kolektora oraz backupu w Google Drive.

Backup do Google Drive: jednorazowo `./setup_cloud_backup.sh` (aplikacja OAuth w trybie testowym wymaga ponownego logowania co 7 dni, tą samą komendą). Odtworzenie danych z pobranego folderu Drive: `./restore_from_drive.sh <folder>`. Szczegóły w [`collector/README.md`](collector/README.md).

---

### 2. Moduł badawczy `analyzer/` (CLI)

Etap 1 (gotowy): zunifikowana warstwa danych OKX + Binance + Bybit w Polars. Wszystko działa lokalnie na `data/`;
zakresy względne (`--start 6h`) liczone są od najnowszego zsynchronizowanego rekordu, nie od zegara.

**Model rynku:** `BTC` (= `BTC-USDT-SWAP`) łączy trzy nogi: OKX `BTC-USDT-SWAP`, Binance `BTCUSDT`, Bybit `BTCUSDT`
(dla PEPE/SHIB/BONK… symbol `1000XUSDT`). Spot `BTC-USDC` to tylko OKX. Ceny OHLC pochodzą z OKX (gdy OKX nie miał transakcji w świecy — z Binance/Bybit, źródło w `price_venue`), przepływ z wszystkich giełd.

**Jedna ramka na świecę** (`loader.bars`, interwał dowolny ≥ 1 s: 1m / 5m / 15m / 1h …), kolumny z sufiksem `_okx` / `_binance` / `_bybit` są per giełda, bez sufiksu globalne:

| Sekcja | Kolumny |
| --- | --- |
| `trades` | `open/high/low/close`, `price_venue`, `closed`, `data_ok`, `vwap`, `volume`, `volume_usd`, `buy_usd`, `sell_usd`, `delta_usd`, **`cvd_usd` (Global CVD)**, `whale_buy_usd`/`whale_sell_usd`, `leader`, per giełda `delta_usd_*`, `cvd_usd_*`, `delta_share_*`, `close_*`, `coverage_*`, `data_ok_*` |
| `liquidations` | `liq_long_usd`, `liq_short_usd`, `liq_usd`, `liq_net_usd` (shorty − longi), `liq_count`, `liq_max_usd`, per giełda long/short |
| `oi` | `oi_usd` (suma giełd), `oi_delta_usd` (bez sztucznych skoków), `oi_venues`, per giełda `oi_*`, `oi_usd_*` |
| `ticker` | `funding_rate` (średnia), `funding_rate_oiw` (ważona OI giełd raportujących oba), per giełda `mark_px_*`, `index_px_*`, `premium_bps_*`, `funding_rate_*` |
| `news` | `news_count`, `news_high`, `news_bullish`, `news_bearish`, `news_direct` |

Konwencje: rozmiary w walucie bazowej (kontrakty OKX × ctVal), notional w USD, `delta = kupno taker − sprzedaż taker`,
CVD kumulowane od początku zakresu, `time` = otwarcie świecy (UTC).

Jakość danych: `coverage_<giełda>` to odsetek sekund (w oknie min. 1 min), w których giełda dostarczyła transakcję lub ticker
(tickery płyną co ~1 s także bez handlu). `data_ok_<giełda>` = pokrycie ≥ 80%, `data_ok` = wszystkie giełdy OK — zerowy wolumen przy
`data_ok = false` oznacza brak danych (awaria feedu/kolektora), a nie cichy rynek. `closed = false` oznacza świecę jeszcze niezapisaną do końca
(ostatnia świeca zakresu); analizy sygnałów powinny ją pomijać. Binance publikuje maks. 1 likwidację/s na symbol, więc jego likwidacje to dolna granica.
Wieloryb = jeden print takera ≥ 100k USD; fille tego samego zlecenia (ta sama giełda, symbol, ms, strona, cena) są sumowane,
dzięki czemu per-fill Bybit jest porównywalny z aggTrade Binance i transakcjami OKX.

**Wydajność:** przy pierwszym użyciu każdy dzień jest jednorazowo agregowany do sekundowych świec bazowych w `.cache/analyzer/`
(~10 MB/dobę, ~2 s/dobę). Jeden plik na dzień zamiast ~1400; cache przebudowuje się sam po `./sync_data.sh`. Wynik jest identyczny jak z surowych danych
(zweryfikowane co do ceny zamknięcia i 10⁻⁷ USD delty). Pełny panel BTC (82 kolumny, wszystkie giełdy) za całą dobę: ~90 ms.

```bash
./.venv/bin/python -m analyzer coverage                                   # inwentarz strumieni i luki kolektora
./.venv/bin/python -m analyzer venues --inst BTC --start 24h              # kto prowadzi: udział wolumenu, delta, likwidacje, OI, funding per giełda
./.venv/bin/python -m analyzer bars --inst ETH --interval 15m --start 6h  # panel świec (--sections, --venues, --columns, --out plik.parquet|csv)
./.venv/bin/python -m analyzer news --asset SOL --impact HIGH --live-only # newsy (bez historii feedów)
./.venv/bin/python -m analyzer cache warm                                 # opcjonalnie: zbuduj cache wszystkich dni z góry
```

Python / notebook:
```python
from analyzer import MarketDataLoader

loader = MarketDataLoader()
tr = loader.resolve_range("24h", interval="5m")
bars = loader.bars("BTC", "5m", tr)                      # pełny panel
cvd = loader.trade_bars("BTC", "1m", tr)                  # tylko OHLCV + delta / Global CVD
liq = loader.liquidations("SOL", tr).collect()            # pojedyncze likwidacje (venue, side long/short, notional)
ticks = loader.trades("BTC", loader.resolve_range("10m")).collect()  # surowe printy 3 giełd
```

#### Etap 2: wskaźniki instytucjonalne (`analyzer/features.py`)

**Ściany płynności L2** (`FeatureEngine.walls`, księga OKX): poziom ≥ 1.5M USD (`WallConfig.min_usd`) śledzony łącznie w `depth`
(400 poziomów co 5 s, blisko ceny) i `book_full` (5000 poziomów co 60 s, ±1% dla BTC). Ściana żyje, dopóki każdy snapshot
widzący jej cenę pokazuje ≥ 50% progu; kończy ją pierwszy snapshot, w którym jej brak. Wykonania to transakcje OKX dokładnie po cenie ściany
ze stroną takera uderzającą w ścianę. Los (`status`):

| Status | Znaczenie |
| --- | --- |
| `ABSORBED` | ≥ 25% wartości zrealizowane po cenie ściany, cena nie przebiła poziomu (potencjalny pivot/odbicie) |
| `BROKEN` | ≥ 25% zrealizowane i cena przeszła ≥ 2 bps przez poziom w ciągu 60 s (przebicie z impetem) |
| `FADED_AT_TOUCH` | cena dotknęła ściany, a ta zniknęła prawie bez realizacji |
| `SPOOFED` | ściana wycofana, gdy cena zbliżyła się na ≤ 5 bps (pułapka na retail) |
| `MOVED` | wycofana daleko od ceny, ale podobna ściana (rozmiar ×0.5–2) pojawiła się po tej samej stronie w odległości ≤ 10 bps (przestawienie; `moved_to`, `track_id`) |
| `CANCELLED` | wycofana daleko od ceny bez następcy (brak sygnału) |
| `ACTIVE` / `OUT_OF_VIEW` | stoi do końca danych / cena odjechała poza zasięg snapshotów |

Kolumny m.in.: `px`, `role` (support/resistance), `start_ts`/`last_seen_ts`/`end_ts`, `end_uncertainty_s`, `duration_s`, `peak_usd`, `sources`,
`min_distance_bps`, `executed_usd`, `fill_ratio` (> 1 = iceberg odnawiany), `reaction_1m_bps`/`reaction_5m_bps` (ruch po zniknięciu ściany,
dodatni = w kierunku obrony), `moved_to`, `track_id` (pierwsza ściana łańcucha przestawień).

Moment zdjęcia ściany jest znany tylko z dokładnością do odstępu snapshotów (`end_uncertainty_s`: ~5 s dla `depth`, do 60 s dla ścian widocznych
tylko w `book_full`). Wykonania liczone są do `end_ts`, a zbliżenie ceny (dotyk, `SPOOFED`) tylko do `last_seen_ts` + 5 s, więc cena, która
przyszła już po niewidocznym zdjęciu ściany, nie jest brana za reakcję na nią. Domyślnie (`resolve_after_range`) księga jest czytana 5 min po końcu
zakresu, żeby ściany stojące na końcu dostały prawdziwy los; `WallConfig(resolve_after_range=False)` daje stan „na koniec zakresu” (widok live).

**Mapowanie newsów** (`news_events`): newsy HIGH/MEDIUM + BULLISH/BEARISH (konfigurowalne `NewsConfig`) przypięte do świecy publikacji
(`bar_time`, kotwica `ts_pub`, opcjonalnie `seen`), z `drift_<h>_bps` / `aligned_<h>_bps` (w kierunku sentymentu) dla 5m/15m/1h/4h,
Global CVD po newsie (`cvd_<h>_usd`), `volume_ratio_15m` (wolumen 15 min po newsie / średnie 15 min z godziny przed), `reaction` (`WITH_SENTIMENT` / `AGAINST_SENTIMENT` / `FLAT` < 10 bps)
i `data_ok` (czy CVD obejmuje wszystkie giełdy). Newsy z historii feedów (backfill) są domyślnie pomijane.

**Dywergencje CVD** (`cvd_divergences`): pivoty potwierdzone `pivot_bars` świecami z każdej strony; `BEARISH` = cena Higher High,
Global CVD niższy szczyt (brak popytu); `BULLISH` = cena Lower Low, CVD wyższy dołek. Para szczytów liczy się tylko, gdy cena między nimi
cofnęła się o ≥ 1 ATR (`swing_atr`, true range z 14 świec — powolny dryf to nie dwa szczyty), a różnica CVD to ≥ 1% wolumenu między nimi
(`cvd_change_share`). Tylko świece `closed & data_ok`, `confirm_time` to najwcześniejszy moment, w którym sygnał był znany (bez look-ahead),
plus `venues_diverging` i zwroty `fwd_3/fwd_12` po potwierdzeniu.

```bash
./.venv/bin/python -m analyzer walls --inst BTC --start 6h                # ściany ≥ 1.5M i ich los (--min-usd, --all, --out)
./.venv/bin/python -m analyzer events --inst BTC --interval 5m           # newsy → świece, drift, CVD, reakcja (--anchor seen, --all-sentiments)
./.venv/bin/python -m analyzer divergences --inst ETH --interval 1m --start all
```

```python
from analyzer.features import FeatureEngine
fe = FeatureEngine(loader)
walls = fe.walls("BTC", loader.resolve_range("12h"))
events = fe.news_events("BTC", loader.resolve_range("all"), "5m")
div = fe.cvd_divergences("BTC", "5m", loader.resolve_range("all", interval="5m"))
```

Czasy (ciepły cache): ściany BTC 3h/12h/doba ~0.08/0.2/0.3 s, newsy ~30 ms, dywergencje 1m za dobę ~40 ms. Księgi L2 są
cache'owane jako poziomy ≥ 250k USD (`depth_levels`, `book_full_levels`) i zakresy widoczności snapshotów (`*_views`).

Testy: `./.venv/bin/python -m unittest discover -s tests -v`.

Kolejne etapy: `server.py` + `ui/` (dashboard `http://127.0.0.1:8080`).
Kod poprzedniego bota scalpującego (backtest, optymalizacja, paper trading, stary dashboard) znajduje się w `legacy_archive/`.

---

## Struktura Katalogów Monorepo

```text
OKX-agent/
├── collector/                 <-- [FILAR 1] NIEZALEŻNY PAKIET DLA VPS 24/7
│   ├── collector_service.py   # Asynchroniczny silnik zbierania (OKX WS + RSS)
│   ├── manage_pairs.py        # Narzędzie CLI do zarządzania trackerami
│   ├── manage_pairs.sh        # Skrót: ./manage_pairs.sh {list|add|remove|status}
│   ├── deploy_server.sh       # Automatyczny instalator na Ubuntu
│   ├── okx-collector.service  # Usługa systemd (autostart)
│   ├── okx-collector.logrotate# Rotacja logów
│   ├── cloud_backup.sh        # Backup zakończonych dni na Google Drive (rclone, MD5)
│   ├── okx-cloud-backup.*     # Usługa + timer systemd backupu (co godzinę)
│   ├── requirements.txt       # Minimalne zależności (websockets, polars, pyarrow)
│   ├── Dockerfile / Compose   # Opcjonalna konteneryzacja
│   ├── README.md              # Pełna dokumentacja modułu kolektora
│   └── src/                   # Moduły zapisu i arkusza dla serwera
│
├── analyzer/                  <-- [FILAR 2] BADANIA ILOŚCIOWE (lokalny Mac)
│   ├── config.py              # Giełdy, model rynku (nogi OKX/Binance/Bybit), ctVal, strumienie, czas
│   ├── catalog.py             # Indeks plików, przycinanie po czasie flusha, unia schematów
│   ├── cache.py               # Sekundowe agregaty bazowe per dzień (.cache/analyzer)
│   ├── loader.py              # MarketDataLoader: ticki 3 giełd, świece, Global CVD, likwidacje, OI, funding, newsy, L2
│   ├── features.py            # Ściany L2 i ich los, newsy → świece, dywergencje Global CVD
│   └── __main__.py            # CLI: python -m analyzer {coverage|bars|venues|news|walls|events|divergences|cache}
├── tests/                     # Testy warstwy danych i wskaźników (unittest, syntetyczne datasety)
│
├── legacy_archive/            # Zarchiwizowany kod starego bota HFT/scalp (nieużywany)
├── sync_data.sh               # Most danych: zaciąga pliki Parquet z VPS na Maca
├── setup_cloud_backup.sh      # Logowanie serwera do Google Drive (tunel SSH, co 7 dni)
├── setup_alerts.sh            # Jednorazowa konfiguracja alertów Telegram na serwerze
├── restore_from_drive.sh      # Odtworzenie data/ z archiwów pobranych z Google Drive
├── data/                      # Zsynchronizowana lokalna baza Parquet (partycje Hive)
├── .env                       # Klucze API OKX (Demo / Real)
└── .gitignore                 # Zabezpieczenie przed commitowaniem danych Parquet
```

---

## Konfiguracja Środowiska Lokalnego (Mac)

1. **Wymagania:** Python 3.11+, system macOS.
2. **Instalacja zależności badawczych:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```
3. **Plik konfiguracyjny `.env`:**
   Dla operacji odpytujących konto OKX Demo lub Real, uzupełnij:
   ```env
   OKX_API_KEY=twoj_klucz
   OKX_API_SECRET=twoj_sekret
   OKX_API_PASSPHRASE=twoje_haslo
   OKX_IS_DEMO=1
   ```
