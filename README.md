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
| `trades` | `open/high/low/close`, `price_venue`, `closed`, `data_ok`, `vwap`, `volume`, `volume_usd`, `buy_usd`, `sell_usd`, `delta_usd`, **`cvd_usd` (Global CVD)**, `whale_buy_usd`/`whale_sell_usd` (≥ 100k USD), `leader`, per giełda `delta_usd_*`, `cvd_usd_*`, `delta_share_*`, `close_*`, `coverage_*`, `data_ok_*` |
| `liquidations` | `liq_long_usd`, `liq_short_usd`, `liq_usd`, `liq_net_usd` (shorty − longi), `liq_count`, `liq_max_usd`, per giełda long/short |
| `oi` | `oi_usd` (suma giełd), `oi_delta_usd` (bez sztucznych skoków), `oi_venues`, per giełda `oi_*`, `oi_usd_*` |
| `ticker` | `funding_rate` (średnia), per giełda `mark_px_*`, `index_px_*`, `premium_bps_*`, `funding_rate_*` |
| `news` | `news_count`, `news_high`, `news_bullish`, `news_bearish`, `news_direct` |

Konwencje: rozmiary w walucie bazowej (kontrakty OKX × ctVal), notional w USD, `delta = kupno taker − sprzedaż taker`,
CVD kumulowane od początku zakresu, `time` = otwarcie świecy (UTC).

Jakość danych: `coverage_<giełda>` to odsetek sekund (w oknie min. 1 min), w których giełda dostarczyła transakcję lub ticker
(tickery płyną co ~1 s także bez handlu). `data_ok_<giełda>` = pokrycie ≥ 80%, `data_ok` = wszystkie giełdy OK — zerowy wolumen przy
`data_ok = false` oznacza brak danych (awaria feedu/kolektora), a nie cichy rynek. `closed = false` oznacza świecę jeszcze niezapisaną do końca
(ostatnia świeca zakresu); analizy sygnałów powinny ją pomijać. Binance publikuje maks. 1 likwidację/s na symbol, więc jego likwidacje to dolna granica.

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

Testy: `./.venv/bin/python -m unittest discover -s tests -v`.

Kolejne etapy: `features.py` (ściany L2, mapowanie newsów, dywergencje CVD), `server.py` + `ui/` (dashboard `http://127.0.0.1:8080`).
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
│   ├── loader.py              # MarketDataLoader: ticki 3 giełd, świece, Global CVD, likwidacje, OI, funding, newsy
│   └── __main__.py            # CLI: python -m analyzer {coverage|bars|venues|news|cache}
├── tests/                     # Testy warstwy danych (unittest, syntetyczny dataset)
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
