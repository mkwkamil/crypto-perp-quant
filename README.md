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

Wszystkie analizy działają lokalnie na plikach z `data/` (Polars, lazy scan z przycinaniem partycji dat).
Zakresy czasu względne (`--start 6h`) liczone są od najnowszego zsynchronizowanego rekordu.

- **Pokrycie danych (ciągłe segmenty i luki kolektora):**
  ```bash
  ./.venv/bin/python -m analyzer coverage
  ```
- **Panel wielostrumieniowy na świecach (OHLCV + L2 + CVD + likwidacje + funding + newsy):**
  ```bash
  ./.venv/bin/python -m analyzer frame --inst BTC-USDT-SWAP --interval 5m --start 24h --out out/btc_5m.parquet
  ```
- **Event Study newsów (reakcja 5m/15m/1h/4h, t-test, test znaków, klasyfikacja reakcji):**
  ```bash
  ./.venv/bin/python -m analyzer news --anchor pub
  ./.venv/bin/python -m analyzer news --anchor seen --impact HIGH
  ```
  `pub` = czas publikacji RSS (reakcja rynku), `seen` = moment zapisu przez kolektor (realnie handlowalne wejście).
- **Ściany płynności L2 (absorpcja, przebicie, wycofanie, spoofing):**
  ```bash
  ./.venv/bin/python -m analyzer depth --inst BTC-USDT-SWAP --start 6h
  ```

Użycie z Pythona / notebooka:
```python
from analyzer import MarketDataLoader
from analyzer.news_impact import NewsImpactAnalyzer, EventStudyConfig
from analyzer.liquidity_depth import LiquidityDepthEngine

loader = MarketDataLoader()
tr = loader.resolve_range("24h")
frame = loader.market_frame("BTC-USDT-SWAP", "5m", tr)
study = NewsImpactAnalyzer(loader, EventStudyConfig(anchor="pub")).run(["BTC-USDT-SWAP"])
walls = LiquidityDepthEngine(loader).walls("BTC-USDT-SWAP", loader.resolve_range("6h"))
```

Dashboard WWW (`analyzer/dashboard/`, `http://127.0.0.1:8080`) jest w przygotowaniu.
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
│   ├── config.py              # Ścieżki, ctVal kontraktów, parsowanie czasu i interwałów
│   ├── loader.py              # Lazy scan Parquet, ewolucja schematu, świece, panel wielostrumieniowy
│   ├── news_impact.py         # Event Study newsów (drift vs pump & dump / sell the news)
│   ├── liquidity_depth.py     # Deep Graph Engine: heatmapa L2, profil głębokości, cykl życia ścian
│   ├── stats.py               # t-test i test znaków bez SciPy
│   └── __main__.py            # CLI: python -m analyzer {coverage|frame|news|depth}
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
