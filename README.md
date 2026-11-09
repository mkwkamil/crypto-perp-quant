# OKX Quantitative Intelligence & Trading System

Nowoczesny, modułowy system analityczno-tradingowy dla giełdy **OKX V5** (zarówno rynków Globalnych, jak i Europejskich w standardzie MiCA na `https://eea.okx.com`), zbudowany w architekturze **Monorepo**.

System opiera się na **odejściu od stratnego mikro-scalpingu** (gdzie częste transakcje są pożerane przez prowizje giełdowe i poślizgi) na rzecz **jakościowych, wysokoprawdopodobnych setupów** o korzystnym stosunku zysku do ryzyka (R:R), łączących mikrostrukturę arkusza L2 z napływem kapitału, likwidacjami oraz sentymentem newsów makro/krypto.

---

## Trzy Filary Architektury

Projekt został podzielony na trzy niezależne, wyspecjalizowane moduły:

```mermaid
flowchart LR
    subgraph Filar_1["1. COLLECTOR (Chmura 24/7)"]
        VPS["Hetzner VPS"] --> OKX_WS["OKX WebSocket (L2 + Trades + Swaps)"]
        VPS --> RSS["Crypto RSS (CoinDesk / Cointelegraph)"]
        OKX_WS --> PARQUET["Partycje Apache Parquet (zstd)"]
        RSS --> PARQUET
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
- **Zadanie:** Nieprzerwane, stabilne gromadzenie danych rynkowych (OrderBook Top 50, transakcje, stawki funding rate, likwidacje oraz nagłówki newsów) bezpośrednio do partycji Apache Parquet z kompresją zstd.
- **Odizolowanie:** Zero zależności od dashboardu, wykresów czy algorytmów egzekucyjnych – minimalne zużycie RAM (~120 MB) i ochrona przed zapełnieniem dysku (wbudowany Disk Guard).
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
Skrypt zaktualizuje lokalną bazę Parquet w folderze `data/` i wyświetli status telemetryczny zdalnego kolektora.

---

### 2. Uruchomienie lokalnego Dashboardu analitycznego
```bash
./.venv/bin/python dashboard.py
```
Otwórz w przeglądarce: **`http://127.0.0.1:8080`**

Z poziomu interfejsu graficznego możesz:
- Przeglądać wykresy świecowe, głębokość arkusza L2 i skumulowane delty wolumenu (CVD).
- Filtrować zebrane newsy makro, sentyment i ich korelację ze skokami cenowymi.
- Symulować wyniki strategii oraz weryfikować opłaty giełdowe w bps.
- Eksportować raport analityczny do pojedynczego, samodzielnego pliku HTML:
  ```bash
  ./.venv/bin/python dashboard.py --export-only
  ```

---

### 3. Moduły Badawcze i Symulacje (CLI)

- **Odkrywanie Wzorców Mikrostruktury i korelacji:**
  ```bash
  ./.venv/bin/python research_patterns.py
  ```
- **Szybka statystyka zagregowanych świec i delty wolumenu:**
  ```bash
  ./.venv/bin/python analyze.py --bar-ms 5000 --rows 30
  ```
- **Backtesting strategii Maker z uwzględnieniem opłat i poślizgów:**
  ```bash
  ./.venv/bin/python backtest.py --mode MAKER --tp-bps 20.0 --sl-bps 15.0
  ```
- **Optymalizacja parametrów wejścia pod kątem maksymalizacji stopy zwrotu:**
  ```bash
  ./.venv/bin/python optimize.py --top-n 5
  ```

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
│   ├── requirements.txt       # Minimalne zależności (websockets, polars, pyarrow)
│   ├── Dockerfile / Compose   # Opcjonalna konteneryzacja
│   ├── README.md              # Pełna dokumentacja modułu kolektora
│   └── src/                   # Moduły zapisu i arkusza dla serwera
│
├── src/                       # [FILAR 2 & 3] LOGIKA ANALITYCZNA I TRADINGOWA
│   ├── dashboard_server.py    # Serwer HTTP & WebSocket panelu analitycznego
│   ├── dashboard_ui.html      # Nowoczesny interfejs analityczny WWW
│   ├── research.py            # Analiza zależności, kwantyle, synchronizacja danych
│   ├── strategy.py            # Definicje algorytmów i filtrów wejścia
│   ├── live_paper.py          # Silnik symulacji kolejki zleceń FIFO
│   └── execution_okx.py       # Klient API OKX V5 (podpisywanie HMAC-SHA256, routing)
│
├── sync_data.sh               # Most danych: zaciąga pliki Parquet z VPS na Maca
├── dashboard.py               # Starter lokalnego panelu graficznego
├── backtest.py                # Silnik badań historycznych
├── optimize.py                # Przeszukiwanie przestrzeni parametrów
├── research_patterns.py       # Statystyka i korelacja cech rynkowych
├── analyze.py                 # Szybka agregacja świec i CVD offline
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
