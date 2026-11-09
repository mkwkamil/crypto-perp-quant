# OKX HFT Quantitative Trading & Market Data System

Instytucjonalny system zbierania danych mikrostruktury L2, analizy przepływu zleceń (Order Flow / OFI / CVD), testowania strategii wysokiej częstotliwości (HFT) oraz autonomicznej egzekucji Maker (Post-Only) na giełdzie **OKX V5** (zarówno dla rynków Globalnych jak i Europejskich w standardzie MiCA na `https://eea.okx.com`).

---

## Spis Treści
1. [Szybki Start (Dla Użytkownika)](#1-szybki-start-dla-użytkownika)
2. [Główne Scenariusze Pracy](#2-główne-scenariusze-pracy)
   - [A. Dashboard Webowy (GUI)](#a-dashboard-webowy-gui)
   - [B. Autonomiczny Bot Live (OKX Demo)](#b-autonomiczny-bot-live-okx-demo)
   - [C. Sam Kolektor Danych L2 w Tle](#c-sam-kolektor-danych-l2-w-tle)
   - [D. Pełna Usługa 24/7 (Cloud Runner / Docker)](#d-pełna-usługa-247-cloud-runner--docker)
3. [Optymalizacja i Backtesting (Badania Mikrostruktury)](#3-optymalizacja-i-backtesting-badania-mikrostruktury)
4. [Diagnostyka, Bezpieczniki i Testy API](#4-diagnostyka-bezpieczniki-i-testy-api)
5. [Struktura Projektu i Gdzie Szukać Danych](#5-struktura-projektu-i-gdzie-szukać-danych)
6. [Ściągawka z Poleceń CLI](#6-ściągawka-z-poleceń-cli)

---

## 1. Szybki Start (Dla Użytkownika)

Jeżeli chcesz po prostu uruchomić cały system i sterować wszystkim przez przeglądarkę:

```bash
# 1. Uruchomienie interaktywnego panelu Web UI
./.venv/bin/python dashboard.py
```
Otwórz w przeglądarce: **`http://127.0.0.1:8080`**

Z poziomu interfejsu graficznego możesz:
- Przeglądać wykres świecowy na żywo i archiwalne sesje L2 z bazy Parquet.
- Śledzić wskaźniki w czasie rzeczywistym: Microprice, Imbalance L2 (Top10 / 50 EMA), Trend 300s, CVD 60s, OFI, Z-Score.
- Uruchamiać i zatrzymywać zbieranie danych oraz Bota Live jednym kliknięciem.
- Zmieniać parametry strategii (Take Profit, Stop Loss, Próg Imbalance) i klikać **"Zapisz do Bota"** (bot przeładowuje parametry w locie bez restartu).
- W zakładce **5. Zarządzanie Botami & API** podglądać portfel OKX Demo ($456k+), saldo aktywów oraz pełen dziennik wysłanych zleceń na giełdę.

---

## 2. Główne Scenariusze Pracy

### A. Dashboard Webowy (GUI)
Uruchamia asynchroniczny serwer HTTP i WebSocket serwujący pełny panel analityczny.

```bash
# Standardowe uruchomienie na porcie 8080
./.venv/bin/python dashboard.py

# Uruchomienie na innym porcie lub adresie
./.venv/bin/python dashboard.py --port 9000 --host 0.0.0.0

# Wygenerowanie pojedynczego, w 100% niezależnego pliku HTML ze snapshotem danych
./.venv/bin/python dashboard.py --export-only
```

---

### B. Autonomiczny Bot Live (OKX Demo)
Uruchamia pętlę na żywo: subskrybuje feed WebSocket, w czasie rzeczywistym oblicza sygnały mikrostruktury i wysyła zlecenia Maker (Post-Only) na OKX Demo, zarządza kolejką (Order Pegging/Amend), realizuje Take Profit / Stop Loss oraz zamyka pozycje czasowe.

```bash
# 1. Rekomendowane uruchomienie w trybie DEMO (Spot BTC-USDC z automatycznym routingiem)
./.venv/bin/python execute_bot.py --mode DEMO --instrument BTC-USDC --contracts 1

# 2. Uruchomienie na instrumentach SWAP (Global) lub z niestandardowym limitem straty
./.venv/bin/python execute_bot.py --mode DEMO --instrument BTC-USDT-SWAP --max-daily-loss-usd 100.0

# 3. Uruchomienie w trybie DRY_RUN (pełne podpisywanie kryptograficzne pakietów, ale bez wysyłania do sieci)
./.venv/bin/python execute_bot.py --mode DRY_RUN --instrument BTC-USDT-SWAP
```

*Uwaga:* Przed uruchomieniem bot sprawdza plik blokady `.collector.lock` – jeśli kolektor już działa, system zapobiegnie duplikacji procesów.

---

### C. Sam Kolektor Danych L2 w Tle
Gdy zależy Ci wyłącznie na gromadzeniu danych rynkowych do badań (Orderbook Top 50, Trades, Funding Rate, Likwidacje, Sygnały):

```bash
# Domyślny kolektor BTC-USDT-SWAP z zapisem do Parquet co 60 sekund
./.venv/bin/python main.py

# Kolektor z częstszym zrzutem na dysk (np. co 15 sekund) i zdefiniowaną głębokością
./.venv/bin/python main.py --instrument BTC-USDT-SWAP --depth 50 --flush-interval 15.0

# Kolektor zbierający dane dla pary Spot BTC-USDC
./.venv/bin/python main.py --instrument BTC-USDC --flush-interval 15.0
```

---

### D. Pełna Usługa 24/7 (Cloud Runner / Docker)
Uruchamia jednocześnie kolektor danych oraz dashboard w jednym procesie nadrzędnym z automatycznym wznawianiem po awarii sieci:

```bash
# Uruchomienie lokalnego nadzorcy 24/7
./.venv/bin/python cloud_runner.py --instrument BTC-USDT-SWAP --port 8080

# Uruchomienie w kontenerze Docker (w tle)
docker compose up -d --build

# Podgląd logów kontenera
docker compose logs -f
```

---

## 3. Optymalizacja i Backtesting (Badania Mikrostruktury)

Wszystkie skrypty badawcze bazują na zebranych plikach Parquet w katalogu `./data/`.

### 1. Optymalizator Parametryczny (Walk-Forward Optimization)
Przeszukuje przestrzeń parametrów (rodzina strategii, próg Imbalance, Take Profit, Stop Loss, czas trzymania) z realistycznym uwzględnieniem opłat Maker (2 bps) i poślizgów kolejki. Wynik najlepszej konfiguracji automatycznie zapisuje do `best_strategy_config.json`.

```bash
# Uruchomienie pełnej optymalizacji na 5 najlepszych konfiguracji
./.venv/bin/python optimize.py --top-n 5

# Optymalizacja z niestandardowym podziałem Train/Test i opłatą giełdową
./.venv/bin/python optimize.py --train-ratio 0.70 --maker-fee-bps 2.0 --latency-ms 150
```

### 2. Backtesting Zdarzeniowy (Event-Driven Backtest)
Testuje zdefiniowane reguły mikrostruktury na zsynchronizowanym zbiorze danych tickowych.

```bash
# Standardowy backtest z egzekucją MAKER
./.venv/bin/python backtest.py --mode MAKER

# Backtest z egzekucją TAKER z uwzględnieniem wyższych prowizji
./.venv/bin/python backtest.py --mode TAKER --maker-fee-bps 2.0 --taker-fee-bps 5.0

# Backtest z wymuszeniem sztywnych poziomów TP/SL
./.venv/bin/python backtest.py --mode MAKER --tp-bps 15.0 --sl-bps 25.0 --max-hold-ms 600000
```

### 3. Odkrywanie Wzorców Mikrostruktury (Research Patterns)
Analizuje korelacje pomiędzy Order Flow Imbalance (OFI), Cumulative Volume Delta (CVD) a przyszłym ruchem ceny w horyzontach 1s, 5s, 15s i 60s.

```bash
./.venv/bin/python research_patterns.py
```

### 4. Symulator Kolejki FIFO / Replay Stream
Odtwarza zebrany strumień danych i symuluje dokładną pozycję Twojego zlecenia w kolejce arkusza (Queue Ahead Tracking).

```bash
# Odtworzenie całej historii Parquet przez model kolejki FIFO
./.venv/bin/python paper_trade.py --replay-stream

# Tryb ciągłego monitorowania nowych ticków napływających na dysk
./.venv/bin/python paper_trade.py --watch
```

---

## 4. Diagnostyka, Bezpieczniki i Testy API

### 1. Test Połączenia i Zlecenia na Żywo na OKX Demo
Sprawdza klucze API z pliku `.env`, odpytuje saldo konta, pobiera konfigurację i wykonuje pełny bezpieczny test zlecenia pasywnego: Post-Only -> Amend -> Cancel.

```bash
./.venv/bin/python execute_bot.py --test-demo-api
```

### 2. Kryptograficzny Autotest i Bezpiecznik Kapitału (RiskGuard Kill-Switch)
Weryfikuje podpisywanie nagłówków HMAC-SHA256, formatowanie JSON oraz symuluje sytuacje awaryjne (skok latencji, rozszerzenie spreadu, przekroczenie limitu straty):

```bash
./.venv/bin/python execute_bot.py --self-test
```

### 3. Walidacja Spójności Bazy Parquet
Sprawdza czy w zebranych danych nie ma dziur czasowych, uszkodzonych plików lub rozbieżności sekwencji arkusza:

```bash
./.venv/bin/python validate_data.py
```

### 4. Szybka Statystyka Mikrostruktury
Wyświetla zagregowane świece czasowe oraz statystyki wolumenu kupna/sprzedaży (CVD):

```bash
./.venv/bin/python analyze.py --bar-ms 5000 --rows 20
```

---

## 5. Struktura Projektu i Gdzie Szukać Danych

```text
OKX-agent/
├── data/                                 # Składowisko partycji Parquet (Hive style)
│   ├── stream=orderbook/                 # Snapshoty i delty L2 arkusza
│   ├── stream=trades/                    # Transakcje rynkowe z flagą agresora
│   ├── stream=signals/                   # Obliczone cechy HFT (Microprice, OFI, CVD, Imbalance)
│   ├── stream=funding/                   # Stawki finansowania SWAP
│   ├── stream=liquidations/              # Zlecenia likwidacji z rynku
│   └── .collector.lock                   # Blokada jądra (flock) chroniąca przed duplikacją
│
├── okx_execution_audit.jsonl             # Dziennik kryptograficzny zapytań do API OKX
├── live_paper_trades.jsonl               # Historia zamkniętych pozycji bota live
├── best_strategy_config.json             # Wybrane parametry strategii (hot-reload w bocie)
├── .env                                  # Klucze OKX_API_KEY, OKX_API_SECRET, OKX_API_PASSPHRASE
│
├── dashboard.py                          # Uruchomienie panelu Web UI
├── execute_bot.py                        # Uruchomienie bota live na OKX Demo / Real
├── main.py                               # Uruchomienie kolektora L2
├── cloud_runner.py                       # Nadzorca 24/7 dla chmury
├── optimize.py                           # Optymalizacja parametrów strategii
├── backtest.py                           # Silnik backtestingu
├── paper_trade.py                        # Symulator kolejki FIFO
├── research_patterns.py                  # Analiza statystyczna korelacji mikrostruktury
├── validate_data.py                      # Kontrola jakości danych Parquet
└── analyze.py                            # Analiza offline
```

---

## 6. Ściągawka z Poleceń CLI

| Cel | Polecenie |
|---|---|
| **Włącz interfejs webowy** | `./.venv/bin/python dashboard.py` |
| **Włącz bota na OKX Demo** | `./.venv/bin/python execute_bot.py --mode DEMO --instrument BTC-USDC` |
| **Przetestuj API OKX Demo** | `./.venv/bin/python execute_bot.py --test-demo-api` |
| **Autotest zabezpieczeń (Kill-Switch)** | `./.venv/bin/python execute_bot.py --self-test` |
| **Włącz zbieranie danych L2** | `./.venv/bin/python main.py --flush-interval 15.0` |
| **Znajdź najlepsze parametry** | `./.venv/bin/python optimize.py --top-n 5` |
| **Uruchom backtest MAKER** | `./.venv/bin/python backtest.py --mode MAKER` |
| **Symuluj kolejkę zlecenia FIFO** | `./.venv/bin/python paper_trade.py --replay-stream` |
| **Sprawdź spójność bazy Parquet** | `./.venv/bin/python validate_data.py` |
| **Eksport raportu HTML do pliku** | `./.venv/bin/python dashboard.py --export-only` |
| **Uruchom usługę 24/7 (Cloud)** | `./.venv/bin/python cloud_runner.py` |
