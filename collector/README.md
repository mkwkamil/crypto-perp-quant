# OKX Multi-Instrument Collector (BTC, ETH, SOL + dowolne pary na żywo)

Niezależny pakiet mikroserwisu zbierającego dane rynkowe z giełdy OKX (L2 OrderBook, głęboki arkusz, transakcje, likwidacje, funding, open interest, mark/index price, statystyki Rubik) oraz newsy (10 źródeł RSS/Atom + ogłoszenia OKX) wprost do skompresowanych plików Apache Parquet.

## Zbierane strumienie (`data/stream=<nazwa>/date=YYYY-MM-DD/`)

| Strumień | Źródło | Częstotliwość | Ok. rozmiar / dzień (6 instr.) |
|---|---|---|---|
| `orderbook` | WS `books`, top-50 poziomów | każda zmiana (~10/s na instrument) | 800 MB |
| `signals` | cechy L2/CVD liczone na żywo | jak `orderbook` | 350 MB |
| `depth` | WS `books`, pełne 400 poziomów | co 5 s (`--deep-interval`) | 340 MB |
| `book_full` | REST `books-full`, do 5000 poziomów (BTC ±1%, ETH ±2,5%) | co 60 s (`--full-book-interval`) | 550 MB |
| `trades` | WS `trades` | każda transakcja | 40 MB |
| `funding` | WS `funding-rate` (swapy) | push OKX | 12 MB |
| `liquidations` | WS `liquidation-orders` | każda likwidacja | 2 MB |
| `mark_price` | WS `mark-price` (swapy) | ~5/s | 25 MB |
| `index_price` | WS `index-tickers` (np. BTC-USDT) | ~3/s | 35 MB |
| `open_interest` | WS `open-interest` (swapy) | ~co 10 s | 5 MB |
| `rubik` | REST Rubik: long/short ratio (konta, top traderzy, pozycje), taker volume, OI, margin loan ratio | co 5 min, interwał 5m; pierwszy start dociąga 48 h historii | <1 MB |
| `x_trades` | Binance (`aggTrade`) i Bybit (`publicTrade`), perpy USDT odpowiadające swapom OKX | każda transakcja | 150–250 MB |
| `x_ticker` | Binance `markPrice@1s`, Bybit `tickers`: mark, index, funding, następny funding | co 1 s | 10 MB |
| `x_open_interest` | Binance REST co 10 s, Bybit przy każdej zmianie | 10 s / zmiana | 5 MB |
| `x_liquidations` | Binance `forceOrder` (max 1/s na kontrakt), Bybit `allLiquidation` (wszystkie) | każda likwidacja | <1 MB |
| `x_depth` | lokalna księga Binance (`@depth@500ms` + snapshot REST 1000 poziomów) i Bybit (`orderbook.1000`), top 200 poziomów na stronę | co 5 s (`--x-depth-interval`) | ~160 MB |
| `x_book` | ta sama księga: poziomy w ±100 bps od mida warte ≥ 25 000 USD (najlepszy bid/ask zawsze) | co 60 s (`--x-book-interval`) | ~30 MB |
| `x_spot_trades` | spot: Binance `aggTrade` (`BTCUSDT`) i Coinbase `matches` (`BTC-USD`) dla walut bazowych instrumentów OKX | każda transakcja | ~45 MB |
| `x_positioning` | Binance futures-data (global/top account ratio, top position ratio, taker volume, OI hist) i Bybit `account-ratio` | co 5 min, tylko zamknięte okresy 5m | <1 MB |
| `news` | CoinDesk, CoinTelegraph, TheBlock, Decrypt, BitcoinMagazine, CryptoSlate, TheDefiant, Blockworks, Fed, SEC + ogłoszenia OKX (listingi, delistingi, trading updates, wstrzymania wpłat/wypłat). CoinDesk blokuje adresy IP Hetznera (403), więc z serwera działa 9 źródeł RSS. Kolumna `summary`: opis z RSS/Atom jako czysty tekst (do 1500 znaków, pusty dla ogłoszeń OKX) | co 60 s | <1 MB |

Razem ok. **2,5–2,6 GB/dzień**, czyli ok. **155 GB na 60 dni**.

### Księgi Binance i Bybit (`x_depth`, `x_book`)

Wiersz = jedna próbka księgi: `exchange, symbol, ts, local_ts, update_id, book_epoch, best_bid, best_ask, bid_levels, ask_levels, view_bid_px, view_ask_px, exact_bid_px, exact_ask_px, bids, asks`. Poziomy to `[price, qty]` jako tekst, ilości w walucie bazowej (`px × qty` = USD).

- `book_epoch` (ms synchronizacji) zmienia się przy każdej (re)synchronizacji księgi (reconnect, luka w sekwencji `pu`/`u` na Binance, snapshot na Bybit). Poziom, który zniknął między próbkami z różnych epok, nie jest dowodem anulowania.
- `view_*_px`: zakres cen, który próbka pokrywa (poza nim brak poziomu nic nie znaczy).
- `exact_*_px`: zakres, w którym księga jest na pewno kompletna. Binance: zakres snapshotu REST z początku epoki (BTC ok. ±15–20 bps); dalej leżą tylko poziomy, które pojawiły się w strumieniu zmian od synchronizacji (usunięcia przychodzą zawsze, więc widoczne poziomy są aktualne, ale starych, nieruszanych zleceń może brakować). Bybit: okno top-1000 (BTC ok. ±25–30 bps).
- Księga Binance jest przycinana do ±500 bps od mida. W strumieniach `x_*` kolumna `side` w likwidacjach jest ujednolicona z OKX: `sell` = zlikwidowany long, `buy` = zlikwidowany short (oryginał w `raw_side`). Ilości (`qty`) są w walucie bazowej (dla PEPE/SHIB/BONK w tysiącach, zgodnie z kontraktami `1000PEPEUSDT`). Symbole Binance/Bybit są wyprowadzane automatycznie ze swapów OKX (`BTC-USDT-SWAP` → `BTCUSDT`); wyłączenie: `--external-venues ""` (perpy, księgi i positioning), `--spot-venues ""` (spot), `--x-depth-interval 0 --x-book-interval 0` (same księgi), `--positioning-interval 0`. W `x_spot_trades` `side` to zawsze strona agresora (Coinbase podaje stronę makera, kolektor ją odwraca). `x_positioning` ma format długi jak `rubik`: `exchange, symbol, metric, period, ts, field, value`; stan deduplikacji w `data/.positioning_seen.json`. Poziomy w `orderbook`/`depth` mają format WS `[price, size, "0", orders]`, a w `book_full` format REST `[price, size, orders]`. Rozmiary w swapach są w kontraktach. `rubik` jest w formacie długim: `metric, ccy, instId, period, ts, field, value`.

## Miejsce na dysku i retencja

Po każdej udanej synchronizacji `./sync_data.sh` zapisuje na serwerze `data/.synced_through` (ostatni pełny dzień UTC skopiowany na Maca). Kolektor co 5 minut:

1. przy wolnym miejscu poniżej `--min-free-gb` (domyślnie 5 GB) usuwa najstarsze dni **już zsynchronizowane**,
2. dopiero poniżej `--emergency-free-gb` (domyślnie 1,5 GB) usuwa najstarsze dni **niezsynchronizowane** (log CRITICAL, lista w `lost_unsynced_partitions`); bieżący dzień nigdy nie jest usuwany.

`.collector_status.json` raportuje `unsynced_gb`, `unprotected_gb` (bez kopii na Macu ani w chmurze), `last_full_day_gb` i `est_days_until_full`.

## Automatyczny backup serwer → Google Drive

Timer systemd `okx-cloud-backup.timer` co godzinę (o :20) uruchamia `cloud_backup.sh`. Skrypt wysyła na Google Drive każdy zakończony dzień UTC jako `okx-collector-data/date=YYYY-MM-DD/stream=<nazwa>.tar` (bez kompresji, bo Parquet jest już skompresowany), streamingowo i bez plików tymczasowych na dysku. Każde archiwum weryfikuje sumą MD5 po stronie Google. Potwierdzone dni trafiają do `data/.cloud_backed_up` i od tej chwili strażnik dysku traktuje je jak zsynchronizowane. Bieżący dzień jest wysyłany ok. 00:20 UTC następnego dnia. Nieudane wysyłki są ponawiane co godzinę. Log: `/var/log/okx-cloud-backup.log`, status: `data/.cloud_backup_status.json`.

Jednorazowa konfiguracja:

1. [Google Cloud Console](https://console.cloud.google.com/): nowy projekt → *APIs & Services → Library* → włącz **Google Drive API**.
2. *Google Auth Platform → Branding*: nazwa aplikacji i e-mail. *Audience*: typ **External**, potem **Publish app** (status *In production*). W trybie *Testing* Google unieważnia token po 7 dniach i backup przestałby działać.
3. *Clients → Create client* → typ **Desktop app** → skopiuj *Client ID* i *Client secret*.
4. Na Macu: `./setup_cloud_backup.sh`. Skrypt otwiera tunel SSH i uruchamia konfigurację na serwerze. Wklej ID i secret, otwórz wyświetlony link `http://127.0.0.1:53682/auth?...` w przeglądarce, zaloguj się i zaakceptuj. Token zostaje tylko na serwerze, z uprawnieniem `drive.file` (dostęp wyłącznie do plików utworzonych przez backup).

Aplikacja OAuth w trybie *Testing* wymaga ponownego logowania co 7 dni: ta sama komenda `./setup_cloud_backup.sh` (Client ID i secret są już zapisane na serwerze, wystarczy kliknąć link).

## Alerty Telegram

Kolektor co minutę sprawdza swój stan i wysyła na Telegram:

- **ALARM / OK**: brak danych z OKX, Binance lub Bybit przez ponad 3 min, mało miejsca na dysku, backup nie działa od ponad 2 h, zaległości w backupie, usunięty dzień bez kopii, błędy zapisu Parquet (powtórka co 6 h, wiadomość „OK” po powrocie do normy),
- **PRZYPOMNIENIE** na 1,5 dnia przed wygaśnięciem logowania Google,
- **START / STOP** przy każdym uruchomieniu i zatrzymaniu,
- **raport dzienny** ok. 06:00 UTC. Brak raportu oznacza, że serwer nie działa.

Konfiguracja (jednorazowo, na Macu): `./setup_alerts.sh`. Skrypt przeprowadzi przez utworzenie bota w @BotFather, znajdzie Twój czat, zapisze `/root/okx-collector/.alerts.env` (chmod 600) i wyśle wiadomość testową z serwera. Kolektor wczyta plik bez restartu.

Odtworzenie danych na Macu z pobranego folderu `okx-collector-data` (albo ze ścieżki aplikacji Google Drive): `./restore_from_drive.sh <folder>`.

## Zawartość katalogu

```text
collector/
├── collector_service.py       # Główny silnik kolektora (asynchroniczny, z hot-reloadem)
├── manage_pairs.py            # Narzędzie CLI do zarządzania trackerami/parami
├── manage_pairs.sh            # Skrót basha do zarządzania trackerami (./manage_pairs.sh)
├── requirements.txt           # Minimalne zależności (websockets, polars, pyarrow)
├── okx-collector.service      # Plik jednostki systemd (autostart i restart)
├── okx-collector.logrotate    # Automatyczna rotacja logów w /var/log/
├── deploy_server.sh           # Skrypt instalacji/aktualizacji na serwerze
├── cloud_backup.sh            # Backup zakończonych dni na Google Drive (rclone) + konfiguracja
├── okx-cloud-backup.service   # Jednostka systemd backupu
├── okx-cloud-backup.timer     # Uruchamianie backupu co godzinę
├── Dockerfile                 # Konteneryzacja Docker
├── docker-compose.yml         # Uruchomienie w Dockerze
├── README.md                  # Niniejsza instrukcja
└── src/                       # Moduły obliczeniowe i magazynowe
    ├── __init__.py
    ├── features.py            # Obliczanie wskaźników L2, microprice, CVD, ofi
    ├── instruments.py         # Obsługa dynamicznej listy instrumentów i OKX API
    ├── lock.py                # Blokada jednoinstancyjna (PID)
    ├── orderbook.py           # Drzewo arkusza zleceń L2 i kalkulacja głębokości
    ├── venues.py              # Binance + Bybit: transakcje, mark/index/funding, OI, likwidacje
    ├── alerts.py              # Alerty i raport dzienny na Telegram
    └── storage.py             # Zapis buforowany do zoptymalizowanych plików Parquet
```

## Wdrożenie na serwerze Hetzner (`/root/okx-collector`)

### 1. Wgranie plików z Maca na serwer
Z katalogu projektu na Macu:
```bash
rsync -avz collector/ root@TWÓJ_IP_SERWERA:/root/okx-collector/
```

### 2. Uruchomienie jako usługa w tle (Systemd)
Na serwerze w terminalu (będąc w `/root/okx-collector`):
```bash
chmod +x deploy_server.sh
./deploy_server.sh
```

---

## Zarządzanie trackerami na żywo (bez restartu usługi!)

Kolektor automatycznie nasłuchuje zmian w pliku `data/instruments.json` co 3 sekundy. Nie musisz restartować usługi, aby dodać lub usunąć parę.

Na serwerze wystarczy użyć przygotowanego skrótu `./manage_pairs.sh`:

- **Wyświetlenie listy śledzonych par i ich stanu synchronizacji:**
  ```bash
  ./manage_pairs.sh list
  ```

- **Dodanie nowej pary SPOT (np. DOGE-USDC, XRP-USDC, SUI-USDC):**
  ```bash
  ./manage_pairs.sh add DOGE-USDC
  ```

- **Dodanie nowego kontraktu SWAP (perpetual, np. DOGE-USDT-SWAP):**
  ```bash
  ./manage_pairs.sh add DOGE-USDT-SWAP
  ```

- **Usunięcie pary z analizy:**
  ```bash
  ./manage_pairs.sh remove DOGE-USDC
  ```

- **Sprawdzenie telemetrii i zużycia dysku / RAM:**
  ```bash
  ./manage_pairs.sh status
  ```

---

## Monitorowanie działania
- **Podgląd logów na żywo:**
  ```bash
  tail -f /var/log/okx-collector.log
  ```
- **Status usługi systemd:**
  ```bash
  systemctl status okx-collector
  ```

---

## Synchronizacja danych na Twój Mac
Na lokalnym Macu wykonaj:
```bash
./sync_data.sh TWÓJ_IP_SERWERA
```
Po pierwszym uruchomieniu adres IP zostanie zapamiętany w `.collector_host`, więc kolejne synchronizacje to po prostu:
```bash
./sync_data.sh
```
Dni do `.synced_through` włącznie są pomijane, więc dane przeniesione z Maca do chmury nie zostaną pobrane ponownie. Pełna synchronizacja wszystkiego, co jest jeszcze na serwerze: `SYNC_ALL=1 ./sync_data.sh`.
