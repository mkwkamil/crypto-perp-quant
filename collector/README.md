# OKX Multi-Instrument Collector (BTC, ETH, SOL + dowolne pary na żywo)

Niezależny pakiet mikroserwisu zbierającego dane rynkowe z giełdy OKX (L2 OrderBook, transakcje, likwidacje, funding rate) oraz newsy RSS (CoinDesk, Cointelegraph) wprost do skompresowanych plików Apache Parquet.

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
├── Dockerfile                 # Konteneryzacja Docker
├── docker-compose.yml         # Uruchomienie w Dockerze
├── README.md                  # Niniejsza instrukcja
└── src/                       # Moduły obliczeniowe i magazynowe
    ├── __init__.py
    ├── features.py            # Obliczanie wskaźników L2, microprice, CVD, ofi
    ├── instruments.py         # Obsługa dynamicznej listy instrumentów i OKX API
    ├── lock.py                # Blokada jednoinstancyjna (PID)
    ├── orderbook.py           # Drzewo arkusza zleceń L2 i kalkulacja głębokości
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
