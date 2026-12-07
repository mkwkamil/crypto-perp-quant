# crypto-perp-quant (`v1.0.0` — Microstructure Archive)

![Status](https://img.shields.io/badge/status-archived%20(negative%20result)-f59e0b?style=flat-square)
![Dataset](https://img.shields.io/badge/dataset-27.33%20days%20%7C%2070.67%20GB%20Parquet-38bdf8?style=flat-square)
![Stack](https://img.shields.io/badge/stack-Python%203.11%20%2B%20Polars%20%2B%20Lightweight%20Charts%20v5-6366f1?style=flat-square)
![Venues](https://img.shields.io/badge/venues-OKX%20%C2%B7%20Binance%20%C2%B7%20Bybit%20%C2%B7%20Coinbase-10b981?style=flat-square)

> **Branch archiwalny `archive/v1-microstructure`** — zamrożona faza 1 badań ilościowych (mikrostruktura `1s–15m`, arkusz L2, likwidacje, Coinbase Spot i newsy RSS). Aktywny rozwój architektury **v2.0** (`4h / 1d`, `2022–2026`, koszyk płynnych perpów OKX) odbywa się na branchu **`master`**.

![v1.0.0 Microstructure Architecture & Verdict](docs/v1_architecture.svg)

---

## Werdykt Badawczy (`v1.0.0` Post-Mortem)

Faza `v1.0` zweryfikowała na **27.33 dniach ciągłych danych (`0` luk, `70.67 GB` Parquet, `704 676` plików)**, czy detaliczna strategia oparta o wysokoczęstotliwościową mikrostrukturę multi-venue (`BTC`, `ETH`, `SOL`) potrafi pokonać koszty egzekucji OKX (`8–10 bps` Taker round-trip, `~2 bps` Maker + *adverse selection*).

**Wynik: udokumentowany wynik negatywny (faza zamknięta).**

| Obszar | Kluczowe ustalenie | Raport |
| :--- | :--- | :--- |
| **Jedyni ocalali (Study #01)** | Tylko `cb_premium_z24h` (`15m`) przeszedł wszystkie testy (VIF, 4/4 tyg., per-asset, zero look-ahead): `IC = +0.0684`, `t = +3.63`, ale rozstęp `Q5–Q1 = +3.7..+5.1 bps` brutto < `8–10 bps` Taker RT. | [01_factor_audit.md](research/reports/01_factor_audit.md) · [HTML](research/reports/01_factor_audit.html) |
| **Zdarzenia L2 / Liq / RSS (Study #02)** | `ABSORBED` L2 okazało się artefaktem `60s` look-ahead (`post_15m = -0.31 bps`), `SHORT_CASCADE` po korekcie VIF spadło poniżej `|t| < 2.0`, a 34.3% newsów RSS to recapy pisane po ruchu ceny. | [02_event_studies.md](research/reports/02_event_studies.md) · [HTML](research/reports/02_event_studies.html) |
| **4 pułapki ekonometryczne** | Skatalogowano: (1) inflację `t-stat` w `POOLED` bez VIF (`VIF ≈ 2.70`, `M_eff ≈ 1.11`), (2) przeciek ceny w `OI_USD`, (3) label look-ahead ścian L2, (4) reverse causality w RSS. | [POST_MORTEM_V1.md](research/POST_MORTEM_V1.md) |

---

## Struktura Repozytorium

```text
crypto-perp-quant/ (archive/v1-microstructure)
├── collector/                 # Niezależny kolektor 24/7 na VPS (OKX, Binance, Bybit, Coinbase, RSS)
│   ├── collector_service.py   # Asynchroniczny silnik WS/REST zapisujący partycje Parquet (zstd)
│   ├── cloud_backup.sh        # Cogodzinny backup zakończonych dni na Google Drive (rclone + MD5)
│   ├── manage_pairs.sh        # Hot-reload śledzonych instrumentów bez restartu usługi
│   ├── deploy_server.sh       # Instalator systemd + logrotate na Ubuntu VPS
│   └── README.md              # Szczegółowa dokumentacja kolektora
├── analyzer/                  # Lokalny silnik badawczy Polars + serwer HTTP API + Web Terminal
│   ├── loader.py              # MarketDataLoader: zunifikowany panel multi-venue (1s base cache)
│   ├── features.py            # Ściany płynności L2, reakcje na newsy, dywergencje Global CVD
│   ├── server.py              # Lokalny serwer API z LRU RAM cache (~1 ms warm) i deduplikacją
│   └── ui/                    # Offline dashboard na TradingView Lightweight Charts v5.2.1
├── research/                  # Reprodukowalne badania ekonometryczne fazy v1.0
│   ├── POST_MORTEM_V1.md      # Podsumowanie końcowe i formalne uzasadnienie przejścia na v2.0
│   ├── study_01_factor_audit.py
│   ├── study_02_event_studies.py
│   └── reports/               # Raporty końcowe (.md, .html) oraz surowe wyniki (.json)
├── scripts/                   # Skrypty operacyjne (uruchamiane z Maca)
│   ├── setup_cloud_backup.sh  # Odświeżanie tokenu OAuth Google Drive przez tunel SSH (co 7 dni)
│   ├── sync_data.sh           # Przyrostowa synchronizacja partycji Parquet z VPS (rsync)
│   ├── setup_alerts.sh        # Konfiguracja alertów i dziennego raportu Telegram na VPS
│   └── restore_from_drive.sh  # Odtworzenie lokalnego data/ z archiwów Google Drive
├── tests/                     # Testy jednostkowe warstwy danych, cech, API i parserów kolektora
├── docs/
│   └── v1_architecture.svg    # Diagram architektury i werdyktu v1.0.0
└── requirements.txt           # Zależności lokalnego środowiska badawczego (polars, pyarrow)
```

---

## Operacje Kolektora w Chmurze (`scripts/`)

Kolektor na VPS działa autonomicznie 24/7 i co godzinę wysyła zakończone dni (UTC) na Google Drive z weryfikacją MD5. Wszystkie skrypty w `scripts/` automatycznie rozpoznają katalog główny repozytorium (`.collector_host` oraz `data/`):

```bash
# Odnowienie logowania OAuth Google Drive na serwerze (wymagane co 7 dni w trybie testowym OAuth):
./scripts/setup_cloud_backup.sh

# Przyrostowa synchronizacja danych Parquet z VPS na Maca (opcjonalnie podaj IP przy 1. uruchomieniu):
./scripts/sync_data.sh [IP_SERWERA]

# Konfiguracja alertów i raportu dziennego Telegram:
./scripts/setup_alerts.sh

# Odtworzenie lokalnej bazy data/ z pobranego folderu Google Drive:
./scripts/restore_from_drive.sh /sciezka/do/okx-collector-data
```

---

## Środowisko Lokalne, Analyzer i Testy

```bash
# 1. Instalacja środowiska (Python 3.11+)
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# 2. Testy jednostkowe (syntetyczne datasety — nie wymagają pełnej bazy data/)
./.venv/bin/python -m unittest discover -s tests -v

# 3. CLI analyzera i lokalny dashboard (http://127.0.0.1:8080)
./.venv/bin/python -m analyzer coverage
./.venv/bin/python -m analyzer bars --inst BTC --interval 5m --start 6h
./.venv/bin/python -m analyzer ui
```

### Reprodukcja badań z fazy `v1.0`

```bash
./.venv/bin/python research/study_01_factor_audit.py
./.venv/bin/python research/study_02_event_studies.py
```

*Pełna dokumentacja kolektora VPS znajduje się w [collector/README.md](collector/README.md).*
