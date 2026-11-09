import argparse
import json
import os
from pathlib import Path
import sys
import time
from typing import List, Optional

from src.instruments import (
    CONFIG_FILENAME,
    DEFAULT_SPOT,
    DEFAULT_SWAPS,
    config_lock,
    ensure_config,
    fetch_instrument,
    inst_type_of,
    normalize_inst_id,
    save_config,
)


def _resolve_paths(data_dir_arg: Optional[Path] = None, config_arg: Optional[Path] = None):
    data_dir = (data_dir_arg or Path("./data")).resolve()
    config_path = (config_arg or (data_dir / CONFIG_FILENAME)).resolve()
    status_path = (data_dir / ".collector_status.json").resolve()
    return data_dir, config_path, status_path


def cmd_list(args: argparse.Namespace) -> None:
    data_dir, config_path, status_path = _resolve_paths(args.data_dir, args.config)
    with config_lock(config_path):
        spot, swaps, _ = ensure_config(config_path, DEFAULT_SPOT, DEFAULT_SWAPS)

    status_data = {}
    if status_path.exists():
        try:
            with open(status_path, "r", encoding="utf-8") as f:
                status_data = json.load(f)
        except Exception:
            pass

    book_synced = status_data.get("book_synced", {})
    last_data_age = status_data.get("last_data_age_sec", {})
    is_running = status_data.get("status") == "RUNNING"

    print("=" * 65)
    print(f"AKTYWNE TRACKERY OKX | Plik: {config_path}")
    print(f"Status kolektora: {'DZIAŁA (PID: ' + str(status_data.get('pid')) + ')' if is_running else 'ZATRZYMANY / BRAK STATUSU'}")
    print("=" * 65)

    print("\n[SPOT INSTRUMENTS]")
    if not spot:
        print("  (brak skonfigurowanych par SPOT)")
    for inst in spot:
        synced = book_synced.get(inst, False)
        age = last_data_age.get(inst)
        age_str = f"{age:.1f}s temu" if age is not None else "brak danych"
        sync_badge = "[SYNC OK]" if synced else "[SYNCING/WAIT]"
        print(f"  * {inst:<18} {sync_badge:<14} Ostatni pakiet: {age_str}")

    print("\n[SWAP / PERPETUAL INSTRUMENTS]")
    if not swaps:
        print("  (brak skonfigurowanych kontraktów SWAP)")
    for inst in swaps:
        synced = book_synced.get(inst, False)
        age = last_data_age.get(inst)
        age_str = f"{age:.1f}s temu" if age is not None else "brak danych"
        sync_badge = "[SYNC OK]" if synced else "[SYNCING/WAIT]"
        print(f"  * {inst:<18} {sync_badge:<14} Ostatni pakiet: {age_str}")

    print("=" * 65)
    print(f"Razem monitorowanych instrumentów: {len(spot) + len(swaps)}")
    print("Aby dodać parę:     ./manage_pairs.sh add <SYMBOL> (np. DOGE-USDC)")
    print("Aby usunąć parę:    ./manage_pairs.sh remove <SYMBOL>")
    print("=" * 65)


def cmd_add(args: argparse.Namespace) -> None:
    data_dir, config_path, _ = _resolve_paths(args.data_dir, args.config)

    raw_symbol = args.symbol.strip()
    inst_id = normalize_inst_id(raw_symbol)
    detected_type = inst_type_of(inst_id)

    if detected_type not in ("SPOT", "SWAP"):
        print(f"BŁĄD: Niepoprawny format instrumentu '{raw_symbol}'.")
        print("Przykłady: BTC-USDC (spot), ETH-USDT-SWAP (perpetual swap)")
        sys.exit(1)

    if not args.no_verify:
        print(f"Weryfikacja dostępności '{inst_id}' na giełdzie OKX...")
        try:
            meta = fetch_instrument(inst_id)
            if not meta:
                print(f"OSTRZEŻENIE: OKX API nie zwróciło danych dla '{inst_id}'.")
                print("Upewnij się, że symbol istnieje na giełdzie.")
                if not args.force:
                    print("Użyj flagi --force, jeśli chcesz dodać mimo to.")
                    sys.exit(1)
            else:
                state = meta.get("state", "live")
                print(f"OK: Znaleziono na OKX | Typ: {detected_type} | Stan: {state} | TickSz: {meta.get('tickSz')}")
        except Exception as exc:
            print(f"Uwaga: Nie udało się połączyć z API OKX w celu weryfikacji ({exc}). Kontynuacja...")

    with config_lock(config_path):
        spot, swaps, _ = ensure_config(config_path, DEFAULT_SPOT, DEFAULT_SWAPS)

        if inst_id in spot or inst_id in swaps:
            print(f"Informacja: Instrument '{inst_id}' już znajduje się na liście aktywnych trackerów.")
            return

        if detected_type == "SPOT":
            spot.append(inst_id)
        else:
            swaps.append(inst_id)

        save_config(config_path, spot, swaps)

    print("\n" + "=" * 65)
    print(f"SUKCES: Dodano '{inst_id}' ({detected_type}) do {config_path.name}!")
    print("=" * 65)
    print("Kolektor działający w tle wykryje zmianę w ciągu ~3 sekund.")
    print("Automatycznie zasubskrybuje OrderBook, Trades oraz Funding/Liquidations bez restartu usługi.")
    print("=" * 65)


def cmd_remove(args: argparse.Namespace) -> None:
    data_dir, config_path, _ = _resolve_paths(args.data_dir, args.config)
    inst_id = normalize_inst_id(args.symbol.strip())

    with config_lock(config_path):
        spot, swaps, _ = ensure_config(config_path, DEFAULT_SPOT, DEFAULT_SWAPS)

        found = False
        if inst_id in spot:
            spot.remove(inst_id)
            found = True
        if inst_id in swaps:
            swaps.remove(inst_id)
            found = True

        if not found:
            print(f"BŁĄD: Instrument '{inst_id}' nie został znaleziony w konfiguracji.")
            sys.exit(1)

        save_config(config_path, spot, swaps)

    print("\n" + "=" * 65)
    print(f"SUKCES: Usunięto '{inst_id}' z {config_path.name}!")
    print("=" * 65)
    print("Kolektor działający w tle odsubskrybuje instrument bez restartu usługi.")
    print("=" * 65)


def cmd_status(args: argparse.Namespace) -> None:
    data_dir, config_path, status_path = _resolve_paths(args.data_dir, args.config)
    if not status_path.exists():
        print(f"Brak pliku statusu kolektora ({status_path}).")
        print("Usługa prawdopodobnie nie została jeszcze uruchomiona.")
        return

    try:
        with open(status_path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception as exc:
        print(f"Błąd odczytu statusu: {exc}")
        return

    print("=" * 65)
    print("TELEMETRIA I ZDROWIE KOLEKTORA OKX")
    print("=" * 65)
    print(f"Status:            {data.get('status')}")
    print(f"PID:               {data.get('pid')}")
    print(f"Czas działania:    {data.get('uptime_human')} ({data.get('uptime_sec')}s)")
    print(f"Połączenie WS:     {'POŁĄCZONY' if data.get('ws_connected') else 'ROZŁĄCZONY'}")
    print(f"Liczba reconnect:  {data.get('reconnect_count')}")
    print(f"Liczba resync:     {data.get('resync_count')}")
    print(f"Wolne miejsce:     {data.get('disk_free_gb')} GB")
    print(f"Rozmiar danych:    {data.get('data_dir_size_gb')} GB")
    print(f"Ostatni heartbeat: {data.get('last_heartbeat_utc')}")
    print(f"Subskrypcje / h:   {data.get('subscribe_ops_last_hour')} (limit OKX ~480)")
    disabled = data.get("disabled_instruments") or []
    print(f"Wyłączone pary:    {', '.join(disabled) if disabled else 'brak'}")
    pending_meta = [k for k, v in (data.get("meta_ready") or {}).items() if not v]
    print(f"Brak metadanych:   {', '.join(pending_meta) if pending_meta else 'brak'}")

    storage = data.get("storage") or {}
    print(f"\nKolejka zapisu:    {storage.get('pending_batches', 0)} partii")
    for label, key in (("Odrzucone (RAM)", "dropped_records"), ("Utracone (I/O)", "failed_records")):
        for k, v in (storage.get(key) or {}).items():
            print(f"  ! {label} {k:<15}: {v:,}")

    print("\nZapisane rekordy (ta sesja):")
    for k, v in data.get("flushed_records", {}).items():
        print(f"  - {k:<15}: {v:,}")

    print("\nBufory w RAM (przed zrzutem na dysk):")
    for k, v in data.get("ram_buffer_sizes", {}).items():
        print(f"  - {k:<15}: {v}")
    print("=" * 65)


def main() -> None:
    parser = argparse.ArgumentParser(description="Zarządzanie parami i trackerami OKX Kolektora")
    parser.add_argument("--data-dir", type=Path, default=Path("./data"), help="Katalog z danymi")
    parser.add_argument("--config", type=Path, default=None, help="Ścieżka do instruments.json")

    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("list", help="Wyświetl listę monitorowanych instrumentów i ich stan")

    add_parser = subparsers.add_parser("add", help="Dodaj nową parę do monitorowania w czasie rzeczywistym")
    add_parser.add_argument("symbol", type=str, help="Symbol instrumentu, np. DOGE-USDC lub DOGE-USDT-SWAP")
    add_parser.add_argument("--force", action="store_true", help="Dodaj bez weryfikacji na OKX API")
    add_parser.add_argument("--no-verify", action="store_true", help="Pomiń odpytanie API OKX")

    remove_parser = subparsers.add_parser("remove", help="Usuń parę z monitorowania")
    remove_parser.add_argument("symbol", type=str, help="Symbol do usunięcia")

    subparsers.add_parser("status", help="Szczegółowy stan procesu kolektora")

    args = parser.parse_args()
    if not args.command:
        parser.print_help()
        sys.exit(0)

    if args.command == "list":
        cmd_list(args)
    elif args.command == "add":
        cmd_add(args)
    elif args.command == "remove":
        cmd_remove(args)
    elif args.command == "status":
        cmd_status(args)


if __name__ == "__main__":
    main()
