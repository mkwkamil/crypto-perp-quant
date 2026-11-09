#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

HOST_FILE="${SCRIPT_DIR}/.collector_host"
LOCAL_PATH="${SCRIPT_DIR}/data/"

if [ -n "$1" ]; then
    SERVER_IP="$1"
    echo "${SERVER_IP}" > "${HOST_FILE}"
elif [ -f "${HOST_FILE}" ]; then
    SERVER_IP="$(cat "${HOST_FILE}" | tr -d '[:space:]')"
elif [ -n "${COLLECTOR_HOST}" ]; then
    SERVER_IP="${COLLECTOR_HOST}"
else
    echo "================================================================="
    echo "BŁĄD: Nie podano adresu IP serwera Hetzner."
    echo "Użycie: ./sync_data.sh <IP_SERWERA> [ścieżka_zdalna]"
    echo "Przykład: ./sync_data.sh 159.69.123.45"
    echo "Po pierwszym uruchomieniu adres IP zostanie zapamiętany w .collector_host"
    echo "================================================================="
    exit 1
fi

REMOTE_PATH="${2:-/root/okx-collector/data/}"

echo "================================================================="
echo "SYNCHRONIZACJA DANYCH RYNKOWYCH OKX"
echo "Serwer zdalny: root@${SERVER_IP}:${REMOTE_PATH}"
echo "Folder lokalny: ${LOCAL_PATH}"
echo "================================================================="

mkdir -p "${LOCAL_PATH}"

rsync -avz --progress \
    --include="instruments.json" \
    --include=".collector_status.json" \
    --include="stream=*/" \
    --include="stream=*/**" \
    --include="*.parquet" \
    --exclude="*" \
    "root@${SERVER_IP}:${REMOTE_PATH}" "${LOCAL_PATH}"

echo ""
echo "================================================================="
echo "Synchronizacja zakończona pomyślnie!"

if [ -f "${LOCAL_PATH}/.collector_status.json" ]; then
    echo ""
    echo "--- AKTUALNY STATUS KOLEKTORA W CHMURZE ---"
    python3 -c "
import json
try:
    with open('${LOCAL_PATH}/.collector_status.json', 'r') as f:
        d = json.load(f)
    print(f\"Status:            {d.get('status')} (PID: {d.get('pid')})\")
    print(f\"Czas działania:    {d.get('uptime_human')} ({d.get('uptime_sec')}s)\")
    print(f\"WebSocket:         {'POŁĄCZONY' if d.get('ws_connected') else 'ROZŁĄCZONY'}\")
    print(f\"Śledzone pary:     {len(d.get('spot_instruments', [])) + len(d.get('swap_instruments', []))} (Spot: {d.get('spot_instruments')} | Swaps: {d.get('swap_instruments')})\")
    print(f\"Wolne na dysku:    {d.get('disk_free_gb')} GB\")
    print(f\"Zapisane rekordy:  {d.get('flushed_records')}\")
except Exception as e:
    print('Nie można przetworzyć statusu:', e)
"
fi

if [ -d "${LOCAL_PATH}" ]; then
    TOTAL_SIZE="$(du -sh "${LOCAL_PATH}" 2>/dev/null | cut -f1)"
    TOTAL_FILES="$(find "${LOCAL_PATH}" -name "*.parquet" 2>/dev/null | wc -l | tr -d ' ')"
    echo ""
    echo "Lokalna baza danych: ${TOTAL_FILES} plików Parquet | Razem: ${TOTAL_SIZE}"
fi

echo "================================================================="
echo "Możesz teraz uruchomić analizy lub dashboard na Macu:"
echo "  python3 -m src.dashboard_server"
echo "================================================================="
