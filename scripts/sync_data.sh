#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

HOST_FILE="${ROOT_DIR}/.collector_host"
LOCAL_PATH="${ROOT_DIR}/data/"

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
    echo "Użycie: ./scripts/sync_data.sh <IP_SERWERA> [ścieżka_zdalna]"
    echo "Przykład: ./scripts/sync_data.sh 159.69.123.45"
    echo "Po pierwszym uruchomieniu adres IP zostanie zapamiętany w .collector_host"
    echo "================================================================="
    exit 1
fi

REMOTE_PATH="${2:-/root/okx-collector/data/}"
REMOTE_DIR="${REMOTE_PATH%/}"
SYNC_MARKER=".synced_through"
SYNCED_THROUGH_NEW="$(python3 -c "from datetime import datetime, timedelta, timezone; print((datetime.now(timezone.utc) - timedelta(days=1, minutes=10)).strftime('%Y-%m-%d'))")"

echo "================================================================="
echo "SYNCHRONIZACJA DANYCH RYNKOWYCH OKX"
echo "Serwer zdalny: root@${SERVER_IP}:${REMOTE_PATH}"
echo "Folder lokalny: ${LOCAL_PATH}"
echo "================================================================="

mkdir -p "${LOCAL_PATH}"

SKIP_ARGS=()
if [ "${SYNC_ALL:-0}" != "1" ]; then
    REMOTE_INFO="$(ssh "root@${SERVER_IP}" "cat '${REMOTE_DIR}/${SYNC_MARKER}' 2>/dev/null; echo '---'; ls -d '${REMOTE_DIR}'/stream=*/date=* 2>/dev/null | sed 's#.*/date=##' | sort -u" || true)"
    SYNCED_THROUGH_OLD="$(printf '%s\n' "${REMOTE_INFO}" | sed -n '1{/^---$/d;p;}' | tr -d '[:space:]')"
    if [ -n "${SYNCED_THROUGH_OLD}" ]; then
        SKIPPED=0
        while IFS= read -r day; do
            if [ -n "${day}" ] && [[ ! "${day}" > "${SYNCED_THROUGH_OLD}" ]]; then
                SKIP_ARGS+=("--exclude=date=${day}/")
                SKIPPED=$((SKIPPED + 1))
            fi
        done < <(printf '%s\n' "${REMOTE_INFO}" | sed '1,/^---$/d')
        echo "Pomijam ${SKIPPED} dni już zsynchronizowanych wcześniej (do ${SYNCED_THROUGH_OLD} włącznie)."
        echo "Pełna synchronizacja: SYNC_ALL=1 ./scripts/sync_data.sh"
    fi
fi

if [ -x /opt/homebrew/bin/rsync ]; then
    RSYNC_BIN="/opt/homebrew/bin/rsync"
elif [ -x /usr/local/bin/rsync ]; then
    RSYNC_BIN="/usr/local/bin/rsync"
else
    RSYNC_BIN="rsync"
fi

MAX_ATTEMPTS=5
ATTEMPT=1
SYNC_OK=0
while [ "${ATTEMPT}" -le "${MAX_ATTEMPTS}" ]; do
    echo "Próba synchronizacji ${ATTEMPT}/${MAX_ATTEMPTS} (${RSYNC_BIN})..."
    if "${RSYNC_BIN}" -av --progress --timeout=60 \
        -e "ssh -o ServerAliveInterval=15 -o ServerAliveCountMax=3 -o TCPKeepAlive=yes" \
        "${SKIP_ARGS[@]}" \
        --include="instruments.json" \
        --include=".collector_status.json" \
        --include="stream=*/" \
        --include="stream=*/**" \
        --include="*.parquet" \
        --exclude="*" \
        "root@${SERVER_IP}:${REMOTE_PATH}" "${LOCAL_PATH}"; then
        SYNC_OK=1
        break
    else
        RC=$?
        if [ "${RC}" -eq 24 ]; then
            SYNC_OK=1
            break
        fi
        echo "UWAGA: rsync zakończył się kodem ${RC}. Ponawiam za 3s..."
        ATTEMPT=$((ATTEMPT + 1))
        sleep 3
    fi
done

if [ "${SYNC_OK}" -ne 1 ]; then
    echo "BŁĄD: Synchronizacja nie powiodła się po ${MAX_ATTEMPTS} próbach."
    exit 1
fi

if ssh "root@${SERVER_IP}" "printf '%s\n' '${SYNCED_THROUGH_NEW}' > '${REMOTE_DIR}/${SYNC_MARKER}.tmp' && mv '${REMOTE_DIR}/${SYNC_MARKER}.tmp' '${REMOTE_DIR}/${SYNC_MARKER}'"; then
    echo "Serwer oznaczony: dane do ${SYNCED_THROUGH_NEW} (UTC) są bezpieczne na Macu i mogą zostać usunięte z serwera, gdy zabraknie miejsca."
else
    echo "UWAGA: nie udało się zapisać znacznika ${SYNC_MARKER} na serwerze. Kolektor nie zwolni miejsca automatycznie."
fi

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
    print(f\"Wolne na dysku:    {d.get('disk_free_gb')} GB (dane na serwerze: {d.get('data_dir_size_gb')} GB)\")
    print(f\"Przyrost dzienny:  {d.get('last_full_day_gb')} GB/dzień | miejsca na ok. {d.get('est_days_until_full')} dni\")
    print(f\"Niezsynchr. dane:  {d.get('unsynced_gb')} GB (znacznik synchronizacji: {d.get('synced_through')})\")
    cb = d.get('cloud_backup') or {}
    print(f\"Google Drive:      {cb.get('state', 'NIESKONFIGUROWANY')} | dni w chmurze: {d.get('cloud_backed_days')} (do {d.get('cloud_backed_through')}) | ostatnio: {cb.get('last_run_utc')}\")
    print(f\"Bez żadnej kopii:  {d.get('unprotected_gb')} GB\")
    due = cb.get('reauth_due_in_days')
    if cb.get('state') == 'TOKEN_EXPIRED' or (due is not None and due <= 0):
        print('!!! LOGOWANIE GOOGLE WYGASŁO - backup do chmury stoi. Uruchom: ./scripts/setup_cloud_backup.sh')
    elif due is not None and due <= 2:
        print(f'!!! Za {due} dni wygaśnie logowanie Google - odnów teraz: ./scripts/setup_cloud_backup.sh')
    elif due is not None:
        print(f'Logowanie Google:  ważne jeszcze ok. {due} dni')
    if d.get('lost_unsynced_partitions'):
        print(f\"!!! UTRACONE dni (brak miejsca przed synchronizacją): {d.get('lost_unsynced_partitions')}\")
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
echo "Możesz teraz uruchomić analizy na Macu:"
echo "  ./.venv/bin/python -m analyzer coverage"
echo "  ./.venv/bin/python -m analyzer venues --inst BTC --start 24h"
echo "  ./.venv/bin/python -m analyzer bars --inst BTC --interval 5m --start 6h"
echo "================================================================="
