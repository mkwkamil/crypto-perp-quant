#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST_FILE="${ROOT_DIR}/.collector_host"
INSTALL_DIR="${OKX_INSTALL_DIR:-/root/okx-collector}"

SETUP_FLAG=""
if [ "$1" = "--new" ]; then
    SETUP_FLAG="--new"
    shift
fi

if [ -n "$1" ]; then
    SERVER_IP="$1"
elif [ -f "${HOST_FILE}" ]; then
    SERVER_IP="$(tr -d '[:space:]' < "${HOST_FILE}")"
else
    echo "Użycie: ./scripts/setup_cloud_backup.sh <IP_SERWERA>"
    exit 1
fi

if lsof -nP -iTCP:53682 -sTCP:LISTEN >/dev/null 2>&1; then
    echo "Port 53682 na Macu jest zajęty. Zamknij proces, który go używa, i spróbuj ponownie."
    exit 1
fi

echo "================================================================="
echo "Backup danych: serwer ${SERVER_IP} -> Google Drive (bez udziału Maca)."
echo "Mac służy tylko do jednorazowego zalogowania w przeglądarce przez tunel SSH."
echo "Token Google zostaje wyłącznie na serwerze."
echo "================================================================="

ssh -t -o ExitOnForwardFailure=yes -L 53682:127.0.0.1:53682 "root@${SERVER_IP}" "cd '${INSTALL_DIR}' && ./cloud_backup.sh setup ${SETUP_FLAG}"
