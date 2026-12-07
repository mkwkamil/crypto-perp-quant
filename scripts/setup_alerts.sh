#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST_FILE="${ROOT_DIR}/.collector_host"
INSTALL_DIR="${OKX_INSTALL_DIR:-/root/okx-collector}"

if [ -n "$1" ]; then
    SERVER_IP="$1"
elif [ -f "${HOST_FILE}" ]; then
    SERVER_IP="$(tr -d '[:space:]' < "${HOST_FILE}")"
else
    echo "Użycie: ./scripts/setup_alerts.sh <IP_SERWERA>"
    exit 1
fi

echo "================================================================="
echo "ALERTY TELEGRAM DLA KOLEKTORA"
echo "1. W Telegramie otwórz @BotFather, wyślij /newbot i nadaj nazwę."
echo "2. Skopiuj token bota (wygląda jak 123456789:AAH...)."
echo "================================================================="
read -r -s -p "Token bota (nie będzie widoczny): " BOT_TOKEN
echo ""
if [ -z "${BOT_TOKEN}" ]; then
    echo "Brak tokenu."
    exit 1
fi

BOT_NAME="$(curl -fsS "https://api.telegram.org/bot${BOT_TOKEN}/getMe" | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['result']['username'] if d.get('ok') else '')" 2>/dev/null || true)"
if [ -z "${BOT_NAME}" ]; then
    echo "Telegram nie rozpoznał tego tokenu. Sprawdź, czy skopiowałeś go w całości."
    exit 1
fi

echo "Bot: @${BOT_NAME}"
echo "Teraz w Telegramie otwórz https://t.me/${BOT_NAME}, kliknij START (albo wyślij dowolną wiadomość)."
echo "Czekam na wiadomość (do 3 minut)..."

CHAT_ID=""
for _ in $(seq 1 60); do
    CHAT_ID="$(curl -fsS "https://api.telegram.org/bot${BOT_TOKEN}/getUpdates" | python3 -c "
import json, sys
d = json.load(sys.stdin)
ids = [u.get('message', {}).get('chat', {}).get('id') for u in d.get('result', [])]
ids = [i for i in ids if i is not None]
print(ids[-1] if ids else '')
" 2>/dev/null || true)"
    if [ -n "${CHAT_ID}" ]; then
        break
    fi
    sleep 3
done

if [ -z "${CHAT_ID}" ]; then
    echo "Nie otrzymałem wiadomości od Ciebie. Wyślij coś do @${BOT_NAME} i uruchom skrypt ponownie."
    exit 1
fi
echo "Znaleziono czat (id ${CHAT_ID}). Zapisuję konfigurację na serwerze..."

printf 'TELEGRAM_BOT_TOKEN=%s\nTELEGRAM_CHAT_ID=%s\n' "${BOT_TOKEN}" "${CHAT_ID}" | ssh "root@${SERVER_IP}" \
    "umask 077 && cat > '${INSTALL_DIR}/.alerts.env.tmp' && mv '${INSTALL_DIR}/.alerts.env.tmp' '${INSTALL_DIR}/.alerts.env'"

ssh "root@${SERVER_IP}" "cd '${INSTALL_DIR}' && venv/bin/python -c \"
import sys
from pathlib import Path
from src.alerts import TelegramAlerter
ok = TelegramAlerter(Path('.alerts.env'), Path('/tmp/okx_alerts_test.json')).send('TEST: alerty z serwera działają. Raport dzienny przychodzi ok. 7:00 (zimą) / 8:00 (latem) czasu polskiego.')
sys.exit(0 if ok else 1)
\""

echo ""
echo "Gotowe. Na Telegramie powinna być wiadomość testowa wysłana z serwera."
echo "Kolektor wczyta konfigurację sam (bez restartu) w ciągu minuty."
