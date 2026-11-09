#!/usr/bin/env bash
set -e

echo "=== OKX Multi-Instrument Collector Server Setup ==="

INSTALL_DIR="/root/okx-collector"

sudo mkdir -p "${INSTALL_DIR}"
sudo mkdir -p "${INSTALL_DIR}/data"

cd "${INSTALL_DIR}"
if [ ! -d "venv" ] && [ ! -d ".venv" ]; then
    python3 -m venv venv
fi

VENV_BIN="venv/bin"
if [ -d ".venv/bin" ] && [ ! -d "venv/bin" ]; then
    VENV_BIN=".venv/bin"
fi

${VENV_BIN}/pip install --upgrade pip
${VENV_BIN}/pip install -r requirements.txt

if [ -f "manage_pairs.sh" ]; then
    chmod +x manage_pairs.sh
fi

if [ -f "okx-collector.logrotate" ]; then
    sudo cp okx-collector.logrotate /etc/logrotate.d/okx-collector
    sudo chmod 644 /etc/logrotate.d/okx-collector
fi

if [ -f "okx-collector.service" ]; then
    sudo cp okx-collector.service /etc/systemd/system/okx-collector.service
    sudo systemctl daemon-reload
    sudo systemctl enable okx-collector
    sudo systemctl restart okx-collector
    echo "=== OKX Collector Service Uruchomiony! ==="
    sudo systemctl status okx-collector --no-pager
else
    echo "=== Plik okx-collector.service nie został znaleziony w katalogu. ==="
fi
