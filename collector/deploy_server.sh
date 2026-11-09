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

if [ -f "cloud_backup.sh" ]; then
    chmod +x cloud_backup.sh
    if ! command -v rclone >/dev/null 2>&1; then
        if ! command -v unzip >/dev/null 2>&1; then
            sudo apt-get update -qq && sudo apt-get install -y -qq unzip curl
        fi
        curl -fsSL https://rclone.org/install.sh | sudo bash
    fi
    sudo cp okx-cloud-backup.service /etc/systemd/system/okx-cloud-backup.service
    sudo cp okx-cloud-backup.timer /etc/systemd/system/okx-cloud-backup.timer
    sudo systemctl daemon-reload
    sudo systemctl enable --now okx-cloud-backup.timer
    if ! rclone listremotes 2>/dev/null | grep -qx "gdrive:"; then
        echo "=== Backup do Google Drive nie jest jeszcze skonfigurowany: uruchom na Macu ./setup_cloud_backup.sh ==="
    fi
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
