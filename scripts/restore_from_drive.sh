#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOCAL_PATH="${ROOT_DIR}/data"
SOURCE="$1"

if [ -z "${SOURCE}" ] || [ ! -d "${SOURCE}" ]; then
    echo "Użycie: ./scripts/restore_from_drive.sh <folder z backupem>"
    echo "Folder to pobrany z Google Drive katalog okx-collector-data (zawiera date=YYYY-MM-DD/stream=*.tar)."
    echo "Może to być też ścieżka z aplikacji Google Drive dla Maca, np.:"
    echo "  ./scripts/restore_from_drive.sh ~/Library/CloudStorage/GoogleDrive-*/Mój\\ dysk/okx-collector-data"
    exit 1
fi

mkdir -p "${LOCAL_PATH}"
RESTORED=0
SKIPPED=0
while IFS= read -r archive; do
    day_dir="$(basename "$(dirname "${archive}")")"
    stream="$(basename "${archive}" .tar)"
    target="${LOCAL_PATH}/${stream}/${day_dir}"
    if [ -d "${target}" ] && [ -n "$(ls -A "${target}" 2>/dev/null)" ] && [ "${FORCE:-0}" != "1" ]; then
        SKIPPED=$((SKIPPED + 1))
        continue
    fi
    tar -xf "${archive}" -C "${LOCAL_PATH}"
    RESTORED=$((RESTORED + 1))
    echo "Przywrócono ${stream}/${day_dir}"
done < <(find "${SOURCE}" -path '*date=*' -name 'stream=*.tar' | sort)

echo "Gotowe: przywrócono ${RESTORED} archiwów, pominięto ${SKIPPED} już obecnych lokalnie (nadpisanie: FORCE=1)."
