#!/usr/bin/env bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

if [ -f "venv/bin/python" ]; then
    PYTHON_EXEC="venv/bin/python"
elif [ -f ".venv/bin/python" ]; then
    PYTHON_EXEC=".venv/bin/python"
elif [ -f "/root/okx-collector/venv/bin/python" ]; then
    PYTHON_EXEC="/root/okx-collector/venv/bin/python"
elif [ -f "../venv/bin/python" ]; then
    PYTHON_EXEC="../venv/bin/python"
elif [ -f "../.venv/bin/python" ]; then
    PYTHON_EXEC="../.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
    PYTHON_EXEC="python3"
else
    echo "BŁĄD: Nie znaleziono interpretera Python."
    exit 1
fi

exec "${PYTHON_EXEC}" "${SCRIPT_DIR}/manage_pairs.py" "$@"
