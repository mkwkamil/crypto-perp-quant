#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR="${OKX_INSTALL_DIR:-/root/okx-collector}"
DATA_DIR="${OKX_DATA_DIR:-${INSTALL_DIR}/data}"
REMOTE_NAME="${OKX_BACKUP_REMOTE_NAME:-gdrive}"
REMOTE="${REMOTE_NAME}:${OKX_BACKUP_FOLDER:-okx-collector-data}"
BWLIMIT="${OKX_BACKUP_BWLIMIT:-40M}"
GRACE_MIN="${OKX_BACKUP_GRACE_MIN:-15}"
LEDGER="${DATA_DIR}/.cloud_backed_up"
STATUS_FILE="${DATA_DIR}/.cloud_backup_status.json"
LOCK_FILE="${DATA_DIR}/.cloud_backup.lock"
AUTH_FILE="${DATA_DIR}/.cloud_auth_utc"
TOKEN_LIFETIME_DAYS="${OKX_BACKUP_TOKEN_DAYS:-7}"
RCLONE_FLAGS=(--bwlimit "${BWLIMIT}" --drive-chunk-size 64M --retries 5 --low-level-retries 20 --stats 0)

log() {
    echo "$(date -u '+%Y-%m-%d %H:%M:%S') [cloud-backup] $*"
}

write_status() {
    local state="$1" message="$2"
    local days last auth_at age_days due_days
    days="$(grep -c . "${LEDGER}" 2>/dev/null || true)"
    last="$(sort "${LEDGER}" 2>/dev/null | tail -n 1 || true)"
    auth_at="$(cat "${AUTH_FILE}" 2>/dev/null || echo 0)"
    if [ "${auth_at}" -gt 0 ] 2>/dev/null; then
        age_days="$(awk -v n="$(date -u +%s)" -v a="${auth_at}" 'BEGIN { printf "%.1f", (n - a) / 86400 }')"
        due_days="$(awk -v n="$(date -u +%s)" -v a="${auth_at}" -v l="${TOKEN_LIFETIME_DAYS}" 'BEGIN { printf "%.1f", l - (n - a) / 86400 }')"
    else
        age_days="null"
        due_days="null"
    fi
    message="${message//\\/\\\\}"
    message="${message//\"/\\\"}"
    cat > "${STATUS_FILE}.tmp" <<EOF
{
  "state": "${state}",
  "message": "${message}",
  "remote": "${REMOTE}",
  "backed_up_days": ${days:-0},
  "last_backed_up_date": "${last}",
  "auth_age_days": ${age_days},
  "reauth_due_in_days": ${due_days},
  "last_run_utc": "$(date -u '+%Y-%m-%d %H:%M:%S UTC')"
}
EOF
    mv "${STATUS_FILE}.tmp" "${STATUS_FILE}"
}

install_rclone() {
    if command -v rclone >/dev/null 2>&1; then
        return
    fi
    log "Instaluję rclone..."
    if ! command -v unzip >/dev/null 2>&1; then
        apt-get update -qq && apt-get install -y -qq unzip curl
    fi
    curl -fsSL https://rclone.org/install.sh | bash
}

extract_token() {
    python3 - "$1" <<'PYEOF'
import base64
import json
import sys

blob = sys.argv[1].strip()


def decode(text):
    if text.startswith("{"):
        return json.loads(text)
    padded = text + "=" * (-len(text) % 4)
    for fn in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            return json.loads(fn(padded))
        except Exception:
            continue
    raise SystemExit("Nie rozpoznano formatu tokenu z rclone authorize")


data = decode(blob)
while isinstance(data, dict) and "access_token" not in data and "token" in data:
    inner = data["token"]
    data = json.loads(inner) if isinstance(inner, str) else inner
if not isinstance(data, dict) or "refresh_token" not in data:
    raise SystemExit("Token nie zawiera refresh_token - autoryzacja nieudana")
print(json.dumps(data))
PYEOF
}

setup() {
    install_rclone
    echo "================================================================="
    echo "KONFIGURACJA BACKUPU SERWER -> GOOGLE DRIVE"
    echo "Potrzebujesz Client ID i Client secret (typ: Desktop app) z Google Cloud Console."
    echo "================================================================="
    local client_id="" client_secret="" output blob token
    if [ "${1:-}" != "--new" ] && rclone listremotes 2>/dev/null | grep -qx "${REMOTE_NAME}:"; then
        client_id="$(rclone config show "${REMOTE_NAME}" 2>/dev/null | sed -n 's/^client_id *= *//p')"
        client_secret="$(rclone config show "${REMOTE_NAME}" 2>/dev/null | sed -n 's/^client_secret *= *//p')"
        if [ -n "${client_id}" ] && [ -n "${client_secret}" ]; then
            echo "Odnawiam logowanie z zapisanym Client ID (nowe dane: ./setup_cloud_backup.sh --new)."
        fi
    fi
    if [ -z "${client_id}" ] || [ -z "${client_secret}" ]; then
        read -r -p "Client ID: " client_id
        read -r -p "Client secret: " client_secret
    fi
    if [ -z "${client_id}" ] || [ -z "${client_secret}" ]; then
        echo "Brak Client ID / secret."
        exit 1
    fi
    echo ""
    echo "Za chwilę pojawi się link http://127.0.0.1:53682/auth?... - otwórz go w przeglądarce na Macu"
    echo "(tunel SSH przekieruje odpowiedź Google na serwer). Zaloguj się kontem z 5 TB i zaakceptuj."
    echo ""
    output="$(rclone authorize drive "${client_id}" "${client_secret}" --drive-scope drive.file --auth-no-open-browser 2>&1 | tee >(sed -u '/--->/,/<---End paste/d' > /dev/tty))"
    blob="$(printf '%s\n' "${output}" | sed -n '/--->/,/<---End paste/p' | sed '1d;$d' | tr -d '\r\n ')"
    if [ -z "${blob}" ]; then
        echo "Nie otrzymano tokenu z rclone authorize."
        exit 1
    fi
    token="$(extract_token "${blob}")"
    rclone config delete "${REMOTE_NAME}" >/dev/null 2>&1 || true
    rclone config create "${REMOTE_NAME}" drive \
        scope=drive.file \
        client_id="${client_id}" \
        client_secret="${client_secret}" \
        token="${token}" \
        --non-interactive >/dev/null
    rclone mkdir "${REMOTE}"
    echo "test $(date -u)" | rclone rcat "${REMOTE}/.connection_test"
    rclone deletefile "${REMOTE}/.connection_test"
    date -u +%s > "${AUTH_FILE}"
    write_status "AUTHORIZED" "login renewed"
    echo ""
    echo "Połączenie z Google Drive działa. Folder: ${REMOTE}"
    echo "Aplikacja w trybie testowym: odnów logowanie przed $(date -u -d "+${TOKEN_LIFETIME_DAYS} days" '+%Y-%m-%d %H:%M UTC') (./setup_cloud_backup.sh)."
    if command -v systemctl >/dev/null 2>&1 && [ -f /etc/systemd/system/okx-cloud-backup.timer ]; then
        systemctl enable --now okx-cloud-backup.timer >/dev/null
        systemctl start --no-block okx-cloud-backup.service
        echo "Pierwszy backup wystartował w tle. Podgląd: tail -f /var/log/okx-cloud-backup.log"
    fi
}

tar_day() {
    local rel="$1"
    tar -C "${DATA_DIR}" --sort=name --exclude='.*.tmp' -cf - "${rel}"
}

backup_day() {
    local day="$1" ok=1 dir stream rel object local_md5 remote_md5
    for dir in "${DATA_DIR}"/stream=*/date="${day}"; do
        [ -d "${dir}" ] || continue
        stream="$(basename "$(dirname "${dir}")")"
        rel="${stream}/date=${day}"
        object="${REMOTE}/date=${day}/${stream}.tar"
        local_md5="$(tar_day "${rel}" | md5sum | cut -d' ' -f1)"
        remote_md5="$(rclone md5sum "${object}" 2>/dev/null | cut -d' ' -f1 || true)"
        if [ "${local_md5}" != "${remote_md5}" ]; then
            log "Wysyłam ${object} ($(du -sh "${dir}" | cut -f1))"
            if ! tar_day "${rel}" | rclone rcat "${RCLONE_FLAGS[@]}" "${object}"; then
                log "BŁĄD wysyłania ${object}"
                ok=0
                continue
            fi
            remote_md5="$(rclone md5sum "${object}" 2>/dev/null | cut -d' ' -f1 || true)"
        fi
        if [ "${local_md5}" != "${remote_md5}" ]; then
            log "BŁĄD weryfikacji MD5 ${object} (lokalnie ${local_md5}, w chmurze ${remote_md5:-brak})"
            ok=0
        fi
    done
    if [ "${ok}" = "1" ]; then
        echo "${day}" >> "${LEDGER}"
        log "Dzień ${day} w całości zapisany i zweryfikowany w Google Drive."
        return 0
    fi
    return 1
}

run_backup() {
    exec 9>"${LOCK_FILE}"
    if ! flock -n 9; then
        log "Backup już trwa, pomijam."
        exit 0
    fi
    if ! command -v rclone >/dev/null 2>&1 || ! rclone listremotes 2>/dev/null | grep -qx "${REMOTE_NAME}:"; then
        log "Google Drive nie jest skonfigurowany. Uruchom na Macu: ./setup_cloud_backup.sh"
        write_status "NOT_CONFIGURED" "rclone remote ${REMOTE_NAME} missing"
        exit 1
    fi
    local probe
    if ! probe="$(rclone lsf "${REMOTE_NAME}:" --max-depth 1 2>&1)"; then
        if printf '%s' "${probe}" | grep -qiE 'invalid_grant|token|unauthorized|401'; then
            log "Token Google wygasł. Uruchom na Macu: ./setup_cloud_backup.sh (dane czekają bezpiecznie na serwerze)."
            write_status "TOKEN_EXPIRED" "run ./setup_cloud_backup.sh on the Mac"
        else
            log "Brak połączenia z Google Drive: ${probe}"
            write_status "ERROR" "drive unreachable, retry next run"
        fi
        exit 1
    fi
    touch "${LEDGER}"
    local cutoff day failed=0 done_now=0
    cutoff="$(date -u -d "-${GRACE_MIN} minutes" '+%Y-%m-%d')"
    write_status "RUNNING" "backup in progress"
    while IFS= read -r day; do
        [ -n "${day}" ] || continue
        [[ "${day}" < "${cutoff}" ]] || continue
        grep -qx "${day}" "${LEDGER}" && continue
        if backup_day "${day}"; then
            done_now=$((done_now + 1))
        else
            failed=$((failed + 1))
        fi
    done < <(find "${DATA_DIR}" -mindepth 2 -maxdepth 2 -type d -path '*/stream=*/date=*' -printf '%f\n' | sed 's/^date=//' | sort -u)
    if [ "${failed}" -gt 0 ]; then
        write_status "ERROR" "${failed} day(s) failed, retry next run"
        exit 1
    fi
    write_status "OK" "${done_now} new day(s) uploaded"
    log "Gotowe. Nowych dni: ${done_now}."
}

case "${1:-run}" in
    setup) setup "${2:-}" ;;
    run) run_backup ;;
    *) echo "Użycie: $0 [run|setup]"; exit 1 ;;
esac
