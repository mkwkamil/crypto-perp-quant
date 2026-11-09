import json
import logging
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("OKXCollector.Alerts")

REPEAT_SEC = 6 * 3600
DATA_STALL_SEC = 180.0
BACKUP_STALE_SEC = 3 * 3600
REAUTH_WARN_DAYS = 1.5
DAILY_REPORT_HOUR_UTC = 6


def _fmt_gb(value: Any) -> str:
    return "?" if value is None else f"{value:.2f} GB"


class TelegramAlerter:
    """Telegram notifications: persistent-condition alarms with recovery notices plus a daily report."""

    def __init__(self, config_path: Path, state_path: Path, server_label: str = "OKX collector"):
        self.config_path = config_path
        self.state_path = state_path
        self.server_label = server_label
        self._config_mtime: Optional[int] = None
        self._token: Optional[str] = None
        self._chat_id: Optional[str] = None
        self._bad_since: Dict[str, float] = {}
        self._alerted_at: Dict[str, float] = {}
        self._seen_lost: set = set()
        self._last_counters: Dict[str, int] = {}
        self._state = self._load_state()

    @property
    def enabled(self) -> bool:
        self._reload_config()
        return bool(self._token and self._chat_id)

    def _reload_config(self) -> None:
        try:
            mtime = self.config_path.stat().st_mtime_ns
        except OSError:
            self._token = self._chat_id = None
            self._config_mtime = None
            return
        if mtime == self._config_mtime:
            return
        self._config_mtime = mtime
        values: Dict[str, str] = {}
        try:
            for line in self.config_path.read_text(encoding="utf-8").splitlines():
                if "=" in line and not line.lstrip().startswith(("#", ";")):
                    key, val = line.split("=", 1)
                    values[key.strip()] = val.strip().strip('"').strip("'")
        except OSError as exc:
            logger.warning(f"Alerts config unreadable: {exc}")
        self._token = values.get("TELEGRAM_BOT_TOKEN") or None
        self._chat_id = values.get("TELEGRAM_CHAT_ID") or None
        if self._token and self._chat_id:
            logger.info("[ALERTS] Telegram alerts enabled.")

    def _load_state(self) -> Dict[str, Any]:
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    def _save_state(self) -> None:
        try:
            tmp = self.state_path.with_name(f"{self.state_path.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._state, f)
            os.replace(tmp, self.state_path)
        except OSError as exc:
            logger.debug(f"Alerts state write notice: {exc}")

    def send(self, text: str) -> bool:
        """Blocking send; call from a worker thread."""
        if not self.enabled:
            return False
        body = urllib.parse.urlencode({
            "chat_id": self._chat_id,
            "text": f"[{self.server_label}]\n{text}",
            "disable_web_page_preview": "true",
        }).encode()
        url = f"https://api.telegram.org/bot{self._token}/sendMessage"
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=15) as resp:
                return json.loads(resp.read()).get("ok", False)
        except Exception as exc:
            logger.warning(f"[ALERTS] Telegram send failed: {exc}")
            return False

    def _conditions(self, s: Dict[str, Any]) -> List[Tuple[str, bool, float, str, str]]:
        """(key, is_bad, grace_sec, alarm_text, recovery_text)."""
        conds: List[Tuple[str, bool, float, str, str]] = []
        ages = s.get("last_data_age_sec") or {}
        stale = sorted(k for k, v in ages.items() if v is None or v > DATA_STALL_SEC)
        warmed_up = (s.get("uptime_sec") or 0) > 300
        conds.append((
            "okx_data",
            warmed_up and bool(stale),
            0.0,
            f"ALARM: brak danych z OKX dla: {', '.join(stale)} (WebSocket {'połączony' if s.get('ws_connected') else 'ROZŁĄCZONY'}).",
            "OK: dane z OKX znowu płyną.",
        ))
        for name, v in (s.get("external_venues") or {}).items():
            age = v.get("last_msg_age_sec")
            bad = warmed_up and (age is None or age > DATA_STALL_SEC)
            last_err = (v.get("recent_errors") or ["brak"])[-1]
            conds.append((
                f"venue_{name}",
                bad,
                0.0,
                f"ALARM: brak danych z {name.capitalize()} od {age if age is not None else '?'} s. Ostatni błąd: {last_err}",
                f"OK: dane z {name.capitalize()} znowu płyną.",
            ))
        free = s.get("disk_free_gb")
        min_free = s.get("min_free_gb") or 0.0
        conds.append((
            "disk",
            free is not None and free < min_free + 3.0,
            0.0,
            f"ALARM: mało miejsca na serwerze: {_fmt_gb(free)} wolne, bez kopii {_fmt_gb(s.get('unprotected_gb'))}. "
            f"Sprawdź backup lub uruchom ./sync_data.sh.",
            f"OK: miejsce na dysku w normie ({_fmt_gb(free)}).",
        ))
        cb = s.get("cloud_backup") or {}
        cb_state = cb.get("state", "NOT_CONFIGURED")
        last_run = cb.get("last_run_utc")
        stale_run = False
        if last_run:
            try:
                run_ts = datetime.strptime(last_run, "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc).timestamp()
                stale_run = time.time() - run_ts > BACKUP_STALE_SEC
            except ValueError:
                stale_run = False
        backup_bad = cb_state in ("ERROR", "TOKEN_EXPIRED", "NOT_CONFIGURED") or stale_run
        hint = "Uruchom na Macu: ./setup_cloud_backup.sh" if cb_state in ("TOKEN_EXPIRED", "NOT_CONFIGURED") else "Log: /var/log/okx-cloud-backup.log"
        conds.append((
            "backup",
            backup_bad,
            2 * 3600.0,
            f"ALARM: backup do Google Drive nie działa (stan {cb_state}, ostatnio {last_run or 'nigdy'}). {hint}",
            "OK: backup do Google Drive znowu działa.",
        ))
        due = s.get("cloud_reauth_due_days")
        conds.append((
            "reauth",
            due is not None and due < REAUTH_WARN_DAYS,
            0.0,
            f"PRZYPOMNIENIE: logowanie Google Drive wygasa za {max(due or 0, 0):.1f} dnia. Uruchom na Macu: "
            f"cd ~/PycharmProjects/OKX-agent && ./setup_cloud_backup.sh",
            "OK: logowanie Google Drive odnowione.",
        ))
        day_gb = s.get("last_full_day_gb") or 0.0
        unprotected = s.get("unprotected_gb") or 0.0
        conds.append((
            "backlog",
            day_gb > 0 and unprotected > 2.5 * day_gb,
            0.0,
            f"ALARM: {_fmt_gb(unprotected)} danych na serwerze nie ma żadnej kopii (Mac ani Google Drive).",
            "OK: zaległości w backupie nadrobione.",
        ))
        return conds

    def evaluate(self, s: Dict[str, Any]) -> List[str]:
        messages: List[str] = []
        now = time.time()
        for key, bad, grace, alarm, recovery in self._conditions(s):
            if bad:
                since = self._bad_since.setdefault(key, now)
                if now - since < grace:
                    continue
                if now - self._alerted_at.get(key, 0.0) >= REPEAT_SEC:
                    self._alerted_at[key] = now
                    messages.append(alarm)
            else:
                self._bad_since.pop(key, None)
                if self._alerted_at.pop(key, None) is not None:
                    messages.append(recovery)

        for date_str in s.get("lost_unsynced_partitions") or []:
            if date_str not in self._seen_lost:
                self._seen_lost.add(date_str)
                messages.append(f"ALARM: usunięto dzień {date_str} bez kopii (brak miejsca na dysku). Te dane są stracone.")

        storage = s.get("storage") or {}
        for kind in ("dropped_records", "failed_records"):
            total = sum((storage.get(kind) or {}).values())
            if total > self._last_counters.get(kind, 0):
                messages.append(f"ALARM: zapis Parquet - {kind} = {total} (szczegóły w /var/log/okx-collector.log).")
            self._last_counters[kind] = total

        today = datetime.now(timezone.utc)
        if today.hour >= DAILY_REPORT_HOUR_UTC and self._state.get("last_report") != today.strftime("%Y-%m-%d"):
            self._state["last_report"] = today.strftime("%Y-%m-%d")
            self._save_state()
            messages.append(self.daily_report(s))
        return messages

    @staticmethod
    def daily_report(s: Dict[str, Any]) -> str:
        cb = s.get("cloud_backup") or {}
        venues = s.get("external_venues") or {}
        venue_line = ", ".join(
            f"{n}: {'OK' if (v.get('last_msg_age_sec') or 1e9) < DATA_STALL_SEC else 'BRAK'} ({v.get('reconnects', 0)} reconn.)"
            for n, v in venues.items()
        ) or "wyłączone"
        okx_ok = all(v is not None and v < DATA_STALL_SEC for v in (s.get("last_data_age_sec") or {}).values())
        due = s.get("cloud_reauth_due_days")
        return "\n".join([
            "Raport dzienny",
            f"Działa od: {s.get('uptime_human')} | OKX: {'OK' if okx_ok else 'PROBLEM'} ({s.get('reconnect_count')} reconn., {s.get('resync_count')} resync)",
            f"Inne giełdy: {venue_line}",
            f"Wczoraj zapisano: {_fmt_gb(s.get('last_full_day_gb'))} | dane na serwerze: {_fmt_gb(s.get('data_dir_size_gb'))}",
            f"Dysk wolny: {_fmt_gb(s.get('disk_free_gb'))} | bez kopii: {_fmt_gb(s.get('unprotected_gb'))}",
            f"Google Drive: {cb.get('state', 'NIESKONFIGUROWANY')}, dni w chmurze: {s.get('cloud_backed_days')} (do {s.get('cloud_backed_through')})",
            f"Mac zsynchronizowany do: {s.get('synced_through') or 'nigdy'}",
            f"Logowanie Google ważne jeszcze: {'?' if due is None else f'{due:.1f} dni'}",
        ])
