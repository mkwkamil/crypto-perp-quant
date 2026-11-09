import fcntl
import json
import os
from pathlib import Path
import signal
import time
from typing import Any, Dict, Optional, Tuple


class CollectorLockError(Exception):
    pass


class CollectorLock:
    def __init__(self, lock_path: Path):
        self.lock_path = lock_path
        self._fd: Optional[int] = None

    def acquire(self, metadata: Optional[Dict[str, Any]] = None) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o666)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError, OSError):
            os.close(fd)
            return False

        self._fd = fd
        payload = metadata or {}
        payload.setdefault("pid", os.getpid())
        payload.setdefault("start_ts", int(time.time()))

        try:
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, json.dumps(payload).encode("utf-8"))
            os.fsync(fd)
        except OSError:
            pass

        return True

    def release(self) -> None:
        """Releases the lock but keeps the file, so every process always locks the same inode."""
        if self._fd is not None:
            try:
                os.ftruncate(self._fd, 0)
            except OSError:
                pass
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

    @classmethod
    def get_status(cls, lock_path: Path) -> Tuple[bool, Dict[str, Any]]:
        if not lock_path.exists():
            return False, {}

        try:
            fd = os.open(str(lock_path), os.O_RDWR, 0o666)
        except OSError:
            return False, {}

        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
                return False, {}
            except (BlockingIOError, OSError):
                pass

            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, 4096).decode("utf-8", errors="ignore")
            os.close(fd)
            info = json.loads(raw) if raw else {}
            pid = info.get("pid")
            if pid:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return False, {}
                except OSError:
                    pass
            return True, info
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            return False, {}

    @classmethod
    def stop_active_collector(cls, lock_path: Path, timeout_sec: float = 30.0) -> bool:
        """Sends SIGTERM and escalates to SIGKILL only after ``timeout_sec``; keep it long enough for the final Parquet flush."""
        is_running, info = cls.get_status(lock_path)
        if not is_running:
            return True
        pid = info.get("pid")
        if not pid:
            return False
        try:
            os.kill(pid, signal.SIGTERM)
        except (OSError, ProcessLookupError):
            return True

        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            time.sleep(0.1)
            running, _ = cls.get_status(lock_path)
            if not running:
                return True

        try:
            os.kill(pid, signal.SIGKILL)
        except (OSError, ProcessLookupError):
            pass
        return True
