"""In-memory LRU cache and in-flight request deduplication for the Analyzer API server."""

import gzip
import json
import logging
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional, Tuple

logger = logging.getLogger("analyzer.cache")


@dataclass(frozen=True)
class CacheKey:
    endpoint: str
    params: Tuple[Tuple[str, Any], ...]
    start_ms: int
    end_ms: int
    version: int


@dataclass
class CacheEntry:
    body: bytes
    body_gzip: bytes
    created_at: float
    ttl: Optional[float]
    size_bytes: int


class ApiCache:
    """Thread-safe LRU cache storing pre-serialized and pre-compressed JSON responses."""

    def __init__(self, max_entries: int = 128, max_bytes: int = 512 * 1024 * 1024):
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self._entries: OrderedDict[CacheKey, CacheEntry] = OrderedDict()
        self._total_bytes: int = 0
        self._hits: int = 0
        self._misses: int = 0
        self._lock = threading.Lock()
        self._inflight: Dict[CacheKey, threading.Event] = {}
        self._compute_slots = threading.BoundedSemaphore(4)

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "entries": len(self._entries),
                "bytes": self._total_bytes,
                "hits": self._hits,
                "misses": self._misses,
                "max_entries": self.max_entries,
                "max_bytes": self.max_bytes,
                "compute_slots": 4,
            }

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._total_bytes = 0

    def _evict_if_needed(self) -> None:
        while len(self._entries) > self.max_entries or (self._total_bytes > self.max_bytes and self._entries):
            _, entry = self._entries.popitem(last=False)
            self._total_bytes -= entry.size_bytes

    def get_or_compute(
        self,
        key: CacheKey,
        ttl: Optional[float],
        compute_fn: Callable[[], Tuple[bytes, bytes, Dict[str, Any]]],
    ) -> Tuple[bytes, bytes, bool, float]:
        """Returns (body, body_gzip, from_cache, duration_ms) with in-flight deduplication."""
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key)
            if entry is not None:
                if entry.ttl is None or (now - entry.created_at) < entry.ttl:
                    self._entries.move_to_end(key)
                    self._hits += 1
                    return entry.body, entry.body_gzip, True, 0.0
                removed = self._entries.pop(key)
                self._total_bytes -= removed.size_bytes

            evt = self._inflight.get(key)
            if evt is not None:
                is_leader = False
            else:
                is_leader = True
                evt = threading.Event()
                self._inflight[key] = evt

        if not is_leader:
            evt.wait(timeout=60.0)
            with self._lock:
                entry = self._entries.get(key)
                if entry is not None and (entry.ttl is None or (time.monotonic() - entry.created_at) < entry.ttl):
                    self._hits += 1
                    return entry.body, entry.body_gzip, True, 0.0

        started = time.perf_counter()
        self._compute_slots.acquire()
        try:
            with self._lock:
                entry = self._entries.get(key)
                if entry is not None and (entry.ttl is None or (time.monotonic() - entry.created_at) < entry.ttl):
                    self._hits += 1
                    return entry.body, entry.body_gzip, True, 0.0
            body, body_gzip, _ = compute_fn()
            compute_ms = (time.perf_counter() - started) * 1000.0

            entry_size = len(body) + len(body_gzip)
            with self._lock:
                self._misses += 1
                self._entries[key] = CacheEntry(
                    body=body,
                    body_gzip=body_gzip,
                    created_at=time.monotonic(),
                    ttl=ttl,
                    size_bytes=entry_size,
                )
                self._total_bytes += entry_size
                self._evict_if_needed()
            return body, body_gzip, False, compute_ms
        finally:
            self._compute_slots.release()
            if is_leader:
                with self._lock:
                    event = self._inflight.pop(key, None)
                if event is not None:
                    event.set()
