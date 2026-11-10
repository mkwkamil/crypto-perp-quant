"""File-level catalog of the Hive-partitioned collector output (``stream=X/date=D/*.parquet``).

The collector names every file ``okx_<stream>_<flush_ms>_<seq>.parquet`` and flushes at most a
minute after the newest buffered record, so a time range maps to a narrow set of files without
opening them. Directory listings and parquet footers are cached and invalidated by mtime.
"""

import logging
import re
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

import polars as pl

from .config import DATA_DIR, STREAMS, StreamSpec, fmt_ms

logger = logging.getLogger("analyzer.catalog")

_FLUSH_RE = re.compile(r"_(\d{13})_\d+\.parquet$")
_CLOCK_SKEW_MS = 60_000


class NoDataError(RuntimeError):
    """Raised when a requested stream or range has no data on disk."""


@dataclass(frozen=True)
class TimeRange:
    """Half-open UTC interval ``[start_ms, end_ms)`` in epoch milliseconds."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if self.end_ms <= self.start_ms:
            raise ValueError(f"Empty time range {fmt_ms(self.start_ms)} .. {fmt_ms(self.end_ms)}")

    @property
    def duration_ms(self) -> int:
        return self.end_ms - self.start_ms

    def align(self, every_ms: int) -> "TimeRange":
        """Expand to whole bars of ``every_ms`` (epoch aligned)."""
        start = self.start_ms - self.start_ms % every_ms
        end = self.end_ms if self.end_ms % every_ms == 0 else self.end_ms + every_ms - self.end_ms % every_ms
        return TimeRange(start, end)

    def __str__(self) -> str:
        return f"{fmt_ms(self.start_ms)} .. {fmt_ms(self.end_ms)}"


@dataclass(frozen=True)
class DataFile:
    path: str
    flush_ms: Optional[int]
    date: str


def _partition_date(name: str) -> Optional[str]:
    return name[5:] if name.startswith("date=") else None


def _date_of(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def _dates_between(start_ms: int, end_ms: int) -> List[str]:
    day = datetime.fromtimestamp(start_ms / 1000, tz=timezone.utc).date()
    last = datetime.fromtimestamp(end_ms / 1000, tz=timezone.utc).date()
    out = []
    while day <= last:
        out.append(day.isoformat())
        day += timedelta(days=1)
    return out


class DataCatalog:
    """Locates, prunes and lazily scans parquet files for each collector stream."""

    def __init__(self, data_dir: Path = DATA_DIR):
        self.data_dir = Path(data_dir)
        self._lock = threading.Lock()
        self._listing: Dict[Tuple[str, str], Tuple[int, List[DataFile]]] = {}
        self._schemas: Dict[str, Dict[str, pl.DataType]] = {}

    def spec(self, stream: str) -> StreamSpec:
        if stream not in STREAMS:
            raise KeyError(f"Unknown stream '{stream}'. Known: {', '.join(STREAMS)}")
        return STREAMS[stream]

    def stream_dir(self, stream: str) -> Path:
        return self.data_dir / f"stream={stream}"

    def dates(self, stream: str) -> List[str]:
        root = self.stream_dir(stream)
        if not root.is_dir():
            return []
        return sorted(d for d in (_partition_date(p.name) for p in root.iterdir() if p.is_dir()) if d)

    def _partition(self, stream: str, date: str) -> List[DataFile]:
        folder = self.stream_dir(stream) / f"date={date}"
        try:
            mtime = folder.stat().st_mtime_ns
        except FileNotFoundError:
            return []
        key = (stream, date)
        with self._lock:
            cached = self._listing.get(key)
            if cached and cached[0] == mtime:
                return cached[1]
        files = []
        for entry in folder.iterdir():
            if entry.suffix != ".parquet" or entry.name.startswith("."):
                continue
            match = _FLUSH_RE.search(entry.name)
            files.append(DataFile(str(entry), int(match.group(1)) if match else None, date))
        files.sort(key=lambda f: (f.flush_ms or 0, f.path))
        with self._lock:
            self._listing[key] = (mtime, files)
        return files

    def partition(self, stream: str, date: str) -> List[DataFile]:
        return list(self._partition(stream, date))

    def _flush_window(self, spec: StreamSpec, time_range: TimeRange) -> Tuple[int, int]:
        return time_range.start_ms - _CLOCK_SKEW_MS, time_range.end_ms + (spec.max_lag_ms or 0)

    def dates_for(self, stream: str, time_range: Optional[TimeRange] = None) -> List[str]:
        """Partition dates whose files can hold records inside ``time_range``."""
        spec = self.spec(stream)
        available = self.dates(stream)
        if time_range is None or spec.max_lag_ms is None:
            return available
        wanted = set(_dates_between(*self._flush_window(spec, time_range)))
        return [d for d in available if d in wanted]

    def files(self, stream: str, time_range: Optional[TimeRange] = None) -> List[DataFile]:
        """Files that can contain records with ``ts`` inside ``time_range`` (all files if ``None``)."""
        spec = self.spec(stream)
        dates = self.dates_for(stream, time_range)
        if time_range is None or spec.max_lag_ms is None:
            return [f for d in dates for f in self._partition(stream, d)]
        lo, hi = self._flush_window(spec, time_range)
        return [f for d in dates for f in self._partition(stream, d) if f.flush_ms is None or lo <= f.flush_ms <= hi]

    def scan_files(self, files: Sequence[DataFile], columns: Optional[Iterable[str]] = None) -> pl.LazyFrame:
        """Lazy union-schema scan over explicit files (no time filter)."""
        schema = self.schema(files)
        wanted = list(dict.fromkeys(columns)) if columns else None
        if wanted:
            for name in wanted:
                schema.setdefault(name, pl.Null)
        if not files:
            return pl.LazyFrame(schema={c: schema.get(c, pl.Null) for c in (wanted or [])})
        lf = pl.scan_parquet(
            [f.path for f in files],
            schema=schema,
            missing_columns="insert",
            extra_columns="ignore",
            hive_partitioning=False,
        )
        return lf.select(wanted) if wanted else lf

    def _file_schema(self, path: str) -> Dict[str, pl.DataType]:
        with self._lock:
            cached = self._schemas.get(path)
        if cached is not None:
            return cached
        schema = dict(pl.read_parquet_schema(path))
        with self._lock:
            self._schemas[path] = schema
        return schema

    def schema(self, files: Sequence[DataFile]) -> Dict[str, pl.DataType]:
        """Union of the file schemas; streams gained columns over time (schema evolution)."""
        union: Dict[str, pl.DataType] = {}
        seen = set()
        for f in files:
            schema = self._file_schema(f.path)
            signature = tuple(schema.items())
            if signature in seen:
                continue
            seen.add(signature)
            for name, dtype in schema.items():
                if name not in union or union[name] == pl.Null:
                    union[name] = dtype
        return union

    def scan(
        self,
        stream: str,
        time_range: Optional[TimeRange] = None,
        columns: Optional[Iterable[str]] = None,
    ) -> pl.LazyFrame:
        """Lazy frame of ``stream`` restricted to ``time_range`` on the stream's time column.

        Requested columns missing from older files are inserted as nulls; an empty range yields an
        empty frame with the requested columns, so downstream casts and joins stay valid.
        """
        spec = self.spec(stream)
        files = self.files(stream, time_range)
        wanted = list(dict.fromkeys(columns)) if columns else None
        if not files:
            schema = self.schema(self.files(stream)[-1:]) if self.dates(stream) else {}
            names = wanted or list(schema) or [spec.time_col]
            return pl.LazyFrame(schema={c: schema.get(c, pl.Null) for c in names})
        lf = self.scan_files(files, wanted)
        if time_range is not None and spec.time_col in lf.collect_schema():
            lf = lf.filter(pl.col(spec.time_col).is_between(time_range.start_ms, time_range.end_ms, closed="left"))
        return lf

    def last_flush_ms(self, stream: str) -> Optional[int]:
        dates = self.dates(stream)
        for date in reversed(dates):
            stamps = [f.flush_ms for f in self._partition(stream, date) if f.flush_ms]
            if stamps:
                return max(stamps)
        return None

    def first_flush_ms(self, stream: str) -> Optional[int]:
        for date in self.dates(stream):
            stamps = [f.flush_ms for f in self._partition(stream, date) if f.flush_ms]
            if stamps:
                return min(stamps)
        return None

    def first_record_ms(self, stream: str) -> Optional[int]:
        """Exact earliest record time: the minimum time column of the first flushed file."""
        for date in self.dates(stream):
            files = [f for f in self._partition(stream, date) if f.flush_ms]
            if not files:
                continue
            first = min(files, key=lambda f: f.flush_ms)
            value = pl.scan_parquet(first.path).select(pl.col(self.spec(stream).time_col).min()).collect().item()
            return int(value) if value is not None else first.flush_ms
        return None

    def gaps(self, stream: str, min_gap_ms: int = 5 * 60_000) -> List[Tuple[int, int]]:
        """Outages of a dense stream: consecutive flushes further apart than ``min_gap_ms``."""
        stamps = [f.flush_ms for f in self.files(stream) if f.flush_ms]
        return [(a, b) for a, b in zip(stamps, stamps[1:]) if b - a > min_gap_ms]

    def size_bytes(self, stream: str) -> int:
        total = 0
        for f in self.files(stream):
            try:
                total += Path(f.path).stat().st_size
            except FileNotFoundError:
                continue
        return total
