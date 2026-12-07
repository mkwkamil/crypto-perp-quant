"""Data ingestion & incremental updates (2022-2026): OHLCV, Taker Volume, Mark/Index, Funding Rate, and Coinbase Spot."""

from .config import (
    COINBASE_SPOT_SYMBOLS,
    DAY_MS,
    DEFAULT_END_ISO,
    DEFAULT_START_ISO,
    EIGHT_HOUR_MS,
    FOUR_HOUR_MS,
    HOUR_MS,
    UNIVERSE_SYMBOLS,
    IngestConfig,
    parse_utc_ms,
)
from .fetchers import ingest_symbol, ingest_universe
from .normalize import (
    aggregate_1h_to_1d,
    aggregate_1h_to_4h,
    build_panel_1h,
    build_spliced_funding,
    build_symbol_panel_1h,
    normalize_and_save,
)
from .quality import (
    audit_funding_overlap,
    build_quality_report,
    format_funding_overlap_report,
    format_quality_report,
)

__all__ = [
    "COINBASE_SPOT_SYMBOLS",
    "DAY_MS",
    "DEFAULT_END_ISO",
    "DEFAULT_START_ISO",
    "EIGHT_HOUR_MS",
    "FOUR_HOUR_MS",
    "HOUR_MS",
    "UNIVERSE_SYMBOLS",
    "IngestConfig",
    "parse_utc_ms",
    "ingest_symbol",
    "ingest_universe",
    "aggregate_1h_to_1d",
    "aggregate_1h_to_4h",
    "build_panel_1h",
    "build_spliced_funding",
    "build_symbol_panel_1h",
    "normalize_and_save",
    "audit_funding_overlap",
    "build_quality_report",
    "format_funding_overlap_report",
    "format_quality_report",
]
