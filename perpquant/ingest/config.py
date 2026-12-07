"""Configuration for v2.0 historical data ingestion (2022-2026)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

HOUR_MS: int = 3_600_000
FOUR_HOUR_MS: int = 4 * HOUR_MS
EIGHT_HOUR_MS: int = 8 * HOUR_MS
DAY_MS: int = 24 * HOUR_MS

DEFAULT_START_ISO: str = "2022-01-01T00:00:00Z"
DEFAULT_END_ISO: str = "2026-12-06T23:59:59Z"

# 28 liquid OKX USDT-margined perpetual futures (no survivorship filtering;
# each asset begins on its actual exchange listing date, including 2022-era
# leaders such as FIL/CRV/SAND/MANA/ETC to mitigate survivorship bias).
UNIVERSE_SYMBOLS: Tuple[str, ...] = (
    "BTC",
    "ETH",
    "SOL",
    "XRP",
    "DOGE",
    "ADA",
    "AVAX",
    "LINK",
    "DOT",
    "UNI",
    "LTC",
    "BCH",
    "ATOM",
    "NEAR",
    "APT",
    "ARB",
    "OP",
    "SUI",
    "TIA",
    "INJ",
    "XLM",
    "TRX",
    "AAVE",
    "ETC",
    "FIL",
    "CRV",
    "SAND",
    "MANA",
)

# Coinbase Spot pairs used for multi-year Coinbase Premium computation.
COINBASE_SPOT_SYMBOLS: Tuple[str, ...] = ("BTC", "ETH", "SOL")

REPO_ROOT: Path = Path(__file__).resolve().parents[2]
DEFAULT_RAW_DIR: Path = REPO_ROOT / "data" / "raw"
DEFAULT_PROCESSED_DIR: Path = REPO_ROOT / "data" / "processed"

OKX_BASE_URL: str = os.environ.get("OKX_BASE_URL", "https://www.okx.com").rstrip("/")
BINANCE_VISION_BASE_URL: str = "https://data.binance.vision"
BINANCE_FAPI_BASE_URL: str = "https://fapi.binance.com"
COINBASE_EXCHANGE_BASE_URL: str = "https://api.exchange.coinbase.com"


def parse_utc_ms(value: str) -> int:
    """Parse an ISO-8601 UTC date/datetime string into epoch milliseconds."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp() * 1000)


def okx_swap_id(symbol: str) -> str:
    return f"{symbol.upper()}-USDT-SWAP"


def okx_index_id(symbol: str) -> str:
    return f"{symbol.upper()}-USDT"


def binance_futures_symbol(symbol: str) -> str:
    return f"{symbol.upper()}USDT"


def coinbase_spot_id(symbol: str) -> str:
    return f"{symbol.upper()}-USD"


@dataclass(frozen=True)
class IngestConfig:
    """Runtime parameters for historical data ingestion and normalization."""

    symbols: Tuple[str, ...] = UNIVERSE_SYMBOLS
    coinbase_symbols: Tuple[str, ...] = COINBASE_SPOT_SYMBOLS
    start_ms: int = parse_utc_ms(DEFAULT_START_ISO)
    end_ms: int = parse_utc_ms(DEFAULT_END_ISO)
    raw_dir: Path = DEFAULT_RAW_DIR
    processed_dir: Path = DEFAULT_PROCESSED_DIR
    okx_base_url: str = OKX_BASE_URL
    binance_vision_base_url: str = BINANCE_VISION_BASE_URL
    binance_fapi_base_url: str = BINANCE_FAPI_BASE_URL
    coinbase_base_url: str = COINBASE_EXCHANGE_BASE_URL
    request_timeout_s: float = 30.0
    max_retries: int = 5
    okx_rate_sleep_s: float = 0.08
    coinbase_rate_sleep_s: float = 0.12
    binance_rate_sleep_s: float = 0.03
    binance_rest_fallback: bool = True
