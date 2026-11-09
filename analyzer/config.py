"""Static configuration, instrument metadata and time helpers for the analyzer package."""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("OKX_DATA_DIR", str(PROJECT_ROOT / "data")))

STREAMS = (
    "orderbook",
    "trades",
    "signals",
    "news",
    "funding",
    "liquidations",
    "depth",
    "book_full",
    "open_interest",
    "mark_price",
    "index_price",
    "rubik",
    "x_trades",
    "x_ticker",
    "x_open_interest",
    "x_liquidations",
)

WHALE_NOTIONAL_USD = 35_000.0

CONTRACT_VALUES: dict[str, float] = {
    "BTC-USDT-SWAP": 0.01,
    "ETH-USDT-SWAP": 0.1,
    "SOL-USDT-SWAP": 1.0,
    "XRP-USDT-SWAP": 100.0,
    "DOGE-USDT-SWAP": 1000.0,
}
"""OKX linear swap contract sizes (base currency per contract). Spot instruments always use 1.0."""

MARKET_WIDE_TAG = "CRYPTO"

_UNIT_MS = {"ms": 1, "s": 1_000, "m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}
_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d|w)\s*$", re.IGNORECASE)

logger = logging.getLogger("analyzer")
_warned_contracts: set[str] = set()


def duration_ms(value: str | int | float) -> int:
    """Parses durations such as ``"500ms"``, ``"5m"``, ``"1h"``, ``"4h"`` or a raw millisecond number."""
    if isinstance(value, (int, float)):
        return int(value)
    match = _DURATION_RE.match(value)
    if not match:
        raise ValueError(f"invalid duration: {value!r}")
    return int(float(match.group(1)) * _UNIT_MS[match.group(2).lower()])


def is_swap(inst_id: str) -> bool:
    return inst_id.upper().endswith("-SWAP")


def base_ccy(inst_id: str) -> str:
    return inst_id.split("-")[0].upper()


def contract_value(inst_id: str) -> float:
    if not is_swap(inst_id):
        return 1.0
    value = CONTRACT_VALUES.get(inst_id.upper())
    if value is None:
        if inst_id not in _warned_contracts:
            logger.warning("unknown ctVal for %s, assuming 1.0 base unit per contract", inst_id)
            _warned_contracts.add(inst_id)
        return 1.0
    return value


def derivative_for(inst_id: str) -> str:
    """Returns the USDT-margined perpetual that carries funding and liquidations for an instrument."""
    return inst_id.upper() if is_swap(inst_id) else f"{base_ccy(inst_id)}-USDT-SWAP"


def parse_time_ms(value: Optional[str | int | float | datetime], anchor_ms: Optional[int] = None) -> Optional[int]:
    """Converts ``None``, epoch milliseconds, ``"now"``, relative ``"6h"`` (before anchor) or ISO-8601 UTC to epoch ms."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)):
        return int(value)
    text = value.strip()
    now_ms = anchor_ms if anchor_ms is not None else int(datetime.now(timezone.utc).timestamp() * 1000)
    if text.lower() == "now":
        return now_ms
    if text.isdigit():
        return int(text)
    if _DURATION_RE.match(text):
        return now_ms - duration_ms(text)
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def fmt_ms(ts_ms: Optional[int]) -> str:
    if ts_ms is None:
        return "-"
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
