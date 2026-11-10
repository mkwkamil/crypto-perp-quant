"""Static configuration: paths, venues, market legs, stream specs, time and interval parsing."""

import json
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Optional, Tuple

logger = logging.getLogger("analyzer.config")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("OKX_DATA_DIR", PROJECT_ROOT / "data"))

OKX = "okx"
BINANCE = "binance"
BYBIT = "bybit"
VENUES: Tuple[str, ...] = (OKX, BINANCE, BYBIT)

CONTRACT_VALUES: Dict[str, float] = {
    "BTC-USDT-SWAP": 0.01,
    "ETH-USDT-SWAP": 0.1,
    "SOL-USDT-SWAP": 1.0,
    "XRP-USDT-SWAP": 100.0,
    "DOGE-USDT-SWAP": 1000.0,
}
THOUSAND_PREFIXED = {"PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "XEC", "SATS", "RATS", "CAT"}
MARKET_WIDE_TAG = "CRYPTO"
WHALE_NOTIONAL_USD = 100_000.0
MIN_COVERAGE = 0.8

_UNIT_MS = {"ms": 1, "s": 1_000, "m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}
_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d|w)\s*$", re.IGNORECASE)


@dataclass(frozen=True)
class StreamSpec:
    """How a raw collector stream is located on disk and pruned by time.

    ``max_lag_ms`` bounds how long after a record's ``ts`` its file can be flushed, which lets the
    catalog skip files using the flush timestamp embedded in every file name. ``None`` means records
    may be arbitrarily old (news backfill, Rubik history) and the whole stream is scanned.
    """

    name: str
    time_col: str = "ts"
    max_lag_ms: Optional[int] = 5 * 60_000
    dedup_keys: Tuple[str, ...] = ()


STREAMS: Dict[str, StreamSpec] = {
    s.name: s
    for s in (
        StreamSpec("orderbook"),
        StreamSpec("signals"),
        StreamSpec("depth"),
        StreamSpec("book_full", max_lag_ms=10 * 60_000),
        StreamSpec("trades", dedup_keys=("instId", "tradeId")),
        StreamSpec("funding"),
        StreamSpec("liquidations", max_lag_ms=2 * 86_400_000),
        StreamSpec("open_interest"),
        StreamSpec("mark_price"),
        StreamSpec("index_price"),
        StreamSpec("rubik", max_lag_ms=None),
        StreamSpec("news", max_lag_ms=None),
        StreamSpec("x_trades", dedup_keys=("exchange", "symbol", "trade_id")),
        StreamSpec("x_ticker"),
        StreamSpec("x_open_interest"),
        StreamSpec("x_liquidations"),
        StreamSpec("x_depth"),
        StreamSpec("x_book"),
        StreamSpec("x_spot_trades", dedup_keys=("exchange", "symbol", "trade_id")),
        StreamSpec("x_positioning", max_lag_ms=None, dedup_keys=("exchange", "symbol", "metric", "ts", "field")),
    )
}


def _collector_contract_values(data_dir: Path) -> Dict[str, float]:
    try:
        with open(data_dir / ".collector_status.json", "r", encoding="utf-8") as f:
            meta = json.load(f).get("instrument_meta") or {}
        return {inst: float(m["ct_val"]) for inst, m in meta.items() if m.get("ct_val")}
    except (OSError, ValueError, KeyError, TypeError):
        return {}


_CT_CACHE: Dict[str, float] = {}


def contract_value(inst_id: str, data_dir: Path = DATA_DIR) -> float:
    """Base-currency size of one contract (OKX swaps); spot instruments trade in base units."""
    if not is_swap(inst_id):
        return 1.0
    if inst_id in CONTRACT_VALUES:
        return CONTRACT_VALUES[inst_id]
    if not _CT_CACHE:
        _CT_CACHE.update(_collector_contract_values(data_dir))
    if inst_id in _CT_CACHE:
        return _CT_CACHE[inst_id]
    logger.warning(f"Unknown ctVal for {inst_id}, assuming 1.0 (sizes may be wrong).")
    return 1.0


def is_swap(inst_id: str) -> bool:
    return inst_id.upper().endswith("-SWAP")


def base_ccy(inst_id: str) -> str:
    return inst_id.upper().split("-")[0]


def usdt_perp_symbol(base: str) -> str:
    base = base.upper()
    return f"1000{base}USDT" if base in THOUSAND_PREFIXED else f"{base}USDT"


@dataclass(frozen=True)
class Market:
    """One tradable asset view: the OKX instrument plus matching Binance/Bybit perpetual legs.

    A swap market (``BTC-USDT-SWAP``) aggregates OKX, Binance and Bybit perps. A spot market
    (``BTC-USDC``) has only the OKX leg. ``primary`` is the venue whose trades define OHLC.
    """

    base: str
    okx_inst: str
    legs: Dict[str, str] = field(default_factory=dict)
    primary: str = OKX

    @property
    def kind(self) -> str:
        return "swap" if is_swap(self.okx_inst) else "spot"

    @property
    def venues(self) -> Tuple[str, ...]:
        return tuple(v for v in VENUES if v in self.legs)

    @property
    def okx_index(self) -> str:
        return f"{self.base}-USDT"

    def symbol(self, venue: str) -> Optional[str]:
        return self.legs.get(venue)

    def restrict(self, venues: Optional[Tuple[str, ...]]) -> "Market":
        if not venues:
            return self
        legs = {v: s for v, s in self.legs.items() if v in venues}
        if not legs:
            raise ValueError(f"None of {venues} trade {self.okx_inst}")
        primary = self.primary if self.primary in legs else next(v for v in VENUES if v in legs)
        return Market(self.base, self.okx_inst, legs, primary)

    @classmethod
    def resolve(cls, name: str) -> "Market":
        """``BTC`` / ``BTC-USDT-SWAP`` -> 3-venue perp market, ``BTC-USDC`` -> OKX spot only."""
        text = name.strip().upper()
        if "-" not in text:
            text = f"{text}-USDT-SWAP"
        base = base_ccy(text)
        if is_swap(text):
            if text.split("-")[1] != "USDT":
                return cls(base, text, {OKX: text})
            perp = usdt_perp_symbol(base)
            return cls(base, text, {OKX: text, BINANCE: perp, BYBIT: perp})
        return cls(base, text, {OKX: text})


def duration_ms(text: str) -> int:
    match = _DURATION_RE.match(str(text))
    if not match:
        raise ValueError(f"Bad duration '{text}' (use e.g. 500ms, 1s, 5m, 1h, 1d)")
    return int(float(match.group(1)) * _UNIT_MS[match.group(2).lower()])


def polars_every(text: str) -> str:
    """Normalize ``5m`` / ``1H`` to a Polars duration string."""
    ms = duration_ms(text)
    for unit, size in (("w", 604_800_000), ("d", 86_400_000), ("h", 3_600_000), ("m", 60_000), ("s", 1_000)):
        if ms % size == 0:
            return f"{ms // size}{unit}"
    return f"{ms}ms"


def parse_time_ms(value: Optional[str], anchor_ms: int) -> Optional[int]:
    """``now`` / ``6h`` (relative to anchor) / epoch ms / ISO-8601 (UTC if naive) -> epoch ms."""
    if value is None or str(value).strip() == "":
        return None
    text = str(value).strip()
    if text.lower() == "now":
        return anchor_ms
    if text.isdigit() and len(text) >= 12:
        return int(text)
    if _DURATION_RE.match(text):
        return anchor_ms - duration_ms(text)
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"Bad time '{value}' (use now, 6h, epoch ms or ISO 2026-11-10T08:00)") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def fmt_ms(ms: Optional[int]) -> str:
    if ms is None:
        return "-"
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
