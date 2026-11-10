"""Spot trade feeds (Binance spot, Coinbase Exchange) for spot CVD and the Coinbase premium.

Rows go to ``x_spot_trades`` with the ``x_trades`` schema; ``side`` is always the taker side.
Symbols are derived from the base currencies of the configured OKX instruments:
Binance ``<BASE>USDT`` (no 1000 prefix on spot), Coinbase ``<BASE>-USD``. Unknown products are
rejected by the venue individually and logged; the rest stay subscribed.
"""

import asyncio
import json
import logging
import re
from datetime import datetime
from typing import Any, Callable, Dict, List

import websockets

from .venues import FeedBase, Sink, _f, _i

logger = logging.getLogger("OKXCollector.Spot")

BINANCE_SPOT_WS_URL = "wss://stream.binance.com:9443/stream"
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
SPOT_VENUES = ("binance", "coinbase")
FRACTION_RE = re.compile(r"\.(\d+)")


def instrument_base(inst_id: str) -> str:
    return inst_id.upper().split("-")[0]


def iso_to_ms(text: str) -> int:
    """``2026-11-10T12:00:00.123456789Z`` -> epoch ms (fraction truncated to microseconds)."""
    if not text:
        return 0
    raw = text.strip().replace("Z", "+00:00")
    match = FRACTION_RE.search(raw)
    if match:
        raw = f"{raw[:match.start()]}.{(match.group(1) + '000000')[:6]}{raw[match.end():]}"
    try:
        return int(datetime.fromisoformat(raw).timestamp() * 1000)
    except ValueError:
        return 0


def binance_spot_trade(data: Dict[str, Any], local_ts: int) -> Dict[str, Any]:
    return {
        "exchange": "binance",
        "symbol": data.get("s", ""),
        "trade_id": str(data.get("a", "")),
        "px": _f(data.get("p")),
        "qty": _f(data.get("q")),
        "side": "sell" if data.get("m") else "buy",
        "count": max(1, _i(data.get("l")) - _i(data.get("f")) + 1),
        "ts": _i(data.get("T")),
        "local_ts": local_ts,
    }


def coinbase_trade(msg: Dict[str, Any], local_ts: int) -> Dict[str, Any]:
    """Coinbase ``side`` is the maker order side; the taker traded the opposite way."""
    return {
        "exchange": "coinbase",
        "symbol": msg.get("product_id", ""),
        "trade_id": str(msg.get("trade_id", "")),
        "px": _f(msg.get("price")),
        "qty": _f(msg.get("size")),
        "side": "buy" if msg.get("side") == "sell" else "sell",
        "count": 1,
        "ts": iso_to_ms(str(msg.get("time", ""))) or local_ts,
        "local_ts": local_ts,
    }


class SpotFeeds(FeedBase):
    """Spot trades for the base currencies of the configured OKX instruments."""

    def __init__(self, sink: Sink, instruments_provider: Callable[[], List[str]], stop_event: asyncio.Event, venues: List[str]):
        self.venues = [v for v in venues if v in SPOT_VENUES]
        super().__init__(sink, stop_event, [f"{v}_spot" if v == "binance" else v for v in self.venues])
        self.instruments_provider = instruments_provider

    def bases(self) -> List[str]:
        return sorted({instrument_base(i) for i in self.instruments_provider() if i})

    def symbols(self) -> List[str]:
        return self.bases()

    def tasks(self) -> List[Any]:
        coros: List[Any] = []
        if "binance" in self.venues:
            coros.append(self._run_ws("binance_spot", self._binance_session))
        if "coinbase" in self.venues:
            coros.append(self._run_ws("coinbase", self._coinbase_session))
        return coros

    async def _binance_session(self) -> None:
        symbols = [f"{b}USDT" for b in self.bases()]
        streams = "/".join(f"{s.lower()}@aggTrade" for s in symbols)
        async with websockets.connect(
            f"{BINANCE_SPOT_WS_URL}?streams={streams}", open_timeout=15, ping_interval=None, close_timeout=5, max_queue=4096
        ) as ws:
            self._sockets["binance_spot"] = ws
            self.state["binance_spot"].connected = True
            logger.info(f"[BINANCE_SPOT] Connected: {', '.join(symbols)}")
            await self._recv_loop("binance_spot", ws, self._on_binance, idle_timeout=60.0)

    def _on_binance(self, msg: Dict[str, Any], local_ts: int) -> None:
        data = msg.get("data") or {}
        if data.get("e") == "aggTrade":
            self.sink("x_spot_trades", binance_spot_trade(data, local_ts))

    async def _coinbase_session(self) -> None:
        products = [f"{b}-USD" for b in self.bases()]
        async with websockets.connect(COINBASE_WS_URL, open_timeout=15, ping_interval=20, ping_timeout=20, close_timeout=5, max_queue=4096) as ws:
            self._sockets["coinbase"] = ws
            await ws.send(json.dumps({"type": "subscribe", "product_ids": products, "channels": ["matches", "heartbeat"]}))
            self.state["coinbase"].connected = True
            logger.info(f"[COINBASE] Connected: {', '.join(products)}")
            await self._recv_loop("coinbase", ws, self._on_coinbase, idle_timeout=60.0)

    def _on_coinbase(self, msg: Dict[str, Any], local_ts: int) -> None:
        kind = msg.get("type")
        if kind == "match":
            self.sink("x_spot_trades", coinbase_trade(msg, local_ts))
        elif kind == "error":
            text = f"{msg.get('message')}: {msg.get('reason')}"
            self.state["coinbase"].error(text)
            logger.warning(f"[COINBASE] {text}")
