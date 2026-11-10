"""Binance and Bybit USDT-perpetual order books maintained locally and sampled into Parquet.

* Binance: ``<symbol>@depth@500ms`` diff stream synchronised with a REST snapshot (1000 levels)
  following the USD-M futures procedure (drop ``u < lastUpdateId``, first event spans it, then every
  ``pu`` equals the previous ``u``). Deletions arrive as zero quantities for any price, so a level
  seen once is tracked exactly for the rest of the book epoch, also far from the snapshot range.
* Bybit: ``orderbook.1000.<symbol>`` snapshot + delta, kept to the top 1000 levels per side.

Samples (``x_depth`` every few seconds: top N levels per side; ``x_book`` every minute: levels
within ``book_bps`` of mid worth at least ``book_min_usd``) carry ``book_epoch`` (bumped on every
(re)synchronisation, so a level missing right after a new epoch is not evidence of cancellation),
``view_bid_px``/``view_ask_px`` (the price window the sample covers) and ``exact_bid_px``/
``exact_ask_px`` (the window known to be complete: the REST snapshot range of the epoch on Binance,
the top-1000 window on Bybit).
"""

import asyncio
import json
import logging
import time
import urllib.parse
from typing import Any, Callable, Dict, List, Optional, Tuple

import websockets

from .venues import BINANCE_REST_URL, BYBIT_WS_URL, SUPPORTED_VENUES, FeedBase, Sink, _f, _i, http_json, usdt_symbol

logger = logging.getLogger("OKXCollector.Books")

BINANCE_DEPTH_WS_URL = "wss://fstream.binance.com/public/stream"
BINANCE_SNAPSHOT_LEVELS = 1000
BYBIT_BOOK_LEVELS = 1000
PRUNE_BPS = 500.0

Level = List[str]


def next_epoch(previous: int) -> int:
    """Sync time in ms, strictly increasing per symbol (also across reconnects and restarts)."""
    return max(previous + 1, int(time.time() * 1000))


class LocalBook:
    """Price -> (price string, size string, size) per side, as published by the venue."""

    def __init__(self) -> None:
        self.bids: Dict[float, Tuple[str, str, float]] = {}
        self.asks: Dict[float, Tuple[str, str, float]] = {}
        self.ts = 0
        self.update_id = 0

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.ts = 0
        self.update_id = 0

    @staticmethod
    def _apply_side(side: Dict[float, Tuple[str, str, float]], levels: List[Level]) -> None:
        for level in levels:
            if len(level) < 2:
                continue
            px_s, qty_s = str(level[0]), str(level[1])
            px, qty = _f(px_s), _f(qty_s)
            if px <= 0:
                continue
            if qty <= 0:
                side.pop(px, None)
            else:
                side[px] = (px_s, qty_s, qty)

    def replace(self, bids: List[Level], asks: List[Level]) -> None:
        self.bids.clear()
        self.asks.clear()
        self.apply(bids, asks)

    def apply(self, bids: List[Level], asks: List[Level]) -> None:
        self._apply_side(self.bids, bids)
        self._apply_side(self.asks, asks)

    def best(self) -> Tuple[Optional[float], Optional[float]]:
        return (max(self.bids) if self.bids else None, min(self.asks) if self.asks else None)

    def sorted_sides(self) -> Tuple[List[Tuple[float, Tuple[str, str, float]]], List[Tuple[float, Tuple[str, str, float]]]]:
        return sorted(self.bids.items(), reverse=True), sorted(self.asks.items())

    def trim(self, keep: int) -> None:
        """Keep only the best ``keep`` levels per side."""
        for side, reverse in ((self.bids, True), (self.asks, False)):
            if len(side) > keep:
                for px in sorted(side, reverse=not reverse)[: len(side) - keep]:
                    side.pop(px, None)

    def prune(self, max_bps: float) -> None:
        """Forget levels further than ``max_bps`` from mid (bounded memory on long-running diff books)."""
        bid, ask = self.best()
        if bid is None or ask is None:
            return
        mid = 0.5 * (bid + ask)
        low, high = mid * (1 - max_bps / 1e4), mid * (1 + max_bps / 1e4)
        for px in [p for p in self.bids if p < low]:
            self.bids.pop(px, None)
        for px in [p for p in self.asks if p > high]:
            self.asks.pop(px, None)


class BinanceDiffBook:
    """One Binance USD-M symbol: buffered diff events + REST snapshot -> synchronised local book."""

    def __init__(self, symbol: str, buffer_limit: int = 2000):
        self.symbol = symbol
        self.book = LocalBook()
        self.buffer_limit = buffer_limit
        self.epoch = 0
        self.exact_bid: Optional[float] = None
        self.exact_ask: Optional[float] = None
        self.reset()

    def reset(self) -> None:
        self.book.clear()
        self.snapshot_id: Optional[int] = None
        self.last_u: Optional[int] = None
        self.buffer: List[Dict[str, Any]] = []
        self.synced = False

    def on_event(self, event: Dict[str, Any]) -> str:
        """``ok`` | ``buffered`` | ``skipped`` | ``resync`` (sequence gap: caller resets and resnapshots)."""
        if self.snapshot_id is None:
            self.buffer.append(event)
            if len(self.buffer) > self.buffer_limit:
                self.buffer = self.buffer[-self.buffer_limit:]
            return "buffered"
        return self._consume(event)

    def _consume(self, event: Dict[str, Any]) -> str:
        first, last, prev = _i(event.get("U")), _i(event.get("u")), event.get("pu")
        if not self.synced:
            if last < self.snapshot_id:
                return "skipped"
            if first > self.snapshot_id:
                return "resync"
            self.synced = True
        elif prev is None or _i(prev) != self.last_u:
            return "resync"
        self.book.apply(event.get("b") or [], event.get("a") or [])
        self.last_u = last
        self.book.update_id = last
        self.book.ts = _i(event.get("E")) or _i(event.get("T"))
        return "ok"

    def on_snapshot(self, snapshot: Dict[str, Any]) -> str:
        bids, asks = snapshot.get("bids") or [], snapshot.get("asks") or []
        if not bids or not asks:
            return "resync"
        self.book.replace(bids, asks)
        self.snapshot_id = _i(snapshot.get("lastUpdateId"))
        self.book.update_id = self.snapshot_id
        self.book.ts = _i(snapshot.get("E")) or _i(snapshot.get("T"))
        self.epoch = next_epoch(self.epoch)
        self.exact_bid, self.exact_ask = _f(bids[-1][0]), _f(asks[-1][0])
        buffered, self.buffer = self.buffer, []
        for event in buffered:
            if self._consume(event) == "resync":
                return "resync"
        return "ok"


class BybitBook:
    """One Bybit linear symbol from ``orderbook.<depth>`` snapshot/delta messages."""

    def __init__(self, symbol: str, depth: int = BYBIT_BOOK_LEVELS):
        self.symbol = symbol
        self.depth = depth
        self.book = LocalBook()
        self.epoch = 0
        self.synced = False

    def on_message(self, msg: Dict[str, Any]) -> None:
        data = msg.get("data") or {}
        kind = msg.get("type")
        if kind == "snapshot" or _i(data.get("u")) == 1:
            self.book.replace(data.get("b") or [], data.get("a") or [])
            self.epoch = next_epoch(self.epoch)
            self.synced = True
        elif kind == "delta" and self.synced:
            self.book.apply(data.get("b") or [], data.get("a") or [])
        else:
            return
        self.book.update_id = _i(data.get("u"))
        self.book.ts = _i(msg.get("cts")) or _i(msg.get("ts"))
        if len(self.book.bids) > self.depth * 1.5 or len(self.book.asks) > self.depth * 1.5:
            self.book.trim(self.depth)


def sample_book(
    exchange: str,
    symbol: str,
    book: LocalBook,
    epoch: int,
    local_ts: int,
    levels: Optional[int] = None,
    max_bps: Optional[float] = None,
    min_usd: float = 0.0,
    cap: Optional[int] = None,
    exact: Tuple[Optional[float], Optional[float]] = (None, None),
) -> Optional[Dict[str, Any]]:
    """One ``x_depth``/``x_book`` row: best ``levels`` per side and/or levels within ``max_bps`` of mid
    worth at least ``min_usd`` (best quotes are always kept). ``cap`` limits the book to its top levels
    first (Bybit top-1000 window)."""
    bids, asks = book.sorted_sides()
    if cap is not None:
        bids, asks = bids[:cap], asks[:cap]
    if not bids or not asks:
        return None
    best_bid, best_ask = bids[0][0], asks[0][0]
    if best_bid >= best_ask:
        return None
    mid = 0.5 * (best_bid + best_ask)
    view_bid, view_ask = bids[-1][0], asks[-1][0]
    if max_bps is not None:
        low, high = mid * (1 - max_bps / 1e4), mid * (1 + max_bps / 1e4)
        bids = [lv for lv in bids if lv[0] >= low]
        asks = [lv for lv in asks if lv[0] <= high]
        view_bid, view_ask = max(view_bid, low), min(view_ask, high)
    if levels is not None:
        bids, asks = bids[:levels], asks[:levels]
        view_bid, view_ask = bids[-1][0], asks[-1][0]
    if min_usd > 0:
        bids = bids[:1] + [lv for lv in bids[1:] if lv[0] * lv[1][2] >= min_usd]
        asks = asks[:1] + [lv for lv in asks[1:] if lv[0] * lv[1][2] >= min_usd]
    exact_bid, exact_ask = exact
    return {
        "exchange": exchange,
        "symbol": symbol,
        "ts": book.ts or local_ts,
        "local_ts": local_ts,
        "update_id": book.update_id,
        "book_epoch": epoch,
        "best_bid": best_bid,
        "best_ask": best_ask,
        "bid_levels": len(bids),
        "ask_levels": len(asks),
        "view_bid_px": view_bid,
        "view_ask_px": view_ask,
        "exact_bid_px": exact_bid if exact_bid is not None else view_bid,
        "exact_ask_px": exact_ask if exact_ask is not None else view_ask,
        "bids": [[lv[1][0], lv[1][1]] for lv in bids],
        "asks": [[lv[1][0], lv[1][1]] for lv in asks],
    }


class ExternalBookFeeds(FeedBase):
    """Local Binance/Bybit books for every OKX USDT swap, sampled into ``x_depth`` and ``x_book``."""

    def __init__(
        self,
        sink: Sink,
        swaps_provider: Callable[[], List[str]],
        stop_event: asyncio.Event,
        venues: List[str],
        depth_interval_sec: float = 5.0,
        depth_levels: int = 200,
        book_interval_sec: float = 60.0,
        book_bps: float = 100.0,
        book_min_usd: float = 25_000.0,
        snapshot_fetch: Callable[[str], Any] = http_json,
    ):
        enabled = depth_interval_sec > 0 or book_interval_sec > 0
        self.venues = [v for v in venues if v in SUPPORTED_VENUES] if enabled else []
        super().__init__(sink, stop_event, [f"{v}_book" for v in self.venues])
        self.swaps_provider = swaps_provider
        self.depth_interval_sec = depth_interval_sec
        self.depth_levels = depth_levels
        self.book_interval_sec = book_interval_sec
        self.book_bps = book_bps
        self.book_min_usd = book_min_usd
        self.snapshot_fetch = snapshot_fetch
        self.binance: Dict[str, BinanceDiffBook] = {}
        self.bybit: Dict[str, BybitBook] = {}
        self.resyncs = 0
        self._snapshot_tasks: Dict[str, asyncio.Task] = {}

    def symbols(self) -> List[str]:
        return sorted({s for s in (usdt_symbol(i) for i in self.swaps_provider()) if s})

    def snapshot(self) -> Dict[str, Any]:
        out = super().snapshot()
        for name in out:
            out[name]["synced_books"] = sorted(
                s for s, b in (self.binance if name.startswith("binance") else self.bybit).items() if b.synced
            )
        return out

    def tasks(self) -> List[Any]:
        if not self.venues:
            return []
        coros: List[Any] = []
        if "binance" in self.venues:
            coros.append(self._run_ws("binance_book", self._binance_session))
        if "bybit" in self.venues:
            coros.append(self._run_ws("bybit_book", self._bybit_session))
        coros.append(self._sample_loop())
        return coros

    async def _binance_session(self) -> None:
        symbols = self.symbols()
        self.binance = {s: self.binance.get(s) or BinanceDiffBook(s) for s in symbols}
        for book in self.binance.values():
            book.reset()
        streams = "/".join(f"{s.lower()}@depth@500ms" for s in symbols)
        async with websockets.connect(
            f"{BINANCE_DEPTH_WS_URL}?streams={streams}", open_timeout=15, ping_interval=None, close_timeout=5, max_queue=4096, max_size=2 ** 23
        ) as ws:
            self._sockets["binance_book"] = ws
            self.state["binance_book"].connected = True
            logger.info(f"[BINANCE_BOOK] Connected: {', '.join(symbols)}")
            for s in symbols:
                self._request_snapshot(s, delay=0.5)
            try:
                await self._recv_loop("binance_book", ws, self._on_binance, idle_timeout=60.0)
            finally:
                for task in self._snapshot_tasks.values():
                    task.cancel()
                self._snapshot_tasks.clear()
                for book in self.binance.values():
                    book.reset()

    def _on_binance(self, msg: Dict[str, Any], local_ts: int) -> None:
        data = msg.get("data") or {}
        if data.get("e") != "depthUpdate":
            return
        book = self.binance.get(data.get("s", ""))
        if book is None:
            return
        if book.on_event(data) == "resync":
            self._resync(book)

    def _resync(self, book: BinanceDiffBook) -> None:
        self.resyncs += 1
        logger.warning(f"[BINANCE_BOOK] {book.symbol} sequence gap, resynchronising.")
        book.reset()
        self._request_snapshot(book.symbol, delay=1.0)

    def _request_snapshot(self, symbol: str, delay: float) -> None:
        running = self._snapshot_tasks.get(symbol)
        if running is not None and not running.done():
            return
        self._snapshot_tasks[symbol] = asyncio.ensure_future(self._load_snapshot(symbol, delay))

    async def _load_snapshot(self, symbol: str, delay: float) -> None:
        backoff = delay
        while not self.stop_event.is_set():
            await self._sleep(backoff)
            book = self.binance.get(symbol)
            if book is None:
                return
            query = urllib.parse.urlencode({"symbol": symbol, "limit": BINANCE_SNAPSHOT_LEVELS})
            try:
                snapshot = await asyncio.to_thread(self.snapshot_fetch, f"{BINANCE_REST_URL}/fapi/v1/depth?{query}")
            except Exception as exc:
                self.state["binance_book"].error(f"snapshot {symbol}: {exc}")
                logger.warning(f"[BINANCE_BOOK] Snapshot {symbol} failed: {exc}")
                backoff = min(max(backoff, 1.0) * 2.0, 60.0)
                continue
            if book.on_snapshot(snapshot) == "ok":
                logger.info(f"[BINANCE_BOOK] {symbol} synchronised (epoch {book.epoch}).")
                return
            book.reset()
            backoff = min(max(backoff, 1.0) * 2.0, 60.0)

    async def _bybit_session(self) -> None:
        symbols = self.symbols()
        self.bybit = {s: self.bybit.get(s) or BybitBook(s) for s in symbols}
        topics = [f"orderbook.{BYBIT_BOOK_LEVELS}.{s}" for s in symbols]
        async with websockets.connect(BYBIT_WS_URL, open_timeout=15, ping_interval=None, close_timeout=5, max_queue=4096, max_size=2 ** 23) as ws:
            self._sockets["bybit_book"] = ws
            for i in range(0, len(topics), 10):
                await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
            self.state["bybit_book"].connected = True
            logger.info(f"[BYBIT_BOOK] Connected: {', '.join(symbols)}")
            pinger = asyncio.ensure_future(self._bybit_ping(ws))
            try:
                await self._recv_loop("bybit_book", ws, self._on_bybit, idle_timeout=60.0)
            finally:
                pinger.cancel()
                await asyncio.gather(pinger, return_exceptions=True)
                for book in self.bybit.values():
                    book.synced = False

    async def _bybit_ping(self, ws: Any) -> None:
        while not self.stop_event.is_set():
            await self._sleep(20.0)
            await ws.send(json.dumps({"op": "ping"}))

    def _on_bybit(self, msg: Dict[str, Any], local_ts: int) -> None:
        topic = str(msg.get("topic", ""))
        if not topic.startswith("orderbook."):
            if msg.get("op") == "subscribe" and not msg.get("success", True):
                self.state["bybit_book"].error(f"subscribe: {msg.get('ret_msg')}")
                logger.warning(f"[BYBIT_BOOK] Subscribe rejected: {msg.get('ret_msg')}")
            return
        book = self.bybit.get(topic.rsplit(".", 1)[-1])
        if book is not None:
            book.on_message(msg)

    def _samples(self, full: bool, local_ts: int) -> List[Tuple[str, Dict[str, Any]]]:
        out: List[Tuple[str, Dict[str, Any]]] = []
        stream = "x_book" if full else "x_depth"
        for symbol, book in list(self.binance.items()):
            if not book.synced:
                continue
            book.book.prune(PRUNE_BPS)
            row = sample_book(
                "binance", symbol, book.book, book.epoch, local_ts,
                levels=None if full else self.depth_levels,
                max_bps=self.book_bps if full else None,
                min_usd=self.book_min_usd if full else 0.0,
                exact=(book.exact_bid, book.exact_ask),
            )
            if row is not None:
                out.append((stream, row))
        for symbol, book in list(self.bybit.items()):
            if not book.synced:
                continue
            row = sample_book(
                "bybit", symbol, book.book, book.epoch, local_ts,
                levels=None if full else self.depth_levels,
                max_bps=self.book_bps if full else None,
                min_usd=self.book_min_usd if full else 0.0,
                cap=book.depth,
            )
            if row is not None:
                out.append((stream, row))
        return out

    async def _sample_loop(self) -> None:
        last_depth = last_book = 0.0
        tick = min(x for x in (self.depth_interval_sec, self.book_interval_sec, 1.0) if x > 0)
        while not self.stop_event.is_set():
            await self._sleep(tick)
            now = time.monotonic()
            local_ts = int(time.time() * 1000)
            due = []
            if self.depth_interval_sec > 0 and now - last_depth >= self.depth_interval_sec:
                last_depth = now
                due.append(False)
            if self.book_interval_sec > 0 and now - last_book >= self.book_interval_sec:
                last_book = now
                due.append(True)
            for full in due:
                try:
                    for stream, row in self._samples(full, local_ts):
                        self.sink(stream, row)
                except Exception as exc:
                    logger.error(f"[BOOKS] sampling error: {exc}", exc_info=True)
