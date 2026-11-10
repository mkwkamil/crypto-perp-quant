import asyncio
import json
import logging
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import websockets

logger = logging.getLogger("OKXCollector.Venues")

BINANCE_WS_URL = "wss://fstream.binance.com/market/stream"
BINANCE_REST_URL = "https://fapi.binance.com"
BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/linear"
BYBIT_REST_URL = "https://api.bybit.com"
POSITIONING_PERIOD_MS = 300_000
BINANCE_POSITIONING = [
    ("global_long_short_account_ratio", "/futures/data/globalLongShortAccountRatio", ["longShortRatio", "longAccount", "shortAccount"]),
    ("top_trader_account_ratio", "/futures/data/topLongShortAccountRatio", ["longShortRatio", "longAccount", "shortAccount"]),
    ("top_trader_position_ratio", "/futures/data/topLongShortPositionRatio", ["longShortRatio", "longAccount", "shortAccount"]),
    ("taker_volume", "/futures/data/takerlongshortRatio", ["buySellRatio", "buyVol", "sellVol"]),
    ("open_interest_history", "/futures/data/openInterestHist", ["sumOpenInterest", "sumOpenInterestValue"]),
]
BYBIT_POSITIONING = [
    ("account_ratio", "/v5/market/account-ratio", ["buyRatio", "sellRatio"]),
]
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0 OKX-Quant-Collector/4.0"}
THOUSAND_PREFIXED = {"PEPE", "SHIB", "BONK", "FLOKI", "LUNC", "XEC", "SATS", "RATS", "CAT"}
SUPPORTED_VENUES = ("binance", "bybit")

Sink = Callable[[str, Dict[str, Any]], None]


def _f(val: Any, default: float = 0.0) -> float:
    try:
        return float(val) if val not in (None, "") else default
    except (TypeError, ValueError):
        return default


def _i(val: Any, default: int = 0) -> int:
    try:
        return int(val) if val not in (None, "") else default
    except (TypeError, ValueError):
        return default


def usdt_symbol(okx_swap: str) -> Optional[str]:
    """BTC-USDT-SWAP -> BTCUSDT (PEPE -> 1000PEPEUSDT, the contract size used by Binance and Bybit)."""
    parts = okx_swap.upper().split("-")
    if len(parts) < 3 or parts[1] != "USDT" or parts[-1] != "SWAP":
        return None
    base = parts[0]
    return f"1000{base}USDT" if base in THOUSAND_PREFIXED else f"{base}USDT"


class VenueState:
    def __init__(self, name: str):
        self.name = name
        self.connected = False
        self.last_msg_monotonic: Optional[float] = None
        self.reconnects = 0
        self.messages = 0
        self.errors: List[str] = []

    def touch(self) -> None:
        self.last_msg_monotonic = time.monotonic()
        self.messages += 1

    def error(self, text: str) -> None:
        self.errors = (self.errors + [f"{time.strftime('%H:%M:%S', time.gmtime())} {text}"])[-10:]

    def snapshot(self) -> Dict[str, Any]:
        age = None if self.last_msg_monotonic is None else round(time.monotonic() - self.last_msg_monotonic, 1)
        return {
            "connected": self.connected,
            "last_msg_age_sec": age,
            "reconnects": self.reconnects,
            "messages": self.messages,
            "recent_errors": list(self.errors),
        }


def http_json(url: str, timeout: float = 10.0) -> Any:
    with urllib.request.urlopen(urllib.request.Request(url, headers=HTTP_HEADERS), timeout=timeout) as resp:
        return json.loads(resp.read())


class FeedBase:
    """Shared reconnecting WebSocket plumbing for the non-OKX feeds."""

    def __init__(self, sink: Sink, stop_event: asyncio.Event, names: List[str]):
        self.sink = sink
        self.stop_event = stop_event
        self.state: Dict[str, VenueState] = {n: VenueState(n) for n in names}
        self._sockets: Dict[str, Any] = {}

    def symbols(self) -> List[str]:
        raise NotImplementedError

    def snapshot(self) -> Dict[str, Any]:
        return {name: st.snapshot() for name, st in self.state.items()}

    async def refresh(self) -> None:
        """Instrument list changed: drop sockets so the loops resubscribe with the new symbols."""
        for ws in list(self._sockets.values()):
            try:
                await ws.close()
            except Exception:
                pass

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.stop_event.wait(), timeout=max(0.0, seconds))
        except asyncio.TimeoutError:
            pass

    async def _run_ws(self, name: str, session: Callable[[], Any]) -> None:
        state = self.state[name]
        backoff = 1.0
        while not self.stop_event.is_set():
            started = time.monotonic()
            try:
                if not self.symbols():
                    await self._sleep(30.0)
                    continue
                await session()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self.stop_event.is_set():
                    state.error(f"{type(exc).__name__}: {exc}")
                    logger.warning(f"[{name.upper()}] WS disconnected ({type(exc).__name__}: {exc}).")
            finally:
                state.connected = False
                self._sockets.pop(name, None)
            if self.stop_event.is_set():
                break
            if time.monotonic() - started > 60.0:
                backoff = 1.0
            state.reconnects += 1
            await self._sleep(backoff)
            backoff = min(backoff * 2.0, 60.0)

    async def _recv_loop(self, name: str, ws: Any, handler: Callable[[Dict[str, Any], int], None], idle_timeout: float) -> None:
        state = self.state[name]
        while not self.stop_event.is_set():
            raw = await asyncio.wait_for(ws.recv(), timeout=idle_timeout)
            try:
                msg = json.loads(raw)
            except (TypeError, ValueError):
                continue
            state.touch()
            try:
                handler(msg, int(time.time() * 1000))
            except Exception as exc:
                state.error(f"handler: {exc}")
                logger.error(f"[{name.upper()}] handler error: {exc}", exc_info=len(state.errors) <= 2)


class ExternalVenueFeeds(FeedBase):
    """Binance and Bybit USDT perpetual feeds: trades, mark/index/funding, open interest, liquidations and positioning."""

    def __init__(
        self,
        sink: Sink,
        swaps_provider: Callable[[], List[str]],
        stop_event: asyncio.Event,
        venues: List[str],
        oi_poll_sec: float = 10.0,
        ticker_sample_ms: int = 1000,
        positioning_interval_sec: float = 300.0,
        positioning_state_path: Optional[Path] = None,
    ):
        self.venues = [v for v in venues if v in SUPPORTED_VENUES]
        super().__init__(sink, stop_event, self.venues)
        self.swaps_provider = swaps_provider
        self.oi_poll_sec = oi_poll_sec
        self.ticker_sample_ms = ticker_sample_ms
        self._binance_mark: Dict[str, float] = {}
        self._bybit_tickers: Dict[str, Dict[str, Any]] = {}
        self._bybit_last_ticker_write: Dict[str, int] = {}
        self._bybit_last_oi: Dict[str, str] = {}
        self.positioning = PositioningPoller(self.venues, positioning_state_path)
        self.positioning_interval_sec = positioning_interval_sec

    def symbols(self) -> List[str]:
        return sorted({s for s in (usdt_symbol(i) for i in self.swaps_provider()) if s})

    def snapshot(self) -> Dict[str, Any]:
        out = super().snapshot()
        for venue in out.values():
            venue["positioning_errors"] = self.positioning.errors
        return out

    def tasks(self) -> List[Any]:
        coros: List[Any] = []
        if "binance" in self.venues:
            coros += [self._run_ws("binance", self._binance_session), self._binance_oi_loop()]
        if "bybit" in self.venues:
            coros.append(self._run_ws("bybit", self._bybit_session))
        if self.venues and self.positioning_interval_sec > 0:
            coros.append(self._positioning_loop())
        return coros

    async def _positioning_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                rows = await asyncio.to_thread(self.positioning.poll, self.symbols(), self.stop_event.is_set)
                for row in rows:
                    self.sink("x_positioning", row)
                if rows:
                    logger.info(f"[POSITIONING] {len(rows)} new datapoints")
            except Exception as exc:
                logger.warning(f"Positioning loop error: {exc}")
            await self._sleep(self.positioning_interval_sec)

    async def _binance_session(self) -> None:
        symbols = [s.lower() for s in self.symbols()]
        streams = []
        for s in symbols:
            streams += [f"{s}@aggTrade", f"{s}@markPrice@1s", f"{s}@forceOrder"]
        url = f"{BINANCE_WS_URL}?streams={'/'.join(streams)}"
        async with websockets.connect(url, open_timeout=15, ping_interval=None, close_timeout=5, max_queue=4096, max_size=2 ** 22) as ws:
            self._sockets["binance"] = ws
            self.state["binance"].connected = True
            logger.info(f"[BINANCE] Connected: {', '.join(s.upper() for s in symbols)}")
            await self._recv_loop("binance", ws, self._on_binance, idle_timeout=60.0)

    def _on_binance(self, msg: Dict[str, Any], local_ts: int) -> None:
        data = msg.get("data") or {}
        event = data.get("e")
        if event == "aggTrade":
            self.sink("x_trades", {
                "exchange": "binance",
                "symbol": data.get("s", ""),
                "trade_id": str(data.get("a", "")),
                "px": _f(data.get("p")),
                "qty": _f(data.get("q")),
                "side": "sell" if data.get("m") else "buy",
                "count": max(1, _i(data.get("l")) - _i(data.get("f")) + 1),
                "ts": _i(data.get("T")),
                "local_ts": local_ts,
            })
        elif event == "markPriceUpdate":
            symbol = data.get("s", "")
            mark = _f(data.get("p"))
            self._binance_mark[symbol] = mark
            self.sink("x_ticker", {
                "exchange": "binance",
                "symbol": symbol,
                "mark_px": mark,
                "index_px": _f(data.get("i")),
                "funding_rate": _f(data.get("r")),
                "next_funding_ts": _i(data.get("T")),
                "ts": _i(data.get("E")),
                "local_ts": local_ts,
            })
        elif event == "forceOrder":
            order = data.get("o") or {}
            side = str(order.get("S", "")).lower()
            self.sink("x_liquidations", {
                "exchange": "binance",
                "symbol": order.get("s", ""),
                "side": side,
                "raw_side": order.get("S", ""),
                "px": _f(order.get("p")),
                "avg_px": _f(order.get("ap")),
                "qty": _f(order.get("z")) or _f(order.get("q")),
                "status": order.get("X", ""),
                "ts": _i(order.get("T")),
                "local_ts": local_ts,
            })

    def _fetch_binance_oi(self, symbol: str) -> Dict[str, Any]:
        url = f"{BINANCE_REST_URL}/fapi/v1/openInterest?symbol={symbol}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=HTTP_HEADERS), timeout=10) as resp:
            return json.loads(resp.read())

    async def _binance_oi_loop(self) -> None:
        state = self.state["binance"]
        while not self.stop_event.is_set():
            cycle = time.monotonic()
            for symbol in self.symbols():
                if self.stop_event.is_set():
                    break
                try:
                    data = await asyncio.to_thread(self._fetch_binance_oi, symbol)
                    oi = _f(data.get("openInterest"))
                    mark = self._binance_mark.get(symbol, 0.0)
                    self.sink("x_open_interest", {
                        "exchange": "binance",
                        "symbol": symbol,
                        "oi": oi,
                        "oi_usd": oi * mark if mark else 0.0,
                        "ts": _i(data.get("time")),
                        "local_ts": int(time.time() * 1000),
                    })
                except Exception as exc:
                    state.error(f"openInterest {symbol}: {exc}")
                    logger.warning(f"[BINANCE] openInterest {symbol} failed: {exc}")
            await self._sleep(self.oi_poll_sec - (time.monotonic() - cycle))

    async def _bybit_session(self) -> None:
        symbols = self.symbols()
        topics = []
        for s in symbols:
            topics += [f"publicTrade.{s}", f"tickers.{s}", f"allLiquidation.{s}"]
        self._bybit_tickers.clear()
        async with websockets.connect(BYBIT_WS_URL, open_timeout=15, ping_interval=None, close_timeout=5, max_queue=4096, max_size=2 ** 22) as ws:
            self._sockets["bybit"] = ws
            for i in range(0, len(topics), 10):
                await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i + 10]}))
            self.state["bybit"].connected = True
            logger.info(f"[BYBIT] Connected: {', '.join(symbols)}")
            pinger = asyncio.ensure_future(self._bybit_ping(ws))
            try:
                await self._recv_loop("bybit", ws, self._on_bybit, idle_timeout=60.0)
            finally:
                pinger.cancel()
                await asyncio.gather(pinger, return_exceptions=True)

    async def _bybit_ping(self, ws: Any) -> None:
        while not self.stop_event.is_set():
            await self._sleep(20.0)
            await ws.send(json.dumps({"op": "ping"}))

    def _on_bybit(self, msg: Dict[str, Any], local_ts: int) -> None:
        topic = str(msg.get("topic", ""))
        if not topic:
            if msg.get("op") == "subscribe" and not msg.get("success", True):
                self.state["bybit"].error(f"subscribe: {msg.get('ret_msg')}")
                logger.warning(f"[BYBIT] Subscribe rejected: {msg.get('ret_msg')}")
            return
        if topic.startswith("publicTrade."):
            for t in msg.get("data") or []:
                self.sink("x_trades", {
                    "exchange": "bybit",
                    "symbol": t.get("s", ""),
                    "trade_id": str(t.get("i", "")),
                    "px": _f(t.get("p")),
                    "qty": _f(t.get("v")),
                    "side": str(t.get("S", "")).lower(),
                    "count": 1,
                    "ts": _i(t.get("T")),
                    "local_ts": local_ts,
                })
        elif topic.startswith("tickers."):
            self._on_bybit_ticker(msg, local_ts)
        elif topic.startswith("allLiquidation."):
            for liq in msg.get("data") or []:
                raw_side = str(liq.get("S", ""))
                self.sink("x_liquidations", {
                    "exchange": "bybit",
                    "symbol": liq.get("s", ""),
                    "side": "sell" if raw_side == "Buy" else "buy",
                    "raw_side": raw_side,
                    "px": _f(liq.get("p")),
                    "avg_px": _f(liq.get("p")),
                    "qty": _f(liq.get("v")),
                    "status": "FILLED",
                    "ts": _i(liq.get("T")),
                    "local_ts": local_ts,
                })

    def _on_bybit_ticker(self, msg: Dict[str, Any], local_ts: int) -> None:
        data = msg.get("data") or {}
        symbol = data.get("symbol", "")
        if not symbol:
            return
        if msg.get("type") == "snapshot":
            self._bybit_tickers[symbol] = dict(data)
        else:
            self._bybit_tickers.setdefault(symbol, {}).update(data)
        state = self._bybit_tickers[symbol]
        ts = _i(msg.get("ts"), local_ts)
        oi = state.get("openInterest")
        if oi is not None and oi != self._bybit_last_oi.get(symbol):
            self._bybit_last_oi[symbol] = oi
            self.sink("x_open_interest", {
                "exchange": "bybit",
                "symbol": symbol,
                "oi": _f(oi),
                "oi_usd": _f(state.get("openInterestValue")),
                "ts": ts,
                "local_ts": local_ts,
            })
        if local_ts - self._bybit_last_ticker_write.get(symbol, 0) >= self.ticker_sample_ms:
            self._bybit_last_ticker_write[symbol] = local_ts
            self.sink("x_ticker", {
                "exchange": "bybit",
                "symbol": symbol,
                "mark_px": _f(state.get("markPrice")),
                "index_px": _f(state.get("indexPrice")),
                "funding_rate": _f(state.get("fundingRate")),
                "next_funding_ts": _i(state.get("nextFundingTime")),
                "ts": ts,
                "local_ts": local_ts,
            })


class PositioningPoller:
    """Binance futures-data and Bybit account-ratio statistics of completed 5-minute periods (long format).

    Rows: ``exchange, symbol, metric, period, ts, field, value, local_ts``; ``ts`` is the period stamp
    reported by the venue. Already written points are skipped across restarts via ``state_path``.
    """

    def __init__(
        self,
        venues: List[str],
        state_path: Optional[Path] = None,
        limit: int = 30,
        pause_sec: float = 0.3,
        fetch: Callable[[str], Any] = http_json,
    ):
        self.venues = list(venues)
        self.state_path = state_path
        self.limit = limit
        self.pause_sec = pause_sec
        self.fetch = fetch
        self.errors = 0
        self.last_ts: Dict[str, int] = self._load_state()

    def _load_state(self) -> Dict[str, int]:
        if self.state_path is None:
            return {}
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                return {str(k): int(v) for k, v in json.load(f).items()}
        except FileNotFoundError:
            return {}
        except Exception as exc:
            logger.warning(f"Positioning state unreadable ({exc}). Starting fresh.")
            return {}

    def _save_state(self) -> None:
        if self.state_path is None:
            return
        try:
            tmp = self.state_path.with_name(f"{self.state_path.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.last_ts, f)
            os.replace(tmp, self.state_path)
        except OSError as exc:
            logger.debug(f"Positioning state write notice: {exc}")

    def jobs(self, symbols: List[str]) -> List[Tuple[str, str, str, List[str], str]]:
        """(venue, metric, url, fields, symbol) for every venue metric and symbol."""
        out: List[Tuple[str, str, str, List[str], str]] = []
        for symbol in symbols:
            if "binance" in self.venues:
                query = urllib.parse.urlencode({"symbol": symbol, "period": "5m", "limit": self.limit})
                out += [("binance", metric, f"{BINANCE_REST_URL}{path}?{query}", fields, symbol) for metric, path, fields in BINANCE_POSITIONING]
            if "bybit" in self.venues:
                query = urllib.parse.urlencode({"category": "linear", "symbol": symbol, "period": "5min", "limit": self.limit})
                out += [("bybit", metric, f"{BYBIT_REST_URL}{path}?{query}", fields, symbol) for metric, path, fields in BYBIT_POSITIONING]
        return out

    @staticmethod
    def points(venue: str, payload: Any) -> List[Dict[str, Any]]:
        if venue == "bybit":
            if not isinstance(payload, dict) or payload.get("retCode") != 0:
                raise ValueError(f"Bybit error: {payload.get('retMsg') if isinstance(payload, dict) else payload}")
            return list((payload.get("result") or {}).get("list") or [])
        if not isinstance(payload, list):
            raise ValueError(f"Binance error: {payload}")
        return payload

    def poll(self, symbols: List[str], stopped: Callable[[], bool] = lambda: False) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for venue, metric, url, fields, symbol in self.jobs(symbols):
            if stopped():
                break
            key = f"{venue}|{metric}|{symbol}"
            try:
                points = self.points(venue, self.fetch(url))
            except Exception as exc:
                self.errors += 1
                logger.warning(f"[POSITIONING] {key} failed: {exc}")
                time.sleep(self.pause_sec)
                continue
            local_ts = int(time.time() * 1000)
            last = self.last_ts.get(key, 0)
            newest = last
            for point in points:
                ts = _i(point.get("timestamp"))
                if ts <= last or ts + POSITIONING_PERIOD_MS > local_ts:
                    continue
                newest = max(newest, ts)
                for name in fields:
                    rows.append({
                        "exchange": venue,
                        "symbol": symbol,
                        "metric": metric,
                        "period": "5m",
                        "ts": ts,
                        "field": name,
                        "value": _f(point.get(name), float("nan")),
                        "local_ts": local_ts,
                    })
            self.last_ts[key] = newest
            time.sleep(self.pause_sec)
        if rows:
            self._save_state()
        return rows
