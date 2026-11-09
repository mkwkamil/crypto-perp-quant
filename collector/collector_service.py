import argparse
import asyncio
import email.utils
import json
import logging
import math
import os
import re
import shutil
import signal
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Deque, Dict, List, Optional, Pattern, Set

import websockets
from websockets.exceptions import ConnectionClosed

from src.features import RealTimeFeatureEngine
from src.instruments import (
    CONFIG_FILENAME,
    DEFAULT_SPOT,
    DEFAULT_SWAPS,
    base_ccy,
    describe_contract,
    fetch_instrument,
    inst_type_of,
    load_config,
    load_config_resilient,
    save_last_good,
)
from src.lock import CollectorLock
from src.orderbook import L2OrderBookState
from src.storage import ParquetStorageEngine

logger = logging.getLogger("OKXCollector.Service")

OKX_OPS_PER_HOUR_SOFT_LIMIT = 400
RESYNC_BACKOFF_MAX_SEC = 300.0
RESYNC_STABLE_SEC = 60.0
DISABLED_RETRY_SEC = 3600.0
META_IDLE_POLL_SEC = 3.0
META_RETRY_MAX_SEC = 300.0
OKX_INSTRUMENT_NOT_FOUND_WS_CODE = "60018"
INST_ID_IN_MSG_RE = re.compile(r"instId:\s*([A-Za-z0-9\-]+)")

NEWS_FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("CoinTelegraph", "https://cointelegraph.com/rss"),
]

COIN_ALIASES: Dict[str, List[str]] = {
    "BTC": ["btc", "bitcoin"],
    "ETH": ["eth", "ether", "ethereum"],
    "SOL": ["sol", "solana"],
    "XRP": ["xrp", "ripple"],
    "DOGE": ["doge", "dogecoin"],
    "ADA": ["ada", "cardano"],
    "AVAX": ["avax", "avalanche"],
    "LINK": ["chainlink"],
    "DOT": ["polkadot"],
    "TON": ["toncoin"],
    "SUI": ["sui"],
    "LTC": ["ltc", "litecoin"],
    "BNB": ["bnb", "binance coin"],
    "TRX": ["trx", "tron"],
    "PEPE": ["pepe"],
}

BULLISH_WORDS = ["surge", "rally", "bull", "bullish", "inflow", "ath", "all-time high", "jump", "record", "soar", "gain", "approve", "approval"]
BEARISH_WORDS = ["drop", "crash", "bear", "bearish", "outflow", "hack", "exploit", "sec", "ban", "dump", "fall", "plunge", "slump", "lawsuit", "liquidation"]
HIGH_IMPACT_WORDS = ["fomc", "fed", "powell", "cpi", "ppi", "rate cut", "rate hike", "hike", "war", "etf", "approval", "tariff", "sec", "nfp", "payrolls"]


def _word_pattern(words: List[str]) -> Pattern[str]:
    body = "|".join(re.escape(w) for w in sorted(words, key=len, reverse=True))
    return re.compile(r"\b(?:" + body + r")(?:s|es|ed|ing)?\b", re.IGNORECASE)


BULLISH_RE = _word_pattern(BULLISH_WORDS)
BEARISH_RE = _word_pattern(BEARISH_WORDS)
HIGH_IMPACT_RE = _word_pattern(HIGH_IMPACT_WORDS)


def _safe_str(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8", errors="replace")
    return str(val).encode("utf-8", errors="replace").decode("utf-8")


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val in (None, ""):
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    if val in (None, ""):
        return default
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


def _parse_pub_date_ms(raw: str) -> Optional[int]:
    if not raw:
        return None
    try:
        dt = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


class MultiInstrumentCollector:
    def __init__(
        self,
        spot_instruments: List[str],
        swap_instruments: List[str],
        data_dir: Path,
        config_path: Path,
        orderbook_depth: int = 50,
        flush_interval_sec: float = 60.0,
        buffer_limit_per_stream: int = 5000,
        ws_url: str = "wss://ws.okx.com:8443/ws/v5/public",
        ping_interval_sec: float = 20.0,
        ping_timeout_sec: float = 30.0,
        stall_timeout_sec: float = 90.0,
        snapshot_timeout_sec: float = 30.0,
        news_interval_sec: float = 180.0,
        min_free_gb: float = 2.0,
        retention_days: int = 0,
    ):
        self.data_dir = data_dir
        self.config_path = config_path
        self.orderbook_depth = orderbook_depth
        self.flush_interval_sec = flush_interval_sec
        self.buffer_limit = buffer_limit_per_stream
        self.ws_url = ws_url
        self.ping_interval_sec = ping_interval_sec
        self.ping_timeout_sec = ping_timeout_sec
        self.stall_timeout_sec = stall_timeout_sec
        self.snapshot_timeout_sec = snapshot_timeout_sec
        self.news_interval_sec = news_interval_sec
        self.min_free_gb = min_free_gb
        self.retention_days = retention_days

        self.storage = ParquetStorageEngine(data_dir)
        self._stop_event = asyncio.Event()
        self._ws: Any = None
        self._bg_tasks: Set[asyncio.Task] = set()
        self._resyncing: Set[str] = set()
        self._resync_failures: Dict[str, int] = {}
        self._last_resync_at: Dict[str, float] = {}
        self._disabled: Dict[str, float] = {}
        self._ops_sent: Deque[float] = deque()
        self._last_budget_warn = -math.inf
        self._meta_wakeup = asyncio.Event()
        self._config_mtime = self._read_config_mtime()

        self.spot_instruments: List[str] = list(spot_instruments)
        self.swap_instruments: List[str] = list(swap_instruments)
        self.all_instruments: Set[str] = set(self.spot_instruments) | set(self.swap_instruments)
        self.instrument_meta: Dict[str, Dict[str, Any]] = {}
        self.orderbook_states: Dict[str, L2OrderBookState] = {}
        self.feature_engines: Dict[str, RealTimeFeatureEngine] = {}
        for inst in self.all_instruments:
            self._init_instrument(inst)

        now = time.monotonic()
        self.buffers: Dict[str, List[Dict[str, Any]]] = {
            "orderbook": [],
            "trades": [],
            "funding": [],
            "liquidations": [],
            "signals": [],
            "news": [],
        }
        self.last_flush_ts: Dict[str, float] = {k: now for k in self.buffers}
        self.stream_counts: Dict[str, int] = {k: 0 for k in self.buffers}
        self.last_data_local_ts: Dict[str, int] = {}
        self._last_data_monotonic = now
        self.start_time = time.time()
        self.ws_connected_since: Optional[float] = None
        self.reconnect_count = 0
        self.resync_count = 0
        self.handler_errors = 0
        self.subscription_errors: Deque[Dict[str, Any]] = deque(maxlen=20)
        self.disk_free_gb: Optional[float] = None
        self.data_dir_size_gb: Optional[float] = None
        self.removed_partitions: Deque[str] = deque(maxlen=50)
        self.status_file = self.data_dir / ".collector_status.json"

        self._news_state_file = self.data_dir / ".news_seen.json"
        self._seen_news: Deque[str] = deque(maxlen=3000)
        self._seen_news_set: Set[str] = set()
        self._coin_patterns: Dict[str, Pattern[str]] = {}
        self._load_news_state()

    def _spawn(self, coro: Awaitable[Any]) -> asyncio.Task:
        task = asyncio.ensure_future(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def _sleep_or_stop(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=max(0.0, seconds))
        except asyncio.TimeoutError:
            pass

    def _init_instrument(self, inst: str) -> None:
        meta = self.instrument_meta.get(inst)
        self.orderbook_states[inst] = L2OrderBookState(instrument=inst, depth=self.orderbook_depth)
        self.feature_engines[inst] = RealTimeFeatureEngine(
            instrument=inst,
            window_ms=60000,
            contract_value=float(meta["ct_val"]) if meta else 1.0,
            inverse=bool(meta["inverse"]) if meta else False,
            meta_ready=meta is not None or inst_type_of(inst) == "SPOT",
        )
        self._resync_failures.pop(inst, None)
        self._last_resync_at.pop(inst, None)
        self._disabled.pop(inst, None)

    def _drop_instrument(self, inst: str) -> None:
        self.orderbook_states.pop(inst, None)
        self.feature_engines.pop(inst, None)
        self._resyncing.discard(inst)
        self.last_data_local_ts.pop(inst, None)
        self.instrument_meta.pop(inst, None)
        self._resync_failures.pop(inst, None)
        self._last_resync_at.pop(inst, None)
        self._disabled.pop(inst, None)

    def _flush_stream(self, stream_key: str) -> None:
        buf = self.buffers[stream_key]
        if not buf:
            return
        count = len(buf)
        self.buffers[stream_key] = []
        self.last_flush_ts[stream_key] = time.monotonic()
        self.stream_counts[stream_key] += count
        self.storage.schedule_flush(stream_key, buf)

    def _check_and_flush(self, stream_key: str) -> None:
        if len(self.buffers[stream_key]) >= self.buffer_limit:
            self._flush_stream(stream_key)

    def flush_expired(self) -> None:
        now = time.monotonic()
        for stream_key, buf in list(self.buffers.items()):
            if buf and (now - self.last_flush_ts[stream_key]) >= self.flush_interval_sec:
                self._flush_stream(stream_key)

    @staticmethod
    def _args_for(inst: str, kind: str) -> List[Dict[str, str]]:
        args = [
            {"channel": "books", "instId": inst},
            {"channel": "trades", "instId": inst},
        ]
        if kind == "SWAP":
            args.append({"channel": "funding-rate", "instId": inst})
        return args

    @staticmethod
    def _liquidation_arg() -> Dict[str, str]:
        return {"channel": "liquidation-orders", "instType": "SWAP"}

    def _subscription_groups(self) -> List[List[Dict[str, str]]]:
        groups = [self._args_for(i, "SPOT") for i in self.spot_instruments]
        groups += [self._args_for(s, "SWAP") for s in self.swap_instruments]
        if self.swap_instruments:
            groups.append([self._liquidation_arg()])
        return groups

    async def _send_op(self, ws: Any, op: str, groups: List[List[Dict[str, str]]]) -> None:
        for group in groups:
            if group:
                await ws.send(json.dumps({"op": op, "args": group}))
                self._ops_sent.append(time.monotonic())
                await asyncio.sleep(0.05)

    def _ops_last_hour(self) -> int:
        cutoff = time.monotonic() - 3600.0
        while self._ops_sent and self._ops_sent[0] < cutoff:
            self._ops_sent.popleft()
        return len(self._ops_sent)

    def _ops_budget_ok(self, needed: int) -> bool:
        return self._ops_last_hour() + needed <= OKX_OPS_PER_HOUR_SOFT_LIMIT

    def _schedule_resync(self, inst_id: str) -> None:
        state = self.orderbook_states.get(inst_id)
        ws = self._ws
        if state is None or ws is None or inst_id in self._resyncing or inst_id in self._disabled:
            return
        now = time.monotonic()
        if state.stable_duration() >= RESYNC_STABLE_SEC:
            self._resync_failures[inst_id] = 0
        failures = self._resync_failures.get(inst_id, 0)
        delay = 0.0 if failures == 0 else min(2.0 ** (failures - 1), RESYNC_BACKOFF_MAX_SEC)
        if now - self._last_resync_at.get(inst_id, -math.inf) < delay:
            return
        if not self._ops_budget_ok(2):
            if now - self._last_budget_warn >= 60.0:
                self._last_budget_warn = now
                logger.warning(f"Resync of {inst_id} deferred: OKX subscribe budget nearly exhausted ({self._ops_last_hour()}/h).")
            return
        self._resync_failures[inst_id] = failures + 1
        self._last_resync_at[inst_id] = now
        self._resyncing.add(inst_id)
        state.reset()
        self._spawn(self._resync_orderbook(inst_id, ws, failures + 1))

    async def _resync_orderbook(self, inst_id: str, ws: Any, attempt: int) -> None:
        self.resync_count += 1
        logger.warning(f"OrderBook out of sync on {inst_id} (attempt #{attempt}). Resubscribing books channel...")
        try:
            arg = [{"channel": "books", "instId": inst_id}]
            await self._send_op(ws, "unsubscribe", [arg])
            await asyncio.sleep(0.25)
            if self._ws is not ws or inst_id not in self.orderbook_states or inst_id in self._disabled:
                return
            self.orderbook_states[inst_id].reset()
            await self._send_op(ws, "subscribe", [arg])
        except Exception as exc:
            logger.warning(f"Resync of {inst_id} failed ({exc}). Will retry via watchdog/reconnect.")
        finally:
            if self._ws is ws:
                self._resyncing.discard(inst_id)

    def _disable_instrument(self, inst_id: str, reason: str) -> None:
        if inst_id not in self.all_instruments or inst_id in self._disabled:
            return
        self._disabled[inst_id] = time.monotonic()
        self._resyncing.discard(inst_id)
        state = self.orderbook_states.get(inst_id)
        if state is not None:
            state.reset()
        logger.critical(
            f"[INSTRUMENT] {inst_id} disabled ({reason}). Retrying in {DISABLED_RETRY_SEC / 60:.0f} min. "
            f"Remove it with: ./manage_pairs.sh remove {inst_id}"
        )

    async def _resubscribe_instrument(self, inst_id: str, ws: Any) -> None:
        if inst_id not in self.all_instruments or ws is None:
            return
        kind = "SWAP" if inst_id in self.swap_instruments else "SPOT"
        state = self.orderbook_states.get(inst_id)
        if state is not None:
            state.reset()
        try:
            await self._send_op(ws, "subscribe", [self._args_for(inst_id, kind)])
            logger.info(f"[INSTRUMENT] Re-subscribed {inst_id}.")
        except Exception as exc:
            logger.warning(f"Re-subscribe of {inst_id} failed ({exc}). Will apply on reconnect.")

    def add_orderbook(self, payload: Dict[str, Any]) -> None:
        action = _safe_str(payload.get("action", "snapshot"))
        inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        state = self.orderbook_states.get(inst_id)
        feat = self.feature_engines.get(inst_id)
        if state is None or feat is None or inst_id in self._resyncing:
            return

        local_ts = int(time.time() * 1000)
        self.last_data_local_ts[inst_id] = local_ts

        for entry in payload.get("data", []):
            record = state.apply_entry(action, entry, local_ts)
            if state.needs_resync:
                self._schedule_resync(inst_id)
                return
            if record is not None:
                self.buffers["orderbook"].append(record)
                self.buffers["signals"].append(feat.on_orderbook(record))

        self._check_and_flush("orderbook")
        self._check_and_flush("signals")

    def add_trades(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["trades"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id not in self.all_instruments:
                continue

            px = _safe_float(entry.get("px"))
            sz = _safe_float(entry.get("sz"))
            side = _safe_str(entry.get("side", ""))
            ts = _safe_int(entry.get("ts"), 0)
            count = _safe_int(entry.get("count"), 1)

            engine = self.feature_engines.get(inst_id)
            if engine is not None:
                engine.on_trade(px=px, sz=sz, side=side, ts=ts, count=count)
            self.last_data_local_ts[inst_id] = local_ts

            buf.append({
                "instId": inst_id,
                "tradeId": _safe_str(entry.get("tradeId", "")),
                "px": px,
                "sz": sz,
                "side": side,
                "ts": ts,
                "local_ts": local_ts,
                "count": count,
            })

        self._check_and_flush("trades")

    def add_funding(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["funding"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id not in self.all_instruments:
                continue
            funding_rate = _safe_float(entry.get("fundingRate"))
            engine = self.feature_engines.get(inst_id)
            if engine is not None:
                engine.on_funding(funding_rate)

            buf.append({
                "instId": inst_id,
                "instType": _safe_str(entry.get("instType", "SWAP")),
                "fundingRate": funding_rate,
                "nextFundingRate": _safe_float(entry.get("nextFundingRate")),
                "minFundingRate": _safe_float(entry.get("minFundingRate")),
                "maxFundingRate": _safe_float(entry.get("maxFundingRate")),
                "premium": _safe_float(entry.get("premium")),
                "settFundingRate": _safe_float(entry.get("settFundingRate")),
                "settState": _safe_str(entry.get("settState", "")),
                "method": _safe_str(entry.get("method", "")),
                "fundingTime": _safe_int(entry.get("fundingTime"), 0),
                "nextFundingTime": _safe_int(entry.get("nextFundingTime"), 0),
                "ts": _safe_int(entry.get("ts"), 0),
                "local_ts": local_ts,
            })

        self._check_and_flush("funding")

    def add_liquidations(self, payload: Dict[str, Any]) -> None:
        local_ts = int(time.time() * 1000)
        buf = self.buffers["liquidations"]

        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", ""))
            if inst_id not in self.all_instruments:
                continue
            inst_type = _safe_str(entry.get("instType", "SWAP"))
            uly = _safe_str(entry.get("uly", ""))
            total_loss = _safe_float(entry.get("totalLoss"))
            engine = self.feature_engines.get(inst_id)

            for detail in entry.get("details", []):
                side = _safe_str(detail.get("side", ""))
                sz = _safe_float(detail.get("sz"))
                bk_px = _safe_float(detail.get("bkPx"))
                ts = _safe_int(detail.get("ts"), 0)
                if engine is not None:
                    engine.on_liquidation(sz=sz, side=side, ts=ts, px=bk_px)

                buf.append({
                    "instId": inst_id,
                    "instType": inst_type,
                    "uly": uly,
                    "totalLoss": total_loss,
                    "side": side,
                    "posSide": _safe_str(detail.get("posSide", "")),
                    "bkPx": bk_px,
                    "sz": sz,
                    "bkLoss": _safe_float(detail.get("bkLoss")),
                    "ccy": _safe_str(detail.get("ccy", "")),
                    "ts": ts,
                    "local_ts": local_ts,
                })

        self._check_and_flush("liquidations")

    def _load_news_state(self) -> None:
        try:
            with open(self._news_state_file, "r", encoding="utf-8") as f:
                items = json.load(f)
            for key in items[-self._seen_news.maxlen:]:
                self._remember_news(str(key))
        except FileNotFoundError:
            pass
        except Exception as exc:
            logger.warning(f"News dedupe state unreadable ({exc}). Starting fresh.")

    def _save_news_state(self) -> None:
        try:
            tmp = self._news_state_file.with_name(f"{self._news_state_file.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(list(self._seen_news), f)
            os.replace(tmp, self._news_state_file)
        except Exception as exc:
            logger.debug(f"News state write notice: {exc}")

    def _remember_news(self, key: str) -> None:
        if key in self._seen_news_set:
            return
        if len(self._seen_news) == self._seen_news.maxlen:
            self._seen_news_set.discard(self._seen_news[0])
        self._seen_news.append(key)
        self._seen_news_set.add(key)

    def _coin_pattern(self, coin: str) -> Pattern[str]:
        pattern = self._coin_patterns.get(coin)
        if pattern is None:
            aliases = set(COIN_ALIASES.get(coin, []))
            if len(coin) >= 3:
                aliases.add(coin.lower())
            if not aliases:
                aliases.add(coin.lower())
            pattern = _word_pattern(sorted(aliases))
            self._coin_patterns[coin] = pattern
        return pattern

    def _classify_news(self, src_name: str, title: str, link: str, pub_date: str, local_ts: int) -> Dict[str, Any]:
        sentiment = "NEUTRAL"
        bull = len(BULLISH_RE.findall(title))
        bear = len(BEARISH_RE.findall(title))
        if bull > bear:
            sentiment = "BULLISH"
        elif bear > bull:
            sentiment = "BEARISH"
        impact = "HIGH" if HIGH_IMPACT_RE.search(title) else "MEDIUM"

        coins = sorted({base_ccy(i) for i in self.all_instruments} | {"BTC", "ETH", "SOL"})
        related = [c for c in coins if self._coin_pattern(c).search(title)]

        pub_ts = _parse_pub_date_ms(pub_date)
        return {
            "ts": pub_ts if pub_ts is not None else local_ts,
            "local_ts": local_ts,
            "source": src_name,
            "title": title,
            "pub_date": pub_date,
            "sentiment": sentiment,
            "impact": impact,
            "related_symbols": ",".join(related) if related else "CRYPTO",
            "link": link,
        }

    @staticmethod
    def _fetch_news_sync() -> List[Dict[str, str]]:
        items: List[Dict[str, str]] = []
        for src_name, url in NEWS_FEEDS:
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 OKX-Quant-Collector/3.0"})
                with urllib.request.urlopen(req, timeout=8.0) as resp:
                    xml_bytes = resp.read(5_000_000)
                root = ET.fromstring(xml_bytes)
                for item in root.findall(".//item")[:30]:
                    title = (item.findtext("title") or "").strip()
                    if not title:
                        continue
                    items.append({
                        "source": src_name,
                        "title": title,
                        "link": (item.findtext("link") or "").strip(),
                        "pub_date": (item.findtext("pubDate") or "").strip(),
                    })
            except Exception as exc:
                logger.warning(f"RSS fetch {src_name} failed: {exc}")
        return items

    async def _fetch_news(self) -> None:
        raw_items = await asyncio.to_thread(self._fetch_news_sync)
        local_ts = int(time.time() * 1000)
        new_items = []
        for item in raw_items:
            key = item["link"] or f"{item['source']}|{item['title']}"
            if key in self._seen_news_set:
                continue
            self._remember_news(key)
            new_items.append(self._classify_news(item["source"], item["title"], item["link"], item["pub_date"], local_ts))

        if new_items:
            self.buffers["news"].extend(new_items)
            self._check_and_flush("news")
            self._save_news_state()
            logger.info(f"[NEWS] {len(new_items)} new headlines")

    async def _news_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self._fetch_news()
            except Exception as exc:
                logger.warning(f"News loop error: {exc}")
            await self._sleep_or_stop(self.news_interval_sec)

    async def _heartbeat_loop(self, ws: Any) -> None:
        try:
            while not self._stop_event.is_set():
                await self._sleep_or_stop(self.ping_interval_sec)
                if self._stop_event.is_set():
                    return
                await ws.send("ping")
        except Exception:
            return

    async def _periodic_flush_loop(self) -> None:
        check_interval = min(5.0, max(0.5, self.flush_interval_sec / 4.0))
        while not self._stop_event.is_set():
            await self._sleep_or_stop(check_interval)
            self.flush_expired()

    def _read_config_mtime(self) -> int:
        try:
            return self.config_path.stat().st_mtime_ns
        except OSError:
            return 0

    async def _config_watch_loop(self) -> None:
        while not self._stop_event.is_set():
            await self._sleep_or_stop(3.0)
            mtime = self._read_config_mtime()
            if mtime == 0 or mtime == self._config_mtime:
                continue
            self._config_mtime = mtime
            try:
                spot, swaps = load_config(self.config_path)
            except Exception as exc:
                logger.error(f"[CONFIG] {self.config_path} is invalid ({exc}). Keeping current instruments.")
                continue
            try:
                await asyncio.to_thread(save_last_good, self.config_path, spot, swaps)
            except Exception as exc:
                logger.warning(f"[CONFIG] Could not store last-good config copy: {exc}")
            try:
                await self._apply_instruments(spot, swaps)
            except Exception as exc:
                logger.error(f"[CONFIG] Failed to apply instruments: {exc}", exc_info=True)

    async def _apply_instruments(self, new_spot: List[str], new_swaps: List[str]) -> None:
        old_spot, old_swaps = set(self.spot_instruments), set(self.swap_instruments)
        added_spot = [i for i in new_spot if i not in old_spot]
        removed_spot = [i for i in self.spot_instruments if i not in set(new_spot)]
        added_swaps = [i for i in new_swaps if i not in old_swaps]
        removed_swaps = [i for i in self.swap_instruments if i not in set(new_swaps)]
        if not (added_spot or removed_spot or added_swaps or removed_swaps):
            return

        unsub = [self._args_for(i, "SPOT") for i in removed_spot] + [self._args_for(i, "SWAP") for i in removed_swaps]
        sub = [self._args_for(i, "SPOT") for i in added_spot] + [self._args_for(i, "SWAP") for i in added_swaps]
        if old_swaps and not new_swaps:
            unsub.append([self._liquidation_arg()])
        if new_swaps and not old_swaps:
            sub.append([self._liquidation_arg()])

        self.spot_instruments = list(new_spot)
        self.swap_instruments = list(new_swaps)
        self.all_instruments = set(new_spot) | set(new_swaps)
        for inst in removed_spot + removed_swaps:
            self._drop_instrument(inst)
        for inst in added_spot + added_swaps:
            self._init_instrument(inst)

        logger.info(
            f"[CONFIG] Instruments updated live | +spot={added_spot} -spot={removed_spot} "
            f"+swaps={added_swaps} -swaps={removed_swaps}"
        )

        ws = self._ws
        if ws is not None:
            try:
                await self._send_op(ws, "unsubscribe", unsub)
                await self._send_op(ws, "subscribe", sub)
            except Exception as exc:
                logger.warning(f"[CONFIG] Live (un)subscribe failed ({exc}). Will apply on reconnect.")

        if added_spot or added_swaps:
            self._meta_wakeup.set()
        self._write_status_file()

    async def _refresh_meta(self, instruments: List[str]) -> int:
        failed = 0
        for inst in instruments:
            if inst not in self.all_instruments:
                continue
            try:
                meta = await asyncio.to_thread(fetch_instrument, inst)
            except Exception as exc:
                failed += 1
                logger.warning(f"Instrument metadata for {inst} unavailable ({exc}). Will retry.")
                continue
            if inst not in self.all_instruments:
                continue
            if not meta:
                failed += 1
                self._disable_instrument(inst, "not listed on OKX REST /public/instruments")
                continue
            info = describe_contract(meta)
            self.instrument_meta[inst] = info
            engine = self.feature_engines.get(inst)
            if engine is not None:
                engine.set_contract(float(info["ct_val"]), bool(info["inverse"]))
            logger.info(f"[META] {inst} ct_val={info['ct_val']} {info['ct_val_ccy']} inverse={info['inverse']} state={info['state']}")
            if inst in self._disabled:
                self._disabled.pop(inst, None)
                self._spawn(self._resubscribe_instrument(inst, self._ws))
        return failed

    async def _meta_loop(self) -> None:
        delay = META_IDLE_POLL_SEC
        while not self._stop_event.is_set():
            missing = [i for i in sorted(self.all_instruments) if i not in self.instrument_meta]
            if missing:
                try:
                    failed = await self._refresh_meta(missing)
                except Exception as exc:
                    logger.warning(f"Metadata loop error: {exc}")
                    failed = len(missing)
                delay = min(max(delay, 5.0) * 2.0, META_RETRY_MAX_SEC) if failed else META_IDLE_POLL_SEC
            else:
                delay = META_IDLE_POLL_SEC
            try:
                await asyncio.wait_for(self._meta_wakeup.wait(), timeout=delay)
                delay = META_IDLE_POLL_SEC
            except asyncio.TimeoutError:
                pass
            self._meta_wakeup.clear()

    def _date_partitions(self) -> Dict[str, List[Path]]:
        result: Dict[str, List[Path]] = {}
        for stream_dir in self.data_dir.glob("stream=*"):
            if not stream_dir.is_dir():
                continue
            for date_dir in stream_dir.glob("date=*"):
                if date_dir.is_dir():
                    result.setdefault(date_dir.name.split("=", 1)[1], []).append(date_dir)
        return result

    def _dir_size_bytes(self) -> int:
        total = 0
        for root, _, files in os.walk(self.data_dir):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(root, name))
                except OSError:
                    pass
        return total

    def _disk_guard_sync(self) -> List[str]:
        removed: List[str] = []
        now_utc = datetime.now(timezone.utc)
        today = now_utc.strftime("%Y-%m-%d")
        partitions = self._date_partitions()

        if self.retention_days > 0:
            cutoff = (now_utc - timedelta(days=self.retention_days)).strftime("%Y-%m-%d")
            for date_str in sorted(partitions):
                if date_str < cutoff:
                    for p in partitions[date_str]:
                        shutil.rmtree(p, ignore_errors=True)
                    removed.append(date_str)

        free_gb = shutil.disk_usage(self.data_dir).free / 1024 ** 3
        if self.min_free_gb > 0 and free_gb < self.min_free_gb:
            for date_str in sorted(partitions):
                if date_str >= today or date_str in removed:
                    continue
                for p in partitions[date_str]:
                    shutil.rmtree(p, ignore_errors=True)
                removed.append(date_str)
                free_gb = shutil.disk_usage(self.data_dir).free / 1024 ** 3
                if free_gb >= self.min_free_gb:
                    break

        self.disk_free_gb = round(free_gb, 2)
        self.data_dir_size_gb = round(self._dir_size_bytes() / 1024 ** 3, 3)
        return removed

    async def _disk_guard_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                removed = await asyncio.to_thread(self._disk_guard_sync)
                for date_str in removed:
                    self.removed_partitions.append(date_str)
                    logger.critical(f"[DISK] Removed partition date={date_str} (retention / low disk space).")
                if self.min_free_gb > 0 and self.disk_free_gb is not None and self.disk_free_gb < self.min_free_gb:
                    logger.critical(f"[DISK] Only {self.disk_free_gb} GB free. Sync data to your Mac and clean up.")
            except Exception as exc:
                logger.warning(f"Disk guard error: {exc}")
            await self._sleep_or_stop(300.0)

    def _book_watchdog(self) -> None:
        if self._ws is None or self.ws_connected_since is None:
            return
        now = time.monotonic()
        if now - self.ws_connected_since < self.snapshot_timeout_sec:
            return
        for inst, disabled_at in list(self._disabled.items()):
            if now - disabled_at >= DISABLED_RETRY_SEC and self._ops_budget_ok(1):
                self._disabled.pop(inst, None)
                self._spawn(self._resubscribe_instrument(inst, self._ws))
        for inst, state in list(self.orderbook_states.items()):
            if inst in self._resyncing or inst in self._disabled:
                continue
            if state.needs_resync or (state.awaiting_snapshot and now - state.reset_at > self.snapshot_timeout_sec):
                self._schedule_resync(inst)

    def _write_status_file(self, status: str = "RUNNING") -> None:
        now_ts = time.time()
        now_ms = int(now_ts * 1000)
        uptime_sec = int(now_ts - self.start_time)
        data = {
            "status": status,
            "pid": os.getpid(),
            "uptime_sec": uptime_sec,
            "uptime_human": f"{uptime_sec // 86400}d {(uptime_sec % 86400) // 3600}h {(uptime_sec % 3600) // 60}m",
            "ws_connected": self._ws is not None,
            "reconnect_count": self.reconnect_count,
            "resync_count": self.resync_count,
            "handler_errors": self.handler_errors,
            "config_path": str(self.config_path),
            "spot_instruments": self.spot_instruments,
            "swap_instruments": self.swap_instruments,
            "last_data_age_sec": {
                inst: (round((now_ms - self.last_data_local_ts[inst]) / 1000.0, 1) if inst in self.last_data_local_ts else None)
                for inst in sorted(self.all_instruments)
            },
            "book_synced": {inst: st.is_synced for inst, st in sorted(self.orderbook_states.items())},
            "disabled_instruments": sorted(self._disabled),
            "meta_ready": {inst: eng.meta_ready for inst, eng in sorted(self.feature_engines.items())},
            "subscribe_ops_last_hour": self._ops_last_hour(),
            "instrument_meta": self.instrument_meta,
            "flushed_records": dict(self.storage.total_flushed),
            "storage": self.storage.stats(),
            "ram_buffer_sizes": {k: len(v) for k, v in self.buffers.items()},
            "disk_free_gb": self.disk_free_gb,
            "data_dir_size_gb": self.data_dir_size_gb,
            "removed_partitions": list(self.removed_partitions),
            "subscription_errors": list(self.subscription_errors),
            "last_heartbeat_utc": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(now_ts)),
        }
        try:
            tmp = self.status_file.with_name(f"{self.status_file.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, self.status_file)
        except Exception as exc:
            logger.debug(f"Status file write notice: {exc}")

    async def _telemetry_loop(self) -> None:
        last_summary = time.monotonic()
        last_counts = dict(self.storage.total_flushed)
        while not self._stop_event.is_set():
            await self._sleep_or_stop(15.0)
            self._book_watchdog()
            self._write_status_file()
            now = time.monotonic()
            if now - last_summary >= 300.0:
                current = dict(self.storage.total_flushed)
                delta = {k: current.get(k, 0) - last_counts.get(k, 0) for k in current if current.get(k, 0) - last_counts.get(k, 0) > 0}
                logger.info(
                    f"[HEALTH] ws={'UP' if self._ws is not None else 'DOWN'} instruments={len(self.all_instruments)} "
                    f"written_5m={delta} reconnects={self.reconnect_count} resyncs={self.resync_count} "
                    f"disk_free={self.disk_free_gb}GB data={self.data_dir_size_gb}GB"
                )
                last_summary, last_counts = now, current

    def _handle_event(self, msg: Dict[str, Any]) -> None:
        ev = msg.get("event")
        if ev == "error":
            err = {"utc": time.strftime("%H:%M:%S", time.gmtime()), "code": msg.get("code"), "msg": msg.get("msg")}
            self.subscription_errors.append(err)
            logger.error(f"OKX WS error: code={msg.get('code')} msg={msg.get('msg')}")
            if str(msg.get("code")) == OKX_INSTRUMENT_NOT_FOUND_WS_CODE:
                match = INST_ID_IN_MSG_RE.search(_safe_str(msg.get("msg")))
                if match:
                    self._disable_instrument(match.group(1).upper(), f"OKX WS error {OKX_INSTRUMENT_NOT_FOUND_WS_CODE}")
        elif ev in ("subscribe", "unsubscribe"):
            logger.debug(f"{ev}: {msg.get('arg')}")
        elif ev == "notice":
            logger.warning(f"OKX notice: {msg.get('msg')}")

    async def _receive_loop(self, ws: Any) -> None:
        while not self._stop_event.is_set():
            raw_msg = await asyncio.wait_for(ws.recv(), timeout=self.ping_timeout_sec)
            now = time.monotonic()
            if raw_msg == "pong":
                if self.all_instruments and now - self._last_data_monotonic > self.stall_timeout_sec:
                    raise asyncio.TimeoutError(f"no market data for {self.stall_timeout_sec:.0f}s")
                continue

            try:
                msg = json.loads(raw_msg)
            except (ValueError, TypeError):
                continue

            if "event" in msg:
                self._handle_event(msg)
                continue

            if not msg.get("data"):
                continue
            self._last_data_monotonic = now
            channel = (msg.get("arg") or {}).get("channel")
            try:
                if channel == "books":
                    self.add_orderbook(msg)
                elif channel == "trades":
                    self.add_trades(msg)
                elif channel == "funding-rate":
                    self.add_funding(msg)
                elif channel == "liquidation-orders":
                    self.add_liquidations(msg)
            except Exception as exc:
                self.handler_errors += 1
                logger.error(f"Handler error on channel={channel}: {exc}", exc_info=self.handler_errors <= 5)

    async def run(self) -> None:
        self._spawn(self._periodic_flush_loop())
        self._spawn(self._telemetry_loop())
        self._spawn(self._news_loop())
        self._spawn(self._config_watch_loop())
        self._spawn(self._disk_guard_loop())
        self._spawn(self._meta_loop())

        backoff = 1.0
        try:
            while not self._stop_event.is_set():
                heartbeat_task: Optional[asyncio.Task] = None
                connected_at: Optional[float] = None
                try:
                    for state in self.orderbook_states.values():
                        state.reset()
                    self._resyncing.clear()

                    logger.info(f"Connecting to OKX WS ({self.ws_url})...")
                    async with websockets.connect(
                        self.ws_url,
                        ping_interval=None,
                        ping_timeout=None,
                        open_timeout=15,
                        close_timeout=5,
                        max_queue=4096,
                        max_size=2 ** 23,
                        compression=None,
                    ) as ws:
                        connected_at = time.monotonic()
                        self._ops_sent.clear()
                        self._ws = ws
                        self.ws_connected_since = connected_at
                        self._last_data_monotonic = connected_at
                        logger.info(
                            f"OKX WebSocket connected. Subscribing spot={self.spot_instruments} swaps={self.swap_instruments}"
                        )
                        heartbeat_task = asyncio.create_task(self._heartbeat_loop(ws))
                        await self._send_op(ws, "subscribe", self._subscription_groups())
                        await self._receive_loop(ws)

                except asyncio.CancelledError:
                    raise
                except (ConnectionClosed, asyncio.TimeoutError, OSError) as net_exc:
                    if not self._stop_event.is_set():
                        logger.warning(f"WS disconnected ({type(net_exc).__name__}: {net_exc}).")
                except Exception as exc:
                    if not self._stop_event.is_set():
                        logger.error(f"Unexpected WS exception: {exc}", exc_info=True)
                finally:
                    self._ws = None
                    self.ws_connected_since = None
                    if heartbeat_task is not None and not heartbeat_task.done():
                        heartbeat_task.cancel()
                        await asyncio.gather(heartbeat_task, return_exceptions=True)

                if self._stop_event.is_set():
                    break
                if connected_at is not None and time.monotonic() - connected_at > 60.0:
                    backoff = 1.0
                self.reconnect_count += 1
                logger.info(f"Reconnecting in {backoff:.1f}s (attempt #{self.reconnect_count})...")
                await self._sleep_or_stop(backoff)
                backoff = min(backoff * 2.0, 60.0)
        finally:
            self._stop_event.set()
            self._meta_wakeup.set()
            pending = [t for t in list(self._bg_tasks) if not t.done()]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            await self.shutdown()

    async def shutdown(self) -> None:
        logger.info("Flushing remaining in-memory buffers to Parquet...")
        for k in list(self.buffers.keys()):
            self._flush_stream(k)
        await self.storage.wait_all()
        self._save_news_state()
        self._write_status_file(status="STOPPED")
        logger.info(f"All streams flushed. Total records written this session: {self.storage.total_flushed}")

    def stop(self) -> None:
        if self._stop_event.is_set():
            return
        logger.info("Stop signal received. Shutting down gracefully...")
        self._stop_event.set()
        self._meta_wakeup.set()
        ws = self._ws
        if ws is not None:
            self._spawn(ws.close())


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Dedicated OKX Multi-Instrument Market Data Collector")
    parser.add_argument("--instruments", type=str, default=",".join(DEFAULT_SPOT), help="Initial spot instruments (used only when instruments.json does not exist yet)")
    parser.add_argument("--swaps", type=str, default=",".join(DEFAULT_SWAPS), help="Initial perpetual swaps (used only when instruments.json does not exist yet)")
    parser.add_argument("--config", type=Path, default=None, help="Path to instruments.json (default: <data-dir>/instruments.json)")
    parser.add_argument("--depth", type=int, default=50, help="Orderbook depth levels stored per snapshot")
    parser.add_argument("--flush-interval", type=float, default=60.0, help="Seconds before flushing buffered records to Parquet")
    parser.add_argument("--data-dir", type=Path, default=Path("./data"), help="Output directory for Parquet data")
    parser.add_argument("--ws-url", type=str, default="wss://ws.okx.com:8443/ws/v5/public", help="OKX public WebSocket URL")
    parser.add_argument("--news-interval", type=float, default=180.0, help="Seconds between RSS polls")
    parser.add_argument("--min-free-gb", type=float, default=2.0, help="Delete oldest date partitions when free disk drops below this (0 disables)")
    parser.add_argument("--retention-days", type=int, default=0, help="Delete partitions older than N days (0 keeps everything)")
    parser.add_argument("--log-level", type=str, default="INFO", help="DEBUG, INFO, WARNING, ERROR")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s.%(msecs)03d [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    data_dir = args.data_dir.resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    config_path = (args.config or (data_dir / CONFIG_FILENAME)).resolve()

    lock_file = data_dir / ".collector.lock"
    lock = CollectorLock(lock_file)
    if not lock.acquire({"pid": os.getpid(), "start_ts": int(time.time()), "service": "collector_service"}):
        _, info = CollectorLock.get_status(lock_file)
        logger.error(f"Collector already running (PID: {info.get('pid')}). Exiting to avoid duplicated Parquet data.")
        sys.exit(1)

    try:
        seed_spot = [x.strip().upper() for x in args.instruments.split(",") if x.strip()]
        seed_swaps = [x.strip().upper() for x in args.swaps.split(",") if x.strip()]
        spot_list, swap_list, source, config_error = load_config_resilient(config_path, seed_spot, seed_swaps)
        if source == "created":
            logger.info(f"Created {config_path} from CLI defaults.")
        elif source == "config":
            logger.info(f"Loaded instruments from {config_path} (CLI --instruments/--swaps ignored).")
        else:
            logger.critical(
                f"Cannot read {config_path} ({config_error}). Running with {source} instruments; "
                f"fix the file and the collector will hot-reload it."
            )

        collector = MultiInstrumentCollector(
            spot_instruments=spot_list,
            swap_instruments=swap_list,
            data_dir=data_dir,
            config_path=config_path,
            orderbook_depth=args.depth,
            flush_interval_sec=args.flush_interval,
            ws_url=args.ws_url,
            news_interval_sec=args.news_interval,
            min_free_gb=args.min_free_gb,
            retention_days=args.retention_days,
        )
        logger.info(
            f"Headless collector started | spot={spot_list} | swaps={swap_list} | dir={data_dir} "
            f"| flush={args.flush_interval}s | min_free={args.min_free_gb}GB | retention={args.retention_days}d"
        )

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, collector.stop)

        await collector.run()
    finally:
        lock.release()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
