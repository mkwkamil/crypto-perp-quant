import argparse
import asyncio
import email.utils
import html
import json
import logging
import math
import os
import re
import shutil
import signal
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Deque, Dict, List, Optional, Pattern, Set

import websockets
from websockets.exceptions import ConnectionClosed

from src.alerts import TelegramAlerter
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
from src.books import ExternalBookFeeds
from src.spot import SPOT_VENUES, SpotFeeds
from src.venues import SUPPORTED_VENUES, ExternalVenueFeeds

logger = logging.getLogger("OKXCollector.Service")

OKX_OPS_PER_HOUR_SOFT_LIMIT = 400
RESYNC_BACKOFF_MAX_SEC = 300.0
RESYNC_STABLE_SEC = 60.0
DISABLED_RETRY_SEC = 3600.0
META_IDLE_POLL_SEC = 3.0
META_RETRY_MAX_SEC = 300.0
OKX_INSTRUMENT_NOT_FOUND_WS_CODE = "60018"
INST_ID_IN_MSG_RE = re.compile(r"instId:\s*([A-Za-z0-9\-]+)")
CHANNEL_IN_MSG_RE = re.compile(r"channel:\s*([A-Za-z\-]+)")
CORE_CHANNELS = {"books", "trades", "funding-rate"}
DEFAULT_WS_URL = "wss://ws.okx.com:443/ws/v5/public"
OKX_REST_BASE = "https://www.okx.com"
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0 OKX-Quant-Collector/4.0"}
ATOM_NS = "{http://www.w3.org/2005/Atom}"
RSS_CONTENT_NS = "{http://purl.org/rss/1.0/modules/content/}"
HTML_TAG_RE = re.compile(r"<[^>]*>")
NEWS_SUMMARY_MAX_CHARS = 1500
SYNC_MARKER_FILENAME = ".synced_through"
CLOUD_LEDGER_FILENAME = ".cloud_backed_up"
CLOUD_STATUS_FILENAME = ".cloud_backup_status.json"
CLOUD_AUTH_FILENAME = ".cloud_auth_utc"
CLOUD_TOKEN_LIFETIME_DAYS = 7.0
ALERTS_CONFIG_PATH = Path(__file__).resolve().parent / ".alerts.env"
RUBIK_PERIOD_MS = 300_000
_NEWS_FAILURE_LOGGED: Dict[str, float] = {}

NEWS_FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("CoinTelegraph", "https://cointelegraph.com/rss"),
    ("TheBlock", "https://www.theblock.co/rss.xml"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("BitcoinMagazine", "https://bitcoinmagazine.com/.rss/full/"),
    ("CryptoSlate", "https://cryptoslate.com/feed/"),
    ("TheDefiant", "https://thedefiant.io/api/feed"),
    ("Blockworks", "https://blockworks.co/feed"),
    ("FedReserve", "https://www.federalreserve.gov/feeds/press_all.xml"),
    ("SEC", "https://www.sec.gov/news/pressreleases.rss"),
]

OKX_ANNOUNCEMENT_TYPES = {
    "announcements-new-listings": "HIGH",
    "announcements-delistings": "HIGH",
    "announcements-trading-updates": "MEDIUM",
    "announcements-deposit-withdrawal-suspension-resumption": "MEDIUM",
}

RUBIK_CCY_METRICS = [
    ("long_short_account_ratio", "/api/v5/rubik/stat/contracts/long-short-account-ratio", {}, ["ratio"]),
    ("taker_volume", "/api/v5/rubik/stat/taker-volume", {"instType": "CONTRACTS"}, ["sellVol", "buyVol"]),
    ("open_interest_volume", "/api/v5/rubik/stat/contracts/open-interest-volume", {}, ["oi", "vol"]),
    ("margin_loan_ratio", "/api/v5/rubik/stat/margin/loan-ratio", {}, ["ratio"]),
]

RUBIK_INST_METRICS = [
    ("long_short_account_ratio_contract", "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract", {}, ["ratio"]),
    ("top_trader_account_ratio", "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader", {}, ["ratio"]),
    ("top_trader_position_ratio", "/api/v5/rubik/stat/contracts/long-short-position-ratio-contract-top-trader", {}, ["ratio"]),
    ("taker_volume_contract", "/api/v5/rubik/stat/taker-volume-contract", {}, ["sellVol", "buyVol"]),
    ("open_interest_history", "/api/v5/rubik/stat/contracts/open-interest-history", {"limit": "100"}, ["oi", "oiCcy", "oiUsd"]),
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
HIGH_IMPACT_WORDS = [
    "fomc", "fed", "powell", "cpi", "ppi", "rate cut", "rate hike", "hike", "war", "etf", "approval", "tariff", "sec",
    "nfp", "payrolls", "federal open market committee", "monetary policy", "interest rate", "inflation", "recession",
    "treasury", "stablecoin", "listing", "delisting", "delist", "hack", "exploit", "bankruptcy", "halt",
]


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


def _iso_to_rfc822(raw: str) -> str:
    """Atom feeds use ISO-8601; news rows keep RFC 822 so every source parses the same way downstream."""
    text = raw.strip()
    if not text:
        return ""
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return email.utils.format_datetime(dt)


def _clean_summary(raw: str, limit: int = NEWS_SUMMARY_MAX_CHARS) -> str:
    """Feed description -> plain text: tags dropped, entities decoded, whitespace collapsed, length capped."""
    text = HTML_TAG_RE.sub(" ", raw or "")
    text = html.unescape(HTML_TAG_RE.sub(" ", html.unescape(text)))
    text = " ".join(text.split())
    if len(text) > limit:
        text = text[:limit].rsplit(" ", 1)[0] + "…"
    return text


def _ms_to_rfc822(ms: int) -> str:
    return email.utils.format_datetime(datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc))


def _http_json(path: str, params: Dict[str, str], timeout: float = 10.0) -> Any:
    url = f"{OKX_REST_BASE}{path}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers=HTTP_HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read(5_000_000))
    if str(payload.get("code")) != "0":
        raise RuntimeError(f"OKX {path} code={payload.get('code')} msg={payload.get('msg')}")
    return payload.get("data") or []


def _index_id_for(swap_inst: str) -> str:
    parts = swap_inst.split("-")
    return "-".join(parts[:2]) if len(parts) >= 3 else swap_inst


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
        ws_url: str = DEFAULT_WS_URL,
        ping_interval_sec: float = 20.0,
        ping_timeout_sec: float = 30.0,
        stall_timeout_sec: float = 90.0,
        snapshot_timeout_sec: float = 30.0,
        news_interval_sec: float = 60.0,
        min_free_gb: float = 5.0,
        emergency_free_gb: float = 1.5,
        retention_days: int = 0,
        deep_interval_sec: float = 5.0,
        deep_levels: int = 400,
        rubik_interval_sec: float = 300.0,
        full_book_interval_sec: float = 60.0,
        full_book_levels: int = 5000,
        external_venues: Optional[List[str]] = None,
        alerts_config: Path = ALERTS_CONFIG_PATH,
        x_depth_interval_sec: float = 5.0,
        x_depth_levels: int = 200,
        x_book_interval_sec: float = 60.0,
        x_book_bps: float = 100.0,
        x_book_min_usd: float = 25_000.0,
        spot_venues: Optional[List[str]] = None,
        positioning_interval_sec: float = 300.0,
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
        self.emergency_free_gb = min(emergency_free_gb, min_free_gb) if min_free_gb > 0 else 0.0
        self.retention_days = retention_days
        self.deep_interval_ms = int(max(0.0, deep_interval_sec) * 1000)
        self.deep_levels = max(1, deep_levels)
        self.rubik_interval_sec = rubik_interval_sec
        self.full_book_interval_sec = full_book_interval_sec
        self.full_book_levels = max(1, min(5000, full_book_levels))
        self.full_book_errors = 0
        self._last_deep_ts: Dict[str, int] = {}
        self._rubik_last_ts: Dict[str, int] = {}
        self.rubik_errors = 0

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
            "depth": [],
            "open_interest": [],
            "mark_price": [],
            "index_price": [],
            "rubik": [],
            "book_full": [],
            "x_trades": [],
            "x_ticker": [],
            "x_open_interest": [],
            "x_liquidations": [],
            "x_depth": [],
            "x_book": [],
            "x_spot_trades": [],
            "x_positioning": [],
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
        self.synced_through: Optional[str] = None
        self.unsynced_gb: Optional[float] = None
        self.unprotected_gb: Optional[float] = None
        self.cloud_backed_days = 0
        self.cloud_backed_through: Optional[str] = None
        self.cloud_backup_status: Optional[Dict[str, Any]] = None
        self.last_full_day_gb: Optional[float] = None
        self.est_days_until_full: Optional[float] = None
        self.lost_unsynced_partitions: Deque[str] = deque(maxlen=50)
        self.removed_partitions: Deque[str] = deque(maxlen=50)
        self.status_file = self.data_dir / ".collector_status.json"

        self._news_state_file = self.data_dir / ".news_seen.json"
        self._seen_news: Deque[str] = deque(maxlen=10000)
        self._seen_news_set: Set[str] = set()
        self._coin_patterns: Dict[str, Pattern[str]] = {}
        self._load_news_state()
        self._rubik_state_file = self.data_dir / ".rubik_seen.json"
        self._load_rubik_state()

        external = list(SUPPORTED_VENUES) if external_venues is None else external_venues
        self.venues = ExternalVenueFeeds(
            sink=self._sink_external,
            swaps_provider=lambda: list(self.swap_instruments),
            stop_event=self._stop_event,
            venues=external,
            positioning_interval_sec=positioning_interval_sec,
            positioning_state_path=self.data_dir / ".positioning_seen.json",
        )
        self.books = ExternalBookFeeds(
            sink=self._sink_external,
            swaps_provider=lambda: list(self.swap_instruments),
            stop_event=self._stop_event,
            venues=external,
            depth_interval_sec=x_depth_interval_sec,
            depth_levels=x_depth_levels,
            book_interval_sec=x_book_interval_sec,
            book_bps=x_book_bps,
            book_min_usd=x_book_min_usd,
        )
        self.spot = SpotFeeds(
            sink=self._sink_external,
            instruments_provider=lambda: sorted(self.all_instruments),
            stop_event=self._stop_event,
            venues=list(SPOT_VENUES) if spot_venues is None else spot_venues,
        )
        self.alerter = TelegramAlerter(alerts_config, self.data_dir / ".alerts_state.json")

    def _sink_external(self, stream_key: str, row: Dict[str, Any]) -> None:
        self.buffers[stream_key].append(row)
        self._check_and_flush(stream_key)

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
        self._last_deep_ts.pop(inst, None)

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
            args += [
                {"channel": "funding-rate", "instId": inst},
                {"channel": "open-interest", "instId": inst},
                {"channel": "mark-price", "instId": inst},
                {"channel": "index-tickers", "instId": _index_id_for(inst)},
            ]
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
                if self.deep_interval_ms and local_ts - self._last_deep_ts.get(inst_id, 0) >= self.deep_interval_ms:
                    deep = state.depth_snapshot(self.deep_levels, record["ts"], local_ts)
                    if deep is not None:
                        self._last_deep_ts[inst_id] = local_ts
                        self.buffers["depth"].append(deep)

        self._check_and_flush("orderbook")
        self._check_and_flush("signals")
        self._check_and_flush("depth")

    def add_open_interest(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["open_interest"]
        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id not in self.all_instruments:
                continue
            buf.append({
                "instId": inst_id,
                "instType": _safe_str(entry.get("instType", "SWAP")),
                "oi": _safe_float(entry.get("oi")),
                "oiCcy": _safe_float(entry.get("oiCcy")),
                "oiUsd": _safe_float(entry.get("oiUsd")),
                "ts": _safe_int(entry.get("ts"), 0),
                "local_ts": local_ts,
            })
        self._check_and_flush("open_interest")

    def add_mark_price(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["mark_price"]
        for entry in payload.get("data", []):
            inst_id = _safe_str(entry.get("instId", arg_inst_id))
            if inst_id not in self.all_instruments:
                continue
            buf.append({
                "instId": inst_id,
                "instType": _safe_str(entry.get("instType", "SWAP")),
                "markPx": _safe_float(entry.get("markPx")),
                "ts": _safe_int(entry.get("ts"), 0),
                "local_ts": local_ts,
            })
        self._check_and_flush("mark_price")

    def add_index_price(self, payload: Dict[str, Any]) -> None:
        arg_inst_id = _safe_str((payload.get("arg") or {}).get("instId", ""))
        local_ts = int(time.time() * 1000)
        buf = self.buffers["index_price"]
        for entry in payload.get("data", []):
            buf.append({
                "instId": _safe_str(entry.get("instId", arg_inst_id)),
                "idxPx": _safe_float(entry.get("idxPx")),
                "open24h": _safe_float(entry.get("open24h")),
                "high24h": _safe_float(entry.get("high24h")),
                "low24h": _safe_float(entry.get("low24h")),
                "sodUtc0": _safe_float(entry.get("sodUtc0")),
                "sodUtc8": _safe_float(entry.get("sodUtc8")),
                "ts": _safe_int(entry.get("ts"), 0),
                "local_ts": local_ts,
            })
        self._check_and_flush("index_price")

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
    def _fetch_feed(src_name: str, url: str) -> List[Dict[str, str]]:
        req = urllib.request.Request(url, headers=HTTP_HEADERS)
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            xml_bytes = resp.read(5_000_000)
        root = ET.fromstring(xml_bytes)
        items: List[Dict[str, str]] = []
        for item in root.findall(".//item")[:40]:
            title = (item.findtext("title") or "").strip()
            if title:
                items.append({
                    "source": src_name,
                    "title": title,
                    "link": (item.findtext("link") or "").strip(),
                    "pub_date": (item.findtext("pubDate") or "").strip(),
                    "summary": _clean_summary(item.findtext("description") or item.findtext(f"{RSS_CONTENT_NS}encoded") or ""),
                })
        for entry in root.findall(f".//{ATOM_NS}entry")[:40]:
            title = (entry.findtext(f"{ATOM_NS}title") or "").strip()
            if not title:
                continue
            link_el = entry.find(f"{ATOM_NS}link[@rel='alternate']")
            if link_el is None:
                link_el = entry.find(f"{ATOM_NS}link")
            raw_date = entry.findtext(f"{ATOM_NS}published") or entry.findtext(f"{ATOM_NS}updated") or ""
            items.append({
                "source": src_name,
                "title": title,
                "link": (link_el.get("href", "") if link_el is not None else "").strip(),
                "pub_date": _iso_to_rfc822(raw_date),
                "summary": _clean_summary(entry.findtext(f"{ATOM_NS}summary") or entry.findtext(f"{ATOM_NS}content") or ""),
            })
        return items

    @staticmethod
    def _fetch_announcements(ann_type: str) -> List[Dict[str, str]]:
        items: List[Dict[str, str]] = []
        for page in _http_json("/api/v5/support/announcements", {"annType": ann_type}):
            for detail in page.get("details") or []:
                title = _safe_str(detail.get("title")).strip()
                if not title:
                    continue
                p_time = _safe_int(detail.get("pTime"), 0)
                items.append({
                    "source": f"OKX:{ann_type.replace('announcements-', '')}",
                    "title": title,
                    "link": _safe_str(detail.get("url")).strip(),
                    "pub_date": _ms_to_rfc822(p_time) if p_time else "",
                    "impact": OKX_ANNOUNCEMENT_TYPES.get(ann_type, "MEDIUM"),
                })
        return items

    @classmethod
    def _fetch_news_sync(cls) -> List[Dict[str, str]]:
        jobs = [(name, cls._fetch_feed, (name, url)) for name, url in NEWS_FEEDS]
        jobs += [(f"OKX:{t}", cls._fetch_announcements, (t,)) for t in OKX_ANNOUNCEMENT_TYPES]
        items: List[Dict[str, str]] = []
        with ThreadPoolExecutor(max_workers=6) as pool:
            futures = [(name, pool.submit(fn, *args)) for name, fn, args in jobs]
            for name, fut in futures:
                try:
                    items.extend(fut.result(timeout=30.0))
                    _NEWS_FAILURE_LOGGED.pop(name, None)
                except Exception as exc:
                    now = time.monotonic()
                    if now - _NEWS_FAILURE_LOGGED.get(name, -math.inf) >= 3600.0:
                        _NEWS_FAILURE_LOGGED[name] = now
                        logger.warning(f"News fetch {name} failed: {exc} (next report for this source in 1h)")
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
            row = self._classify_news(item["source"], item["title"], item["link"], item["pub_date"], local_ts)
            row["summary"] = item.get("summary", "")
            if item.get("impact") == "HIGH":
                row["impact"] = "HIGH"
            new_items.append(row)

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

    def _load_rubik_state(self) -> None:
        try:
            with open(self._rubik_state_file, "r", encoding="utf-8") as f:
                self._rubik_last_ts = {str(k): int(v) for k, v in json.load(f).items()}
        except FileNotFoundError:
            pass
        except Exception as exc:
            logger.warning(f"Rubik dedupe state unreadable ({exc}). Starting fresh.")

    def _save_rubik_state(self) -> None:
        try:
            tmp = self._rubik_state_file.with_name(f"{self._rubik_state_file.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._rubik_last_ts, f)
            os.replace(tmp, self._rubik_state_file)
        except Exception as exc:
            logger.debug(f"Rubik state write notice: {exc}")

    def _rubik_jobs(self) -> List[Dict[str, Any]]:
        jobs: List[Dict[str, Any]] = []
        coins = sorted({base_ccy(i) for i in self.all_instruments})
        for ccy in coins:
            for metric, path, extra, fields in RUBIK_CCY_METRICS:
                params = {"ccy": ccy, "period": "5m", **extra}
                jobs.append({"metric": metric, "path": path, "params": params, "fields": fields, "ccy": ccy, "instId": ""})
        for inst in sorted(self.swap_instruments):
            for metric, path, extra, fields in RUBIK_INST_METRICS:
                params = {"instId": inst, "period": "5m", **extra}
                jobs.append({"metric": metric, "path": path, "params": params, "fields": fields, "ccy": base_ccy(inst), "instId": inst})
        return jobs

    def _poll_rubik_sync(self) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for job in self._rubik_jobs():
            if self._stop_event.is_set():
                break
            key = f"{job['metric']}|{job['ccy']}|{job['instId']}"
            try:
                data = _http_json(job["path"], job["params"])
            except Exception as exc:
                self.rubik_errors += 1
                logger.warning(f"Rubik {key} failed: {exc}")
                time.sleep(0.5)
                continue
            local_ts = int(time.time() * 1000)
            last_ts = self._rubik_last_ts.get(key, 0)
            newest = last_ts
            for point in data:
                if not isinstance(point, list) or len(point) < 2:
                    continue
                ts = _safe_int(point[0], 0)
                if ts <= last_ts or ts + RUBIK_PERIOD_MS > local_ts:
                    continue
                newest = max(newest, ts)
                for field, raw in zip(job["fields"], point[1:]):
                    rows.append({
                        "metric": job["metric"],
                        "ccy": job["ccy"],
                        "instId": job["instId"],
                        "period": job["params"]["period"],
                        "ts": ts,
                        "field": field,
                        "value": _safe_float(raw, math.nan),
                        "local_ts": local_ts,
                    })
            self._rubik_last_ts[key] = newest
            time.sleep(0.5)
        return rows

    async def _rubik_loop(self) -> None:
        if self.rubik_interval_sec <= 0:
            return
        while not self._stop_event.is_set():
            try:
                rows = await asyncio.to_thread(self._poll_rubik_sync)
                if rows:
                    self.buffers["rubik"].extend(rows)
                    self._check_and_flush("rubik")
                    self._save_rubik_state()
                    logger.info(f"[RUBIK] {len(rows)} new datapoints")
            except Exception as exc:
                logger.warning(f"Rubik loop error: {exc}")
            await self._sleep_or_stop(self.rubik_interval_sec)

    def _fetch_full_book_sync(self, inst: str) -> Optional[Dict[str, Any]]:
        data = _http_json("/api/v5/market/books-full", {"instId": inst, "sz": str(self.full_book_levels)})
        if not data:
            return None
        book = data[0]
        bids = [[_safe_str(x) for x in lvl] for lvl in book.get("bids") or []]
        asks = [[_safe_str(x) for x in lvl] for lvl in book.get("asks") or []]
        if not bids or not asks:
            return None
        best_bid, best_ask = _safe_float(bids[0][0]), _safe_float(asks[0][0])
        return {
            "instId": inst,
            "ts": _safe_int(book.get("ts"), 0),
            "local_ts": int(time.time() * 1000),
            "seqId": 0,
            "bestBid": best_bid,
            "bestAsk": best_ask,
            "midPrice": 0.5 * (best_bid + best_ask),
            "bidLevels": len(bids),
            "askLevels": len(asks),
            "bids": bids,
            "asks": asks,
        }

    async def _full_book_loop(self) -> None:
        if self.full_book_interval_sec <= 0:
            return
        while not self._stop_event.is_set():
            cycle_start = time.monotonic()
            for inst in sorted(self.all_instruments):
                if self._stop_event.is_set() or inst in self._disabled:
                    continue
                try:
                    record = await asyncio.to_thread(self._fetch_full_book_sync, inst)
                    if record is not None:
                        self.buffers["book_full"].append(record)
                except Exception as exc:
                    self.full_book_errors += 1
                    logger.warning(f"Full book {inst} failed: {exc}")
                await self._sleep_or_stop(0.6)
            self._check_and_flush("book_full")
            await self._sleep_or_stop(self.full_book_interval_sec - (time.monotonic() - cycle_start))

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

        if added_swaps or removed_swaps:
            await self.venues.refresh()
            await self.books.refresh()
        if added_spot or added_swaps or removed_spot or removed_swaps:
            await self.spot.refresh()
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

    def _dir_size_bytes(self, root_dir: Optional[Path] = None) -> int:
        total = 0
        for root, _, files in os.walk(root_dir or self.data_dir):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(root, name))
                except OSError:
                    pass
        return total

    def _read_sync_marker(self) -> Optional[str]:
        """Last UTC date fully copied to the Mac, written by sync_data.sh after a successful rsync."""
        try:
            value = (self.data_dir / SYNC_MARKER_FILENAME).read_text(encoding="utf-8").strip()
            datetime.strptime(value, "%Y-%m-%d")
            return value
        except (OSError, ValueError):
            return None

    def _read_cloud_ledger(self) -> Set[str]:
        """UTC dates uploaded and MD5-verified in Google Drive by cloud_backup.sh."""
        try:
            lines = (self.data_dir / CLOUD_LEDGER_FILENAME).read_text(encoding="utf-8").split()
        except OSError:
            return set()
        return {line.strip() for line in lines if len(line.strip()) == 10}

    def _read_cloud_status(self) -> Optional[Dict[str, Any]]:
        try:
            with open(self.data_dir / CLOUD_STATUS_FILENAME, "r", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def _free_gb(self) -> float:
        return shutil.disk_usage(self.data_dir).free / 1024 ** 3

    def _disk_guard_sync(self) -> List[Dict[str, Any]]:
        removed: List[Dict[str, Any]] = []
        now_utc = datetime.now(timezone.utc)
        today = now_utc.strftime("%Y-%m-%d")
        partitions = self._date_partitions()
        synced = self._read_sync_marker()
        cloud = self._read_cloud_ledger()

        def on_mac(date_str: str) -> bool:
            return bool(synced and date_str <= synced)

        def is_safe(date_str: str) -> bool:
            return on_mac(date_str) or date_str in cloud

        def drop(date_str: str, reason: str) -> None:
            for p in partitions.pop(date_str, []):
                shutil.rmtree(p, ignore_errors=True)
            removed.append({"date": date_str, "reason": reason, "synced": is_safe(date_str)})

        if self.retention_days > 0:
            cutoff = (now_utc - timedelta(days=self.retention_days)).strftime("%Y-%m-%d")
            for date_str in sorted(partitions):
                if date_str < cutoff and is_safe(date_str):
                    drop(date_str, "retention")

        free_gb = self._free_gb()
        if self.min_free_gb > 0 and free_gb < self.min_free_gb:
            for date_str in sorted(partitions):
                if free_gb >= self.min_free_gb:
                    break
                if date_str < today and is_safe(date_str):
                    drop(date_str, "low_disk_backed_up")
                    free_gb = self._free_gb()

        if self.emergency_free_gb > 0 and free_gb < self.emergency_free_gb:
            for date_str in sorted(partitions):
                if free_gb >= self.emergency_free_gb:
                    break
                if date_str < today:
                    drop(date_str, "emergency_unsynced")
                    free_gb = self._free_gb()

        day_sizes = {d: sum(self._dir_size_bytes(p) for p in paths) for d, paths in partitions.items()}
        yesterday = (now_utc - timedelta(days=1)).strftime("%Y-%m-%d")
        full_days = [d for d in sorted(day_sizes) if d < today]
        reference_day = yesterday if yesterday in day_sizes else (full_days[-1] if full_days else None)
        day_bytes = day_sizes.get(reference_day, 0) if reference_day else 0
        usable_gb = free_gb - self.emergency_free_gb

        self.synced_through = synced
        self.unsynced_gb = round(sum(v for d, v in day_sizes.items() if not on_mac(d)) / 1024 ** 3, 3)
        self.unprotected_gb = round(sum(v for d, v in day_sizes.items() if not is_safe(d)) / 1024 ** 3, 3)
        self.cloud_backed_days = len(cloud)
        self.cloud_backed_through = max(cloud) if cloud else None
        self.cloud_backup_status = self._read_cloud_status()
        self.last_full_day_gb = round(day_bytes / 1024 ** 3, 3) if day_bytes else None
        self.est_days_until_full = round(usable_gb / (day_bytes / 1024 ** 3), 1) if day_bytes else None
        self.disk_free_gb = round(free_gb, 2)
        self.data_dir_size_gb = round(sum(day_sizes.values()) / 1024 ** 3, 3)
        return removed

    async def _disk_guard_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                removed = await asyncio.to_thread(self._disk_guard_sync)
                for item in removed:
                    self.removed_partitions.append(f"{item['date']}:{item['reason']}")
                    if item["synced"]:
                        logger.warning(f"[DISK] Removed already-synced partition date={item['date']} ({item['reason']}).")
                    else:
                        self.lost_unsynced_partitions.append(item["date"])
                        logger.critical(
                            f"[DISK] Removed UNSYNCED partition date={item['date']} ({item['reason']}). "
                            f"Data for that day is lost unless already copied elsewhere."
                        )
                free = self.disk_free_gb
                if self.min_free_gb > 0 and free is not None and free < self.min_free_gb:
                    logger.critical(
                        f"[DISK] Only {free} GB free and nothing backed up left to delete. "
                        f"Check cloud backup or run ./sync_data.sh (unprotected={self.unprotected_gb} GB)."
                    )
                elif (
                    self.est_days_until_full is not None
                    and self.est_days_until_full < 5
                    and (self.unprotected_gb or 0.0) > 1.5 * (self.last_full_day_gb or 0.0)
                ):
                    logger.warning(
                        f"[DISK] ~{self.est_days_until_full} days of space left and {self.unprotected_gb} GB not backed up. "
                        f"Check /var/log/okx-cloud-backup.log or run ./sync_data.sh."
                    )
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

    def _cloud_reauth_due_days(self) -> Optional[float]:
        try:
            auth_at = float((self.data_dir / CLOUD_AUTH_FILENAME).read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            return None
        return round(CLOUD_TOKEN_LIFETIME_DAYS - (time.time() - auth_at) / 86400.0, 2)

    def _write_status_file(self, status: str = "RUNNING") -> None:
        data = self._status_snapshot(status)
        try:
            tmp = self.status_file.with_name(f"{self.status_file.name}.tmp")
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, self.status_file)
        except Exception as exc:
            logger.debug(f"Status file write notice: {exc}")

    def _status_snapshot(self, status: str = "RUNNING") -> Dict[str, Any]:
        now_ts = time.time()
        now_ms = int(now_ts * 1000)
        uptime_sec = int(now_ts - self.start_time)
        return {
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
            "synced_through": self.synced_through,
            "unsynced_gb": self.unsynced_gb,
            "unprotected_gb": self.unprotected_gb,
            "cloud_backed_days": self.cloud_backed_days,
            "cloud_backed_through": self.cloud_backed_through,
            "cloud_backup": self.cloud_backup_status,
            "last_full_day_gb": self.last_full_day_gb,
            "est_days_until_full": self.est_days_until_full,
            "removed_partitions": list(self.removed_partitions),
            "lost_unsynced_partitions": list(self.lost_unsynced_partitions),
            "rubik_errors": self.rubik_errors,
            "full_book_errors": self.full_book_errors,
            "subscription_errors": list(self.subscription_errors),
            "external_venues": {**self.venues.snapshot(), **self.books.snapshot(), **self.spot.snapshot()},
            "external_book_resyncs": self.books.resyncs,
            "cloud_reauth_due_days": self._cloud_reauth_due_days(),
            "min_free_gb": self.min_free_gb,
            "alerts_enabled": self.alerter.enabled,
            "last_heartbeat_utc": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(now_ts)),
        }

    async def _alerts_loop(self) -> None:
        await self._sleep_or_stop(120.0)
        while not self._stop_event.is_set():
            try:
                if self.alerter.enabled:
                    for text in self.alerter.evaluate(self._status_snapshot()):
                        await asyncio.to_thread(self.alerter.send, text)
            except Exception as exc:
                logger.warning(f"Alerts loop error: {exc}")
            await self._sleep_or_stop(60.0)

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
                    f"disk_free={self.disk_free_gb}GB data={self.data_dir_size_gb}GB "
                    f"unsynced_mac={self.unsynced_gb}GB unprotected={self.unprotected_gb}GB "
                    f"cloud_through={self.cloud_backed_through} days_left={self.est_days_until_full}"
                )
                last_summary, last_counts = now, current

    def _handle_event(self, msg: Dict[str, Any]) -> None:
        ev = msg.get("event")
        if ev == "error":
            err = {"utc": time.strftime("%H:%M:%S", time.gmtime()), "code": msg.get("code"), "msg": msg.get("msg")}
            self.subscription_errors.append(err)
            logger.error(f"OKX WS error: code={msg.get('code')} msg={msg.get('msg')}")
            if str(msg.get("code")) == OKX_INSTRUMENT_NOT_FOUND_WS_CODE:
                text = _safe_str(msg.get("msg"))
                match = INST_ID_IN_MSG_RE.search(text)
                channel_match = CHANNEL_IN_MSG_RE.search(text)
                if channel_match and channel_match.group(1).lower() not in CORE_CHANNELS:
                    logger.warning(f"Auxiliary channel {channel_match.group(1)} unavailable, instrument stays enabled.")
                elif match:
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
                elif channel == "open-interest":
                    self.add_open_interest(msg)
                elif channel == "mark-price":
                    self.add_mark_price(msg)
                elif channel == "index-tickers":
                    self.add_index_price(msg)
            except Exception as exc:
                self.handler_errors += 1
                logger.error(f"Handler error on channel={channel}: {exc}", exc_info=self.handler_errors <= 5)

    async def run(self) -> None:
        self._spawn(self._periodic_flush_loop())
        self._spawn(self._telemetry_loop())
        self._spawn(self._news_loop())
        self._spawn(self._rubik_loop())
        self._spawn(self._full_book_loop())
        self._spawn(self._config_watch_loop())
        self._spawn(self._disk_guard_loop())
        self._spawn(self._meta_loop())
        self._spawn(self._alerts_loop())
        for coro in self.venues.tasks() + self.books.tasks() + self.spot.tasks():
            self._spawn(coro)
        self._spawn(asyncio.to_thread(
            self.alerter.send,
            f"START: kolektor uruchomiony. OKX: {len(self.all_instruments)} instrumentów, "
            f"inne giełdy: {', '.join(self.venues.venues) or 'brak'}, spot: {', '.join(self.spot.venues) or 'brak'}.",
        ))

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
        self._save_rubik_state()
        self._write_status_file(status="STOPPED")
        logger.info(f"All streams flushed. Total records written this session: {self.storage.total_flushed}")
        try:
            await asyncio.wait_for(
                asyncio.to_thread(self.alerter.send, "STOP: kolektor zatrzymany (restart, wdrożenie lub wyłączenie serwera)."),
                timeout=20.0,
            )
        except Exception:
            pass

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
    parser.add_argument("--ws-url", type=str, default=DEFAULT_WS_URL, help="OKX public WebSocket URL")
    parser.add_argument("--news-interval", type=float, default=60.0, help="Seconds between RSS / OKX announcement polls")
    parser.add_argument("--min-free-gb", type=float, default=5.0, help="Below this free space delete oldest partitions already synced to the Mac (0 disables)")
    parser.add_argument("--emergency-free-gb", type=float, default=1.5, help="Below this free space delete oldest partitions even if NOT synced yet")
    parser.add_argument("--retention-days", type=int, default=0, help="Delete synced partitions older than N days (0 keeps everything)")
    parser.add_argument("--deep-interval", type=float, default=5.0, help="Seconds between full-depth (up to --deep-levels) book snapshots, 0 disables")
    parser.add_argument("--deep-levels", type=int, default=400, help="Levels per side stored in full-depth snapshots")
    parser.add_argument("--rubik-interval", type=float, default=300.0, help="Seconds between OKX Rubik REST polls, 0 disables")
    parser.add_argument("--full-book-interval", type=float, default=60.0, help="Seconds between REST books-full snapshots of every instrument, 0 disables")
    parser.add_argument("--full-book-levels", type=int, default=5000, help="Levels per side requested from REST books-full (max 5000)")
    parser.add_argument("--external-venues", type=str, default=",".join(SUPPORTED_VENUES), help="Extra perp venues mirrored for every OKX USDT swap (binance,bybit; empty disables)")
    parser.add_argument("--x-depth-interval", type=float, default=5.0, help="Seconds between Binance/Bybit top-of-book samples (x_depth), 0 disables")
    parser.add_argument("--x-depth-levels", type=int, default=200, help="Levels per side in x_depth samples")
    parser.add_argument("--x-book-interval", type=float, default=60.0, help="Seconds between Binance/Bybit wall samples (x_book), 0 disables")
    parser.add_argument("--x-book-bps", type=float, default=100.0, help="x_book keeps levels within this distance from mid (bps)")
    parser.add_argument("--x-book-min-usd", type=float, default=25_000.0, help="x_book keeps levels worth at least this many USD")
    parser.add_argument("--spot-venues", type=str, default=",".join(SPOT_VENUES), help="Spot trade venues (binance,coinbase; empty disables)")
    parser.add_argument("--positioning-interval", type=float, default=300.0, help="Seconds between Binance/Bybit long-short ratio polls, 0 disables")
    parser.add_argument("--alerts-config", type=Path, default=ALERTS_CONFIG_PATH, help="File with TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID")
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
            emergency_free_gb=args.emergency_free_gb,
            retention_days=args.retention_days,
            deep_interval_sec=args.deep_interval,
            deep_levels=args.deep_levels,
            rubik_interval_sec=args.rubik_interval,
            full_book_interval_sec=args.full_book_interval,
            full_book_levels=args.full_book_levels,
            external_venues=[v.strip().lower() for v in args.external_venues.split(",") if v.strip()],
            alerts_config=args.alerts_config,
            x_depth_interval_sec=args.x_depth_interval,
            x_depth_levels=args.x_depth_levels,
            x_book_interval_sec=args.x_book_interval,
            x_book_bps=args.x_book_bps,
            x_book_min_usd=args.x_book_min_usd,
            spot_venues=[v.strip().lower() for v in args.spot_venues.split(",") if v.strip()],
            positioning_interval_sec=args.positioning_interval,
        )
        logger.info(
            f"Headless collector started | spot={spot_list} | swaps={swap_list} | dir={data_dir} "
            f"| flush={args.flush_interval}s | deep={args.deep_levels}lv/{args.deep_interval}s "
            f"| min_free={args.min_free_gb}GB emergency={args.emergency_free_gb}GB | retention={args.retention_days}d"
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
