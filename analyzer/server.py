"""High-performance local HTTP server serving unified market data and quant features."""

import gzip
import http.server
import json
import logging
import math
import mimetypes
import os
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import polars as pl

from .api_cache import ApiCache, CacheKey
from .catalog import NoDataError, TimeRange
from .config import DATA_DIR, VENUES, Market, duration_ms
from .features import WALL_STATUSES, DivergenceConfig, FeatureEngine, NewsConfig, WallConfig, wall_bands
from .loader import BAR_SECTIONS, MarketDataLoader

logger = logging.getLogger("analyzer.server")

DEFAULT_PORT = 8080
DEFAULT_HOST = "127.0.0.1"
ALLOWED_ORIGIN = "http://127.0.0.1:8080"
UI_DIR = (Path(__file__).resolve().parent / "ui").resolve()

MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


def _clean_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    try:
        f = float(val)
        return None if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def frame_to_columns(frame: pl.DataFrame) -> Dict[str, list]:
    """Converts a Polars DataFrame to a columnar dict with epoch seconds and JSON-compliant nulls."""
    if frame.is_empty():
        return {col: [] for col in frame.columns}
    exprs = []
    for col, dtype in frame.schema.items():
        if dtype.is_temporal():
            exprs.append(pl.col(col).dt.epoch("s").alias(col))
        elif dtype.is_float():
            exprs.append(
                pl.when(pl.col(col).is_nan() | pl.col(col).is_infinite())
                .then(None)
                .otherwise(pl.col(col))
                .alias(col)
            )
        else:
            exprs.append(pl.col(col))
    cleaned = frame.select(exprs) if exprs else frame
    return {col: cleaned[col].to_list() for col in cleaned.columns}


def _nice_step(raw: float) -> float:
    if raw <= 0:
        return 1.0
    exp = math.floor(math.log10(raw))
    base = 10**exp
    mult = raw / base
    for m in (1, 2, 5, 10):
        if mult <= m:
            return m * base
    return 10 * base


class AnalyzerApiHandler(http.server.BaseHTTPRequestHandler):
    """HTTP request handler routing /api/* endpoints and serving static UI assets."""

    server_version = "AnalyzerServer/3.0"

    def log_message(self, format: str, *args: Any) -> None:
        """Suppresses default stderr logging in favor of single-line structured logger output."""
        pass

    @property
    def loader(self) -> MarketDataLoader:
        return self.server.loader

    @property
    def cache(self) -> ApiCache:
        return self.server.api_cache

    @property
    def feature_engine(self) -> FeatureEngine:
        return self.server.feature_engine

    def _send_response(
        self,
        status_code: int,
        content_type: str,
        body: bytes,
        extra_headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.send_response(status_code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", ALLOWED_ORIGIN)
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _send_error_json(self, status_code: int, message: str) -> None:
        payload = {"error": message, "status": status_code}
        body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        self._send_response(status_code, "application/json; charset=utf-8", body)

    def _log_request_event(
        self, status_code: int, duration_ms: float, cache_status: str, size: int
    ) -> None:
        logger.info(
            f"{self.command} {self.path} -> {status_code} "
            f"({duration_ms:.1f}ms, {size} bytes, cache={cache_status})"
        )

    def do_GET(self) -> None:
        started = time.perf_counter()
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)

        if path.startswith("/api/"):
            endpoint = path[5:].strip("/")
            self._handle_api(endpoint, query, started)
        elif path == "/" or path.startswith("/ui"):
            self._handle_static(path, started)
        else:
            self._send_error_json(404, f"Not found: {path}")
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(404, elapsed, "MISS", 0)

    def _handle_static(self, path: str, started: float) -> None:
        if path == "/":
            index_path = UI_DIR / "index.html"
            if UI_DIR.is_dir() and index_path.is_file():
                with open(index_path, "rb") as f:
                    body = f.read()
                self._send_response(200, "text/html; charset=utf-8", body)
                elapsed = (time.perf_counter() - started) * 1000.0
                self._log_request_event(200, elapsed, "STATIC", len(body))
                return
            html = (
                "<!DOCTYPE html><html><head><meta charset='utf-8'>"
                "<title>OKX Quant Analyzer API</title></head>"
                "<body style='font-family:sans-serif;padding:2rem;background:#111;color:#eee'>"
                "<h1>OKX Quant Analyzer API</h1>"
                "<p>API server is operational. Stage 4 TradingView Lightweight Charts dashboard is not yet deployed.</p>"
                "<h3>Endpoints:</h3><ul>"
                "<li><a style='color:#68d' href='/api/health'>/api/health</a></li>"
                "<li><a style='color:#68d' href='/api/instruments'>/api/instruments</a></li>"
                "<li><a style='color:#68d' href='/api/bars?inst=BTC&interval=5m&range=12h'>/api/bars</a></li>"
                "<li><a style='color:#68d' href='/api/liquidations?inst=BTC&interval=5m&range=12h'>/api/liquidations</a></li>"
                "<li><a style='color:#68d' href='/api/walls?inst=BTC&range=12h'>/api/walls</a></li>"
                "<li><a style='color:#68d' href='/api/news?inst=BTC&range=12h'>/api/news</a></li>"
                "<li><a style='color:#68d' href='/api/divergences?inst=BTC&interval=5m&range=12h'>/api/divergences</a></li>"
                "<li><a style='color:#68d' href='/api/heatmap?inst=BTC&range=12h'>/api/heatmap</a></li>"
                "<li><a style='color:#68d' href='/api/coverage'>/api/coverage</a></li>"
                "</ul></body></html>"
            )
            body = html.encode("utf-8")
            self._send_response(200, "text/html; charset=utf-8", body)
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(200, elapsed, "STATIC", len(body))
            return

        rel_part = path[3:].lstrip("/") if path.startswith("/ui") else path.lstrip("/")
        if not rel_part:
            rel_part = "index.html"

        unquoted = urllib.parse.unquote(rel_part)
        try:
            target_file = (UI_DIR / unquoted).resolve()
            target_file.relative_to(UI_DIR)
        except (ValueError, RuntimeError):
            self._send_error_json(403, "Access forbidden")
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(403, elapsed, "FORBIDDEN", 0)
            return

        if not target_file.is_file():
            self._send_error_json(404, f"File not found: {rel_part}")
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(404, elapsed, "MISS", 0)
            return

        mime_type = MIME_TYPES.get(target_file.suffix.lower(), "text/plain; charset=utf-8" if target_file.name == "VERSION" else (mimetypes.guess_type(target_file.name)[0] or "application/octet-stream"))
        with open(target_file, "rb") as f:
            body = f.read()

        accept_enc = self.headers.get("Accept-Encoding", "")
        headers = {}
        if "gzip" in accept_enc and len(body) > 1024:
            body = gzip.compress(body, compresslevel=6)
            headers["Content-Encoding"] = "gzip"

        self._send_response(200, mime_type, body, headers)
        elapsed = (time.perf_counter() - started) * 1000.0
        self._log_request_event(200, elapsed, "STATIC", len(body))

    def _handle_api(self, endpoint: str, query: Dict[str, List[str]], started: float) -> None:
        routes = {
            "health": self._endpoint_health,
            "instruments": self._endpoint_instruments,
            "bars": self._endpoint_bars,
            "liquidations": self._endpoint_liquidations,
            "walls": self._endpoint_walls,
            "news": self._endpoint_news,
            "divergences": self._endpoint_divergences,
            "heatmap": self._endpoint_heatmap,
            "positioning": self._endpoint_positioning,
            "coverage": self._endpoint_coverage,
        }

        handler = routes.get(endpoint)
        if handler is None:
            self._send_error_json(404, f"Unknown API endpoint: /api/{endpoint}")
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(404, elapsed, "MISS", 0)
            return

        try:
            handler(query, started)
        except NoDataError as exc:
            self._send_error_json(503, str(exc))
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(503, elapsed, "NO_DATA", 0)
        except ValueError as exc:
            self._send_error_json(400, str(exc))
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(400, elapsed, "BAD_REQUEST", 0)
        except Exception as exc:
            logger.error(f"Internal error processing /api/{endpoint}: {exc}", exc_info=True)
            self._send_error_json(500, f"Internal server error: {type(exc).__name__}")
            elapsed = (time.perf_counter() - started) * 1000.0
            self._log_request_event(500, elapsed, "ERROR", 0)

    def _respond_cached_or_compute(
        self,
        endpoint: str,
        query: Dict[str, List[str]],
        tr: Optional[TimeRange],
        inst: Optional[str],
        interval: Optional[str],
        started: float,
        compute_fn: Any,
    ) -> None:
        try:
            data_version = self.loader.latest_ms()
        except NoDataError:
            data_version = 0

        params = {k: tuple(v) for k, v in query.items() if k not in ("range", "end")}
        if inst is not None:
            params["inst"] = (Market.resolve(inst).okx_inst,)
        if interval is not None:
            params["interval"] = (interval,)
        norm_params = tuple(sorted(params.items()))
        start_ms = tr.start_ms if tr else 0
        end_ms = tr.end_ms if tr else 0
        cache_key = CacheKey(endpoint, norm_params, start_ms, end_ms, data_version)
        ttl = None

        def _execute_and_serialize() -> Tuple[bytes, bytes, Dict[str, Any]]:
            comp_start = time.perf_counter()
            data_dict = compute_fn()
            comp_ms = (time.perf_counter() - comp_start) * 1000.0

            meta = {
                "inst": inst,
                "interval": interval,
                "range_start_ms": start_ms,
                "range_end_ms": end_ms,
                "latest_data_ms": data_version,
                "compute_ms": round(comp_ms, 2),
                "cached": False,
            }
            data_dict["meta"] = meta
            body_fresh = json.dumps(data_dict, separators=(",", ":"), allow_nan=False).encode("utf-8")

            meta["cached"] = True
            body_cached = json.dumps(data_dict, separators=(",", ":"), allow_nan=False).encode("utf-8")
            body_gzip = gzip.compress(body_cached, compresslevel=6)
            return body_cached, body_gzip, meta

        body, body_gzip, was_cached, comp_time_ms = self.cache.get_or_compute(cache_key, ttl, _execute_and_serialize)

        if not was_cached and body:
            try:
                first_dict = json.loads(body.decode("utf-8"))
                first_dict["meta"]["cached"] = False
                first_dict["meta"]["compute_ms"] = round(comp_time_ms, 2)
                body = json.dumps(first_dict, separators=(",", ":"), allow_nan=False).encode("utf-8")
                body_gzip = gzip.compress(body, compresslevel=6)
            except Exception:
                pass

        accept_enc = self.headers.get("Accept-Encoding", "")
        headers = {}
        response_body = body
        if "gzip" in accept_enc and len(body) > 1024:
            response_body = body_gzip
            headers["Content-Encoding"] = "gzip"

        self._send_response(200, "application/json; charset=utf-8", response_body, headers)
        elapsed = (time.perf_counter() - started) * 1000.0
        cache_label = "HIT" if was_cached else "MISS"
        self._log_request_event(200, elapsed, cache_label, len(response_body))

    def _known_instrument_names(self) -> Set[str]:
        config_path = self.loader.data_dir / "instruments.json"
        spot: List[str] = []
        swaps: List[str] = []
        if config_path.is_file():
            try:
                with open(config_path, "r", encoding="utf-8") as handle:
                    cfg = json.load(handle)
                spot = list(cfg.get("spot") or [])
                swaps = list(cfg.get("swaps") or [])
            except Exception:
                spot, swaps = [], []
        if not spot and not swaps:
            spot = ["BTC-USDC", "ETH-USDC", "SOL-USDC"]
            swaps = ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"]
        names = {name.upper() for name in spot + swaps}
        for swap in swaps:
            names.add(swap.split("-")[0].upper())
        return names

    def _require_inst(self, inst: str) -> str:
        text = (inst or "").strip()
        if not text:
            raise ValueError("Missing inst parameter")
        if text.upper() not in self._known_instrument_names():
            raise ValueError(f"Unknown instrument '{inst}'")
        return text

    def _parse_wall_statuses(self, statuses_str: Optional[str]) -> Optional[List[str]]:
        if not statuses_str:
            return None
        allowed = [part.strip().upper() for part in statuses_str.split(",") if part.strip()]
        if not allowed:
            raise ValueError(f"Unknown wall status. Allowed: {', '.join(WALL_STATUSES)}")
        unknown = [part for part in allowed if part not in WALL_STATUSES]
        if unknown:
            raise ValueError(f"Unknown wall status(es): {unknown}. Allowed: {', '.join(WALL_STATUSES)}")
        return allowed

    def _endpoint_health(self, query: Dict[str, List[str]], started: float) -> None:
        try:
            latest_ms = self.loader.latest_ms()
            earliest_ms = self.loader.earliest_ms()
        except NoDataError:
            latest_ms = None
            earliest_ms = None

        stats = self.cache.stats()
        payload = {
            "status": "ok",
            "latest_data_ms": latest_ms,
            "earliest_data_ms": earliest_ms,
            "cache": stats,
            "meta": {
                "inst": None,
                "interval": None,
                "range_start_ms": earliest_ms or 0,
                "range_end_ms": latest_ms or 0,
                "latest_data_ms": latest_ms or 0,
                "compute_ms": 0.0,
                "cached": False,
            },
        }
        body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        accept_enc = self.headers.get("Accept-Encoding", "") if self.headers else ""
        if "gzip" in accept_enc:
            self._send_response(200, "application/json; charset=utf-8", gzip.compress(body), {"Content-Encoding": "gzip"})
        else:
            self._send_response(200, "application/json; charset=utf-8", body)
        elapsed = (time.perf_counter() - started) * 1000.0
        self._log_request_event(200, elapsed, "HEALTH", len(body))

    def _endpoint_instruments(self, query: Dict[str, List[str]], started: float) -> None:
        config_path = self.loader.data_dir / "instruments.json"
        spot: List[str] = []
        swaps: List[str] = []
        if config_path.is_file():
            try:
                with open(config_path, "r", encoding="utf-8") as f:
                    cfg = json.load(f)
                spot = cfg.get("spot", [])
                swaps = cfg.get("swaps", [])
            except Exception as exc:
                logger.warning(f"Failed to read instruments.json: {exc}")

        if not spot and not swaps:
            spot = ["BTC-USDC", "ETH-USDC", "SOL-USDC"]
            swaps = ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"]

        all_names = list(dict.fromkeys(swaps + spot))
        instrument_details = []
        for name in all_names:
            try:
                m = Market.resolve(name)
                instrument_details.append({
                    "name": name,
                    "base": m.base,
                    "kind": m.kind,
                    "venues": list(m.venues),
                })
            except Exception:
                instrument_details.append({
                    "name": name,
                    "base": name.split("-")[0],
                    "kind": "swap" if name.endswith("-SWAP") else "spot",
                    "venues": ["okx"],
                })

        try:
            latest_ms = self.loader.latest_ms()
            earliest_ms = self.loader.earliest_ms()
        except NoDataError:
            latest_ms = 0
            earliest_ms = 0

        intervals = ["1m", "5m", "15m", "1h", "4h"]
        ranges = ["3h", "6h", "12h", "24h", "all"]

        venues_map = {item["name"]: item["venues"] for item in instrument_details}
        for item in instrument_details:
            if item["kind"] == "swap" and item["base"] not in venues_map:
                venues_map[item["base"]] = item["venues"]

        payload = {
            "spot": spot,
            "swaps": swaps,
            "instruments": instrument_details,
            "venues": venues_map,
            "intervals": intervals,
            "ranges": ranges,
            "earliest_data_ms": earliest_ms,
            "latest_data_ms": latest_ms,
            "meta": {
                "inst": None,
                "interval": None,
                "range_start_ms": earliest_ms,
                "range_end_ms": latest_ms,
                "latest_data_ms": latest_ms,
                "compute_ms": 0.0,
                "cached": False,
            },
        }
        body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        accept_enc = self.headers.get("Accept-Encoding", "") if self.headers else ""
        if "gzip" in accept_enc:
            self._send_response(200, "application/json; charset=utf-8", gzip.compress(body), {"Content-Encoding": "gzip"})
        else:
            self._send_response(200, "application/json; charset=utf-8", body)
        elapsed = (time.perf_counter() - started) * 1000.0
        self._log_request_event(200, elapsed, "STATIC", len(body))

    def _endpoint_bars(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        interval = query.get("interval", ["5m"])[0]
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]
        fields_arg = query.get("fields", [None])[0]

        try:
            duration_ms(interval)
        except ValueError as exc:
            raise ValueError(f"Invalid interval parameter '{interval}': {exc}")

        tr = self.loader.resolve_range(range_val, end_val, interval)

        def _compute() -> Dict[str, Any]:
            m = self.loader.market(inst)
            df = self.loader.bars(m, interval, tr)
            all_cols = set(df.columns)

            if fields_arg:
                req_fields = [f.strip() for f in fields_arg.split(",") if f.strip()]
                unknown = [f for f in req_fields if f not in all_cols]
                if unknown:
                    raise ValueError(f"Unknown field(s) in fields parameter: {unknown}. Available: {sorted(all_cols)}")
                cols_to_use = req_fields
            else:
                default_cols = [
                    "time", "open", "high", "low", "close", "volume_usd", "delta_usd", "cvd_usd",
                ]
                for v in m.venues:
                    default_cols.append(f"cvd_usd_{v}")
                default_cols.extend(["leader", "closed", "data_ok", "oi_usd"])
                default_cols.extend([
                    "spot_delta_usd_binance",
                    "spot_cvd_usd_binance",
                    "spot_delta_usd_coinbase",
                    "spot_cvd_usd_coinbase",
                    "spot_cvd_usd",
                    "coinbase_premium_bps",
                ])
                if "funding_rate_oiw" in df.columns:
                    default_cols.append("funding_rate_oiw")
                if "news_count" in df.columns:
                    default_cols.append("news_count")
                cols_to_use = [c for c in default_cols if c in all_cols]

            selected_df = df.select(cols_to_use)
            return frame_to_columns(selected_df)

        self._respond_cached_or_compute("bars", query, tr, inst, interval, started, _compute)

    def _endpoint_liquidations(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        interval = query.get("interval", ["5m"])[0]
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]

        try:
            duration_ms(interval)
        except ValueError as exc:
            raise ValueError(f"Invalid interval parameter '{interval}': {exc}")

        tr = self.loader.resolve_range(range_val, end_val, interval)

        def _compute() -> Dict[str, Any]:
            m = self.loader.market(inst)
            df = self.loader.liquidation_bars(m, interval, tr)
            wanted = ["time", "liq_long_usd", "liq_short_usd", "liq_net_usd"]
            for v in m.venues:
                wanted.append(f"liq_long_usd_{v}")
                wanted.append(f"liq_short_usd_{v}")
            cols = [c for c in wanted if c in df.columns]
            return frame_to_columns(df.select(cols))

        self._respond_cached_or_compute("liquidations", query, tr, inst, interval, started, _compute)

    def _endpoint_walls(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]
        min_usd_str = query.get("min_usd", ["1500000"])[0]
        statuses_str = query.get("statuses", [None])[0]
        limit_str = query.get("limit", ["500"])[0]
        min_life_str = query.get("min_life_s", ["0"])[0]
        venue = query.get("venue", ["okx"])[0].lower()
        allowed_statuses = self._parse_wall_statuses(statuses_str)

        if venue not in ("okx", "binance", "bybit"):
            raise ValueError(f"Invalid venue '{venue}': must be 'okx', 'binance', or 'bybit'")

        try:
            min_usd = float(min_usd_str)
            if min_usd <= 0:
                raise ValueError()
        except ValueError:
            raise ValueError(f"Invalid min_usd '{min_usd_str}': must be a positive number")

        try:
            limit = int(limit_str)
            if limit <= 0:
                raise ValueError()
        except ValueError:
            raise ValueError(f"Invalid limit '{limit_str}': must be a positive integer")

        try:
            min_life_s = float(min_life_str)
            if min_life_s < 0:
                raise ValueError()
        except ValueError:
            raise ValueError(f"Invalid min_life_s '{min_life_str}': must be a non-negative number")

        tr = self.loader.resolve_range(range_val, end_val)

        def _compute() -> Dict[str, Any]:
            walls = self.feature_engine.walls(inst, tr, WallConfig(min_usd=min_usd), venue=venue)
            if walls.is_empty():
                empty_cols = [
                    "wall_id", "track_id", "side", "role", "status", "px",
                    "start_ms", "end_ms", "start_time", "end_time",
                    "peak_usd", "fill_ratio", "min_distance_bps", "executed_usd",
                ]
                return {c: [] for c in empty_cols}

            if allowed_statuses:
                walls = walls.filter(pl.col("status").is_in(allowed_statuses))
            else:
                walls = walls.filter(pl.col("status") != "CANCELLED")

            if min_life_s > 0:
                walls = walls.filter(pl.col("duration_s").fill_null(0) >= min_life_s)

            walls = (
                walls.sort("peak_usd", descending=True)
                .head(limit)
                .with_columns(
                    pl.col("start_ts").alias("start_ms"),
                    pl.coalesce("end_ts", "last_seen_ts").alias("end_ms"),
                    (pl.col("start_ts") // 1000).alias("start_time"),
                    (pl.coalesce("end_ts", "last_seen_ts") // 1000).alias("end_time"),
                )
            )

            columns_needed = [
                "wall_id", "track_id", "side", "role", "status", "px",
                "start_ms", "end_ms", "start_time", "end_time",
                "peak_usd", "fill_ratio", "min_distance_bps", "executed_usd",
            ]
            cols = [c for c in columns_needed if c in walls.columns]
            return frame_to_columns(walls.select(cols))

        self._respond_cached_or_compute("walls", query, tr, inst, None, started, _compute)

    def _endpoint_news(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]
        asset = query.get("asset", [Market.resolve(inst).base])[0]
        events_flag = query.get("events", ["0"])[0] in ("1", "true", "yes")

        tr = self.loader.resolve_range(range_val, end_val)

        def _compute() -> Dict[str, Any]:
            if events_flag:
                ev_df = self.feature_engine.news_events(inst, tr, interval="5m", config=NewsConfig())
                if ev_df.is_empty():
                    empty_cols = ["time", "ts_ms", "source", "title", "sentiment", "impact", "scope", "backfilled", "link"]
                    return {c: [] for c in empty_cols}
                ev_df = ev_df.with_columns(
                    (pl.col("ts") // 1000).alias("time"),
                    pl.col("ts").alias("ts_ms"),
                )
                return frame_to_columns(ev_df)
            else:
                news_df = self.loader.news(tr, asset=asset, include_backfill=True)
                if news_df.is_empty():
                    empty_cols = ["time", "ts_ms", "source", "title", "sentiment", "impact", "scope", "backfilled", "link"]
                    return {c: [] for c in empty_cols}
                news_df = news_df.with_columns(
                    (pl.col("ts") // 1000).alias("time"),
                    pl.col("ts").alias("ts_ms"),
                )
                keep_cols = ["time", "ts_ms", "source", "title", "sentiment", "impact", "scope", "backfilled", "link"]
                cols = [c for c in keep_cols if c in news_df.columns]
                return frame_to_columns(news_df.select(cols))

        self._respond_cached_or_compute("news", query, tr, inst, None, started, _compute)

    def _endpoint_divergences(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        interval = query.get("interval", ["5m"])[0]
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]

        try:
            duration_ms(interval)
        except ValueError as exc:
            raise ValueError(f"Invalid interval parameter '{interval}': {exc}")

        tr = self.loader.resolve_range(range_val, end_val, interval)

        def _compute() -> Dict[str, Any]:
            divs = self.feature_engine.cvd_divergences(inst, interval, tr, DivergenceConfig())
            return frame_to_columns(divs)

        self._respond_cached_or_compute("divergences", query, tr, inst, interval, started, _compute)

    def _endpoint_heatmap(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]
        source = query.get("source", ["book_full"])[0]
        min_usd_str = query.get("min_usd", ["250000"])[0]
        venue = query.get("venue", ["okx"])[0].lower()

        if venue not in ("okx", "binance", "bybit"):
            raise ValueError(f"Invalid venue '{venue}': must be 'okx', 'binance', or 'bybit'")

        if source not in ("depth", "book_full"):
            raise ValueError(f"Invalid source '{source}': must be 'depth' or 'book_full'")

        try:
            min_usd = float(min_usd_str)
            if min_usd < 250000.0:
                raise ValueError()
        except ValueError:
            raise ValueError(f"Invalid min_usd '{min_usd_str}': must be >= 250,000 USD")

        tr = self.loader.resolve_range(range_val, end_val)

        def _compute() -> Dict[str, Any]:
            levels = self.loader.book_levels(inst, tr, source=source, min_usd=min_usd, venue=venue)
            if levels.is_empty():
                return {
                    "axes": {
                        "time_start": tr.start_ms // 1000,
                        "time_step": 1,
                        "time_count": 0,
                        "price_min": 0.0,
                        "price_step": 1.0,
                        "price_count": 0,
                    },
                    "bids": {"t_idx": [], "p_idx": [], "usd": []},
                    "asks": {"t_idx": [], "p_idx": [], "usd": []},
                }

            min_px = float(levels["px"].min())
            max_px = float(levels["px"].max())
            raw_p_step = max((max_px - min_px) / 200.0, 1e-6)
            price_step = _nice_step(raw_p_step)

            t_step_ms = max(-(-tr.duration_ms // 300_000) * 1000, 1000)

            binned = (
                levels.with_columns(
                    ((pl.col("ts") - tr.start_ms) // t_step_ms).cast(pl.Int32).alias("t_idx"),
                    ((pl.col("px") - min_px) // price_step).cast(pl.Int32).alias("p_idx"),
                )
                .group_by(["t_idx", "p_idx", "side"])
                .agg(pl.col("usd").mean().alias("usd"))
                .sort(["t_idx", "p_idx"])
            )

            time_count = int(math.ceil(tr.duration_ms / t_step_ms))
            price_count = int(math.ceil((max_px - min_px) / price_step)) + 1

            bids_df = binned.filter(pl.col("side") == "bid")
            asks_df = binned.filter(pl.col("side") == "ask")

            return {
                "axes": {
                    "time_start": tr.start_ms // 1000,
                    "time_step": t_step_ms // 1000,
                    "time_count": time_count,
                    "price_min": min_px,
                    "price_step": price_step,
                    "price_count": price_count,
                },
                "bids": {
                    "t_idx": bids_df["t_idx"].to_list(),
                    "p_idx": bids_df["p_idx"].to_list(),
                    "usd": bids_df["usd"].to_list(),
                },
                "asks": {
                    "t_idx": asks_df["t_idx"].to_list(),
                    "p_idx": asks_df["p_idx"].to_list(),
                    "usd": asks_df["usd"].to_list(),
                },
            }

        self._respond_cached_or_compute("heatmap", query, tr, inst, None, started, _compute)

    def _endpoint_positioning(self, query: Dict[str, List[str]], started: float) -> None:
        inst = self._require_inst(query.get("inst", ["BTC"])[0])
        interval = query.get("interval", ["5m"])[0]
        range_val = query.get("range", ["12h"])[0]
        end_val = query.get("end", [None])[0]

        try:
            duration_ms(interval)
        except ValueError as exc:
            raise ValueError(f"Invalid interval parameter '{interval}': {exc}")

        tr = self.loader.resolve_range(range_val, end_val, interval)

        def _compute() -> Dict[str, Any]:
            pos = self.loader.positioning_bars(inst, interval, tr)
            return frame_to_columns(pos)

        self._respond_cached_or_compute("positioning", query, tr, inst, interval, started, _compute)

    def _endpoint_coverage(self, query: Dict[str, List[str]], started: float) -> None:
        try:
            latest_ms = self.loader.latest_ms()
        except NoDataError:
            latest_ms = 0

        def _compute() -> Dict[str, Any]:
            cov = self.loader.coverage()
            if cov.is_empty():
                return {"stream": []}
            cov_iso = cov.with_columns(
                pl.col("first").dt.to_string("%Y-%m-%dT%H:%M:%SZ"),
                pl.col("last").dt.to_string("%Y-%m-%dT%H:%M:%SZ"),
            )
            return frame_to_columns(cov_iso)

        self._respond_cached_or_compute("coverage", query, None, None, None, started, _compute)


class AnalyzerServer(http.server.ThreadingHTTPServer):
    """Multi-threaded HTTP server embedding a shared MarketDataLoader and ApiCache."""

    def __init__(
        self,
        server_address: Tuple[str, int],
        loader: Optional[MarketDataLoader] = None,
        api_cache: Optional[ApiCache] = None,
        bind_and_activate: bool = True,
    ):
        super().__init__(server_address, AnalyzerApiHandler, bind_and_activate=bind_and_activate)
        self.loader = loader or MarketDataLoader()
        self.api_cache = api_cache or ApiCache()
        self.feature_engine = FeatureEngine(self.loader)

    def warm_cache_in_background(self) -> threading.Thread:
        """Starts a background thread computing the most frequent queries for instant response."""
        thread = threading.Thread(target=self._run_warmup, daemon=True, name="AnalyzerWarmup")
        thread.start()
        return thread

    def _run_warmup(self) -> None:
        """Requests the default dashboard views through the server itself, so they land in the API cache."""
        host, port = self.server_address[:2]
        warm_targets = ["BTC", "ETH", "SOL"]
        logger.info(f"Background warmup started for {warm_targets}...")
        for inst in warm_targets:
            for path in (
                f"/api/bars?inst={inst}&interval=5m&range=12h",
                f"/api/liquidations?inst={inst}&interval=5m&range=12h",
                f"/api/walls?inst={inst}&range=12h",
                f"/api/news?inst={inst}&range=12h",
                f"/api/heatmap?inst={inst}&range=12h",
            ):
                try:
                    with urllib.request.urlopen(f"http://{host}:{port}{path}", timeout=300) as resp:
                        resp.read()
                except Exception as exc:
                    logger.debug(f"Warmup notice for {path}: {exc}")
            logger.info(f"Warmup ready: {inst} (12h 5m)")
        logger.info("Background warmup completed.")


def run_server(
    port: int = DEFAULT_PORT,
    host: str = DEFAULT_HOST,
    loader: Optional[MarketDataLoader] = None,
    warm: bool = True,
    open_browser: bool = False,
) -> None:
    """Launches the Analyzer API server on the specified port."""
    server = AnalyzerServer((host, port), loader=loader)
    actual_port = server.server_address[1]
    url = f"http://{host}:{actual_port}"
    logger.info(f"Starting Analyzer API server on {url}")

    if warm:
        server.warm_cache_in_background()

    if open_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Server interrupted by user. Shutting down...")
    finally:
        server.shutdown()
        server.server_close()
