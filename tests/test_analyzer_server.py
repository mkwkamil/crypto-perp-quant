"""Deterministic tests of Stage 3 API server on synthetic data.

Run: ``./.venv/bin/python -m unittest tests.test_analyzer_server -v``
"""

import gzip
import io
import json
import shutil
import tempfile
import threading
import time
import unittest
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from analyzer import MarketDataLoader
from analyzer.api_cache import ApiCache, CacheKey
from analyzer.server import AnalyzerApiHandler, AnalyzerServer

T0 = 1_794_000_000_000
SEC = 1_000
MIN = 60_000


def _write_parquet(root: Path, stream: str, rows: list, seq: int = 0) -> None:
    frame = pl.DataFrame(rows)
    flush = int(frame["ts"].max()) + 1_000
    date = datetime.fromtimestamp(flush / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    folder = root / f"stream={stream}" / f"date={date}"
    folder.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(folder / f"okx_{stream}_{flush}_{seq}.parquet")


def _trade(trade_id: int, px: float, sz: float, side: str, ts: int, inst: str = "BTC-USDT-SWAP") -> dict:
    return {
        "instId": inst,
        "tradeId": str(trade_id),
        "px": px,
        "sz": sz,
        "side": side,
        "ts": ts,
        "local_ts": ts + 5,
        "count": 1,
    }


def _x_trade(exchange: str, symbol: str, trade_id: int, px: float, qty: float, side: str, ts: int) -> dict:
    return {
        "exchange": exchange,
        "symbol": symbol,
        "trade_id": str(trade_id),
        "px": px,
        "qty": qty,
        "side": side,
        "count": 1,
        "ts": ts,
        "local_ts": ts + 5,
    }


def _level(px: float, sz: float) -> list:
    return [str(px), str(sz), "0", "1"]


def _book(ts: int, bids: list, asks: list, inst: str = "BTC-USDT-SWAP") -> dict:
    return {
        "instId": inst,
        "ts": ts,
        "local_ts": ts + 5,
        "bids": bids,
        "asks": asks,
    }


class FakeSocket:
    def __init__(self, raw: bytes):
        self.rfile = io.BytesIO(raw)
        self.output = io.BytesIO()

    def makefile(self, mode, *args, **kwargs):
        if "r" in mode:
            return self.rfile
        return self.output

    def sendall(self, data):
        self.output.write(data)


class AnalyzerServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = Path(tempfile.mkdtemp(prefix="analyzer_server_test_"))
        cls.data_dir = cls.tmp / "data"
        cls.cache_dir = cls.tmp / "cache"

        instruments_json = cls.data_dir / "instruments.json"
        cls.data_dir.mkdir(parents=True, exist_ok=True)
        instruments_json.write_text(json.dumps({
            "spot": ["BTC-USDC"],
            "swaps": ["BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"],
        }))

        trades = [
            _trade(1, 100.0, 10.0, "buy", T0),
            _trade(2, 101.0, 5.0, "sell", T0 + 20 * SEC),
            _trade(3, 102.0, 8.0, "buy", T0 + 40 * SEC),
            _trade(4, 103.0, 15.0, "buy", T0 + 70 * SEC),
            _trade(5, 102.5, 4.0, "sell", T0 + 110 * SEC),
            _trade(6, 104.0, 12.0, "buy", T0 + 150 * SEC),
            _trade(7, 50.0, 2.0, "buy", T0 + 30 * SEC, inst="BTC-USDC"),
        ]
        _write_parquet(cls.data_dir, "trades", trades, 0)

        x_trades = [
            _x_trade("binance", "BTCUSDT", 101, 100.2, 5.0, "buy", T0 + 10 * SEC),
            _x_trade("bybit", "BTCUSDT", 201, 100.1, 4.0, "sell", T0 + 15 * SEC),
            _x_trade("binance", "BTCUSDT", 102, 102.8, 6.0, "buy", T0 + 80 * SEC),
        ]
        _write_parquet(cls.data_dir, "x_trades", x_trades, 0)

        liquidations = [
            {"instId": "BTC-USDT-SWAP", "side": "sell", "bkPx": 100.0, "sz": 2.0, "ts": T0 + 25 * SEC, "local_ts": T0 + 26 * SEC},
            {"instId": "BTC-USDT-SWAP", "side": "buy", "bkPx": 103.0, "sz": 1.5, "ts": T0 + 85 * SEC, "local_ts": T0 + 86 * SEC},
        ]
        _write_parquet(cls.data_dir, "liquidations", liquidations, 0)

        x_liquidations = [
            {"exchange": "binance", "symbol": "BTCUSDT", "side": "buy", "raw_side": "BUY", "px": 100.0, "avg_px": 100.0, "qty": 1.0, "status": "FILLED", "ts": T0 + 30 * SEC, "local_ts": T0 + 31 * SEC},
        ]
        _write_parquet(cls.data_dir, "x_liquidations", x_liquidations, 0)

        open_interest = [
            {"instId": "BTC-USDT-SWAP", "oiCcy": 1000.0, "oiUsd": 100_000.0, "ts": T0 + 5 * SEC, "local_ts": T0 + 6 * SEC},
            {"instId": "BTC-USDT-SWAP", "oiCcy": 1100.0, "oiUsd": 110_000.0, "ts": T0 + 75 * SEC, "local_ts": T0 + 76 * SEC},
        ]
        _write_parquet(cls.data_dir, "open_interest", open_interest, 0)

        x_open_interest = [
            {"exchange": "binance", "symbol": "BTCUSDT", "oi": 100.0, "oi_usd": 10_000.0, "ts": T0 + 5 * SEC, "local_ts": T0 + 6 * SEC},
        ]
        _write_parquet(cls.data_dir, "x_open_interest", x_open_interest, 0)

        _write_parquet(cls.data_dir, "mark_price", [{"instId": "BTC-USDT-SWAP", "markPx": 100.5, "ts": T0 + 2 * SEC, "local_ts": T0 + 3 * SEC}])
        _write_parquet(cls.data_dir, "index_price", [{"instId": "BTC-USDT", "idxPx": 100.0, "ts": T0 + 2 * SEC, "local_ts": T0 + 3 * SEC}])
        _write_parquet(cls.data_dir, "funding", [{"instId": "BTC-USDT-SWAP", "fundingRate": 0.0001, "ts": T0 + 2 * SEC, "local_ts": T0 + 3 * SEC}])

        x_ticker = [
            {"exchange": "bybit", "symbol": "BTCUSDT", "mark_px": 100.2, "index_px": 100.0, "funding_rate": 0.0002, "next_funding_ts": T0, "ts": T0 + 3 * SEC, "local_ts": T0 + 4 * SEC},
        ]
        _write_parquet(cls.data_dir, "x_ticker", x_ticker, 0)

        news = [
            {"ts": T0 + 20 * SEC, "local_ts": T0 + 21 * SEC, "source": "Bloomberg", "title": "SEC Approves Bitcoin ETF", "pub_date": "", "sentiment": "BULLISH", "impact": "HIGH", "related_symbols": "BTC", "link": "https://example.com/1"},
            {"ts": T0 + 80 * SEC, "local_ts": T0 + 81 * SEC, "source": "CoinDesk", "title": "Fed announces rate hike", "pub_date": "", "sentiment": "BEARISH", "impact": "MEDIUM", "related_symbols": "CRYPTO", "link": "https://example.com/2"},
        ]
        _write_parquet(cls.data_dir, "news", news, 0)

        depth_records = []
        for t in range(0, 181, 10):
            bids = [_level(99.0, 10_000), _level(98.0, 25_000), _level(97.0, 30_000)]
            asks = [_level(101.0, 12_000), _level(102.0, 22_000), _level(103.0, 35_000)]
            if t < 100:
                bids.append(_level(96.0, 2_000_000))
            depth_records.append(_book(T0 + t * SEC, bids, asks))
        _write_parquet(cls.data_dir, "depth", depth_records, 0)

        spot_trades = [
            {"exchange": "binance", "symbol": "BTCUSDT", "trade_id": "s1", "px": 100.0, "qty": 5000.0, "side": "buy", "count": 1, "ts": T0 + 10 * SEC, "local_ts": T0 + 11 * SEC},
            {"exchange": "coinbase", "symbol": "BTC-USD", "trade_id": "s2", "px": 101.0, "qty": 2000.0, "side": "sell", "count": 1, "ts": T0 + 20 * SEC, "local_ts": T0 + 21 * SEC},
        ]
        _write_parquet(cls.data_dir, "x_spot_trades", spot_trades, 0)

        positioning = [
            {"exchange": "binance", "symbol": "BTCUSDT", "metric": "global_long_short_account_ratio", "period": "5m", "ts": T0 + 10 * SEC, "field": "longShortRatio", "value": 2.5, "local_ts": T0 + 11 * SEC},
            {"exchange": "binance", "symbol": "BTCUSDT", "metric": "top_trader_position_ratio", "period": "5m", "ts": T0 + 10 * SEC, "field": "longShortRatio", "value": 1.8, "local_ts": T0 + 11 * SEC},
            {"exchange": "bybit", "symbol": "BTCUSDT", "metric": "account_ratio", "period": "5m", "ts": T0 + 10 * SEC, "field": "buyRatio", "value": 0.65, "local_ts": T0 + 11 * SEC},
        ]
        _write_parquet(cls.data_dir, "x_positioning", positioning, 0)

        rubik = [
            {"metric": "long_short_account_ratio", "ccy": "BTC", "instId": "", "period": "5m", "ts": T0 + 10 * SEC, "field": "ratio", "value": 2.2, "local_ts": T0 + 11 * SEC},
        ]
        _write_parquet(cls.data_dir, "rubik", rubik, 0)

        x_depth = [
            {"exchange": "binance", "symbol": "BTCUSDT", "ts": T0 + 10 * SEC, "local_ts": T0 + 11 * SEC, "update_id": 1, "book_epoch": 1, "best_bid": 100.0, "best_ask": 101.0, "bid_levels": 1, "ask_levels": 1, "view_bid_px": 100.0, "view_ask_px": 101.0, "exact_bid_px": 100.0, "exact_ask_px": 101.0, "bids": [["100.0", "3000.0"]], "asks": [["101.0", "3000.0"]]},
            {"exchange": "bybit", "symbol": "BTCUSDT", "ts": T0 + 10 * SEC, "local_ts": T0 + 11 * SEC, "update_id": 1, "book_epoch": 1, "best_bid": 100.0, "best_ask": 101.0, "bid_levels": 1, "ask_levels": 1, "view_bid_px": 100.0, "view_ask_px": 101.0, "exact_bid_px": 100.0, "exact_ask_px": 101.0, "bids": [["100.0", "4000.0"]], "asks": [["101.0", "4000.0"]]},
        ]
        _write_parquet(cls.data_dir, "x_depth", x_depth, 0)

        cls.loader = MarketDataLoader(data_dir=cls.data_dir, cache_dir=cls.cache_dir)
        cls.server = AnalyzerServer(("127.0.0.1", 8080), loader=cls.loader, bind_and_activate=False)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _get(self, path: str, headers: dict = None, server: AnalyzerServer = None) -> tuple[int, dict, bytes]:
        active_server = server or self.server
        lines = [f"GET {path} HTTP/1.1", "Host: 127.0.0.1"]
        for k, v in (headers or {}).items():
            lines.append(f"{k}: {v}")
        lines.append("")
        lines.append("")
        raw_req = "\r\n".join(lines).encode("utf-8")
        sock = FakeSocket(raw_req)
        AnalyzerApiHandler(sock, ("127.0.0.1", 54321), active_server)
        resp_raw = sock.output.getvalue()
        header_part, _, body = resp_raw.partition(b"\r\n\r\n")
        lines = header_part.split(b"\r\n")
        status_line = lines[0].decode("latin-1")
        status = int(status_line.split()[1])
        resp_headers = {}
        for line in lines[1:]:
            k, _, v = line.decode("latin-1").partition(":")
            resp_headers[k.strip().lower()] = v.strip()
        return status, resp_headers, body

    def _get_json(self, path: str, headers: dict = None, server: AnalyzerServer = None) -> tuple[int, dict, dict]:
        status, resp_headers, body = self._get(path, headers, server=server)
        if resp_headers.get("content-encoding") == "gzip":
            body = gzip.decompress(body)
        payload = json.loads(body.decode("utf-8")) if body else {}
        return status, resp_headers, payload

    def test_health(self) -> None:
        status, _, payload = self._get_json("/api/health")
        self.assertEqual(status, 200)
        self.assertEqual(payload["status"], "ok")
        self.assertIn("latest_data_ms", payload)
        self.assertIn("earliest_data_ms", payload)
        self.assertIn("cache", payload)
        self.assertIn("entries", payload["cache"])

    def test_instruments(self) -> None:
        status, _, payload = self._get_json("/api/instruments")
        self.assertEqual(status, 200)
        self.assertIn("spot", payload)
        self.assertIn("swaps", payload)
        self.assertIn("venues", payload)
        self.assertIn("intervals", payload)
        self.assertIn("ranges", payload)
        self.assertIn("BTC", payload["venues"])
        self.assertIn("okx", payload["venues"]["BTC"])

    def test_bars_columnar_and_meta(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=BTC&interval=1m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("meta", payload)
        self.assertEqual(payload["meta"]["inst"], "BTC")
        self.assertEqual(payload["meta"]["interval"], "1m")

        self.assertIn("time", payload)
        self.assertIn("open", payload)
        self.assertIn("high", payload)
        self.assertIn("low", payload)
        self.assertIn("close", payload)
        self.assertIn("volume_usd", payload)
        self.assertIn("delta_usd", payload)
        self.assertIn("cvd_usd", payload)

        lengths = {len(v) for k, v in payload.items() if k != "meta"}
        self.assertEqual(len(lengths), 1)
        times = payload["time"]
        self.assertTrue(all(isinstance(t, int) for t in times))
        self.assertEqual(times, sorted(times))

    def test_bars_fields_filter(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=BTC&interval=1m&range=all&fields=time,open,close")
        self.assertEqual(status, 200)
        self.assertEqual(sorted(payload.keys()), ["close", "meta", "open", "time"])

        status_bad, _, payload_bad = self._get_json("/api/bars?inst=BTC&interval=1m&range=all&fields=time,unknown_col")
        self.assertEqual(status_bad, 400)
        self.assertIn("error", payload_bad)

    def test_liquidations(self) -> None:
        status, _, payload = self._get_json("/api/liquidations?inst=BTC&interval=1m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("time", payload)
        self.assertIn("liq_long_usd", payload)
        self.assertIn("liq_short_usd", payload)
        self.assertIn("liq_net_usd", payload)
        self.assertIn("meta", payload)

    def test_walls(self) -> None:
        status, _, payload = self._get_json("/api/walls?inst=BTC&range=all&min_usd=1000000")
        self.assertEqual(status, 200)
        self.assertIn("wall_id", payload)
        self.assertIn("role", payload)
        self.assertIn("status", payload)
        self.assertIn("side", payload)
        self.assertIn("px", payload)
        self.assertIn("peak_usd", payload)
        self.assertIn("fill_ratio", payload)
        self.assertIn("start_time", payload)
        self.assertIn("start_ms", payload)
        self.assertIn("min_distance_bps", payload)
        self.assertIn("executed_usd", payload)
        self.assertIn("meta", payload)

        status_filtered, _, payload_filtered = self._get_json("/api/walls?inst=BTC&range=all&min_usd=1000000&statuses=ACTIVE,ABSORBED")
        self.assertEqual(status_filtered, 200)
        for st in payload_filtered["status"]:
            self.assertIn(st, ("ACTIVE", "ABSORBED"))

    def test_news(self) -> None:
        status, _, payload = self._get_json("/api/news?inst=BTC&range=all")
        self.assertEqual(status, 200)
        self.assertIn("time", payload)
        self.assertIn("ts_ms", payload)
        self.assertIn("title", payload)
        self.assertIn("sentiment", payload)
        self.assertIn("impact", payload)
        self.assertIn("meta", payload)
        self.assertTrue(len(payload["time"]) >= 1)

        status_ev, _, payload_ev = self._get_json("/api/news?inst=BTC&range=all&events=1")
        self.assertEqual(status_ev, 200)
        self.assertIn("time", payload_ev)
        self.assertIn("meta", payload_ev)

    def test_divergences(self) -> None:
        status, _, payload = self._get_json("/api/divergences?inst=BTC&interval=1m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("kind", payload)
        self.assertIn("time_1", payload)
        self.assertIn("time_2", payload)
        self.assertIn("confirm_time", payload)
        self.assertIn("meta", payload)

    def test_heatmap(self) -> None:
        status, _, payload = self._get_json("/api/heatmap?inst=BTC&range=all&source=depth&min_usd=250000")
        self.assertEqual(status, 200)
        self.assertIn("axes", payload)
        self.assertNotIn("cells", payload)
        self.assertIsInstance(payload["axes"]["time_step"], int)
        self.assertGreaterEqual(payload["axes"]["time_step"], 1)
        self.assertIn("bids", payload)
        self.assertIn("asks", payload)
        self.assertIn("time_start", payload["axes"])
        self.assertIn("price_min", payload["axes"])

    def test_coverage(self) -> None:
        status, _, payload = self._get_json("/api/coverage")
        self.assertEqual(status, 200)
        self.assertIn("stream", payload)
        self.assertIn("days", payload)
        self.assertIn("files", payload)
        self.assertTrue(len(payload["stream"]) >= 1)

    def test_cache_hit_and_invalidation(self) -> None:
        path = "/api/bars?inst=BTC&interval=1m&range=all"
        status1, _, payload1 = self._get_json(path)
        self.assertEqual(status1, 200)

        status2, _, payload2 = self._get_json(path)
        self.assertEqual(status2, 200)
        self.assertTrue(payload2["meta"]["cached"])

        new_trades = [_trade(999, 105.0, 1.0, "buy", T0 + 190 * SEC)]
        _write_parquet(self.data_dir, "trades", new_trades, 1)

        status3, _, payload3 = self._get_json(path)
        self.assertEqual(status3, 200)
        self.assertFalse(payload3["meta"]["cached"])

    def test_failed_request_does_not_block_retries(self) -> None:
        path = "/api/bars?inst=BTC&interval=1m&range=all&fields=time,not_a_column"
        for _ in range(2):
            started = time.perf_counter()
            status, _, payload = self._get_json(path)
            self.assertEqual(status, 400)
            self.assertIn("error", payload)
            self.assertLess(time.perf_counter() - started, 10.0)

    def test_cache_key_is_canonical(self) -> None:
        self._get_json("/api/liquidations?inst=BTC&interval=1m&range=all")
        status, _, payload = self._get_json("/api/liquidations?range=all&interval=1m&inst=BTC-USDT-SWAP")
        self.assertEqual(status, 200)
        self.assertTrue(payload["meta"]["cached"])

    def test_api_cache_releases_inflight_on_error(self) -> None:
        cache = ApiCache()
        key = CacheKey("x", (), 0, 1, 1)

        def boom():
            raise ValueError("bad")

        with self.assertRaises(ValueError):
            cache.get_or_compute(key, None, boom)
        body, _, cached, _ = cache.get_or_compute(key, None, lambda: (b"ok", b"gz", {}))
        self.assertEqual((body, cached), (b"ok", False))

    def test_gzip_compression(self) -> None:
        status, headers, body = self._get("/api/health", headers={"Accept-Encoding": "gzip"})
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("content-encoding"), "gzip")
        decompressed = gzip.decompress(body)
        payload = json.loads(decompressed.decode("utf-8"))
        self.assertEqual(payload["status"], "ok")

    def test_error_handling(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=BTC&interval=999x&range=all")
        self.assertEqual(status, 400)
        self.assertIn("error", payload)

        status_404, _, payload_404 = self._get_json("/api/unknown_endpoint")
        self.assertEqual(status_404, 404)
        self.assertIn("error", payload_404)

        empty_dir = Path(tempfile.mkdtemp(prefix="empty_market_data_"))
        empty_server = None
        try:
            empty_loader = MarketDataLoader(data_dir=empty_dir, use_cache=False)
            empty_server = AnalyzerServer(("127.0.0.1", 8080), loader=empty_loader, bind_and_activate=False)
            status_nodata, _, payload_nodata = self._get_json("/api/bars?inst=BTC&interval=1m&range=12h", server=empty_server)
            self.assertEqual(status_nodata, 503)
            self.assertIn("error", payload_nodata)
        finally:
            if empty_server:
                empty_server.server_close()
            shutil.rmtree(empty_dir, ignore_errors=True)

    def test_ui_path_traversal_protection(self) -> None:
        status, _, _ = self._get("/ui/../../README.md")
        self.assertIn(status, (400, 403, 404))

        status_enc, _, _ = self._get("/ui/%2e%2e/%2e%2e/README.md")
        self.assertIn(status_enc, (400, 403, 404))

    def test_ui_root(self) -> None:
        status, headers, body = self._get("/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers.get("content-type", ""))
        self.assertIn(b"app-container", body)

    def test_ui_static_assets_served_with_correct_mime(self) -> None:
        files = [
            ("/ui/index.html", "text/html"),
            ("/ui/styles.css", "text/css"),
            ("/ui/app.js", "application/javascript"),
            ("/ui/chart.js", "application/javascript"),
            ("/ui/api.js", "application/javascript"),
            ("/ui/news.js", "application/javascript"),
            ("/ui/format.js", "application/javascript"),
            ("/ui/primitives/heatmap.js", "application/javascript"),
            ("/ui/primitives/walls.js", "application/javascript"),
            ("/ui/primitives/divergences.js", "application/javascript"),
            ("/ui/vendor/lightweight-charts.standalone.production.js", "application/javascript"),
            ("/ui/vendor/VERSION", "text/plain"),
        ]

        for path, expected_mime in files:
            st, hdrs, content = self._get(path)
            self.assertEqual(st, 200, f"Failed to serve {path}: got {st}")
            self.assertTrue(len(content) > 0, f"Empty content for {path}")
            content_type = hdrs.get("content-type", "")
            self.assertIn(expected_mime, content_type, f"MIME mismatch for {path}: expected {expected_mime}, got {content_type}")

    def test_unknown_instrument_and_wall_status(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=DOGE&interval=5m&range=all")
        self.assertEqual(status, 400)
        self.assertIn("Unknown instrument", payload["error"])

        status_wall, _, wall_payload = self._get_json("/api/walls?inst=BTC&range=all&statuses=NOT_A_STATUS")
        self.assertEqual(status_wall, 400)
        self.assertIn("Unknown wall status", wall_payload["error"])

        status_life, _, life_payload = self._get_json("/api/walls?inst=BTC&range=all&min_life_s=-5")
        self.assertEqual(status_life, 400)
        self.assertIn("min_life_s", life_payload["error"])

        status_ok, _, ok_payload = self._get_json("/api/walls?inst=BTC&range=all&statuses=ACTIVE,SPOOFED&min_life_s=999999")
        self.assertEqual(status_ok, 200)
        self.assertEqual(ok_payload.get("wall_id", []), [])

    def test_distinct_keys_compute_in_parallel(self) -> None:
        cache = ApiCache()
        gate = threading.Barrier(2)

        def compute(label: bytes):
            def _run():
                gate.wait(timeout=2)
                time.sleep(0.25)
                return label, b"", {}
            return _run

        results = []

        def run(key: CacheKey, label: bytes) -> None:
            body, _, cached, _ = cache.get_or_compute(key, None, compute(label))
            results.append((body, cached))

        started = time.perf_counter()
        first = threading.Thread(target=run, args=(CacheKey("a", (), 0, 1, 1), b"a"))
        second = threading.Thread(target=run, args=(CacheKey("b", (), 0, 1, 1), b"b"))
        first.start()
        second.start()
        first.join(timeout=3)
        second.join(timeout=3)
        elapsed = time.perf_counter() - started
        self.assertLess(elapsed, 0.45)
        self.assertEqual(sorted(item[0] for item in results), [b"a", b"b"])
        self.assertTrue(all(item[1] is False for item in results))

    def test_same_key_inflight_computes_once(self) -> None:
        cache = ApiCache()
        calls = {"n": 0}
        started = threading.Event()

        def compute():
            calls["n"] += 1
            started.set()
            time.sleep(0.2)
            return b"once", b"", {}

        bodies = []

        def run() -> None:
            body, _, _, _ = cache.get_or_compute(CacheKey("same", (), 0, 1, 1), None, compute)
            bodies.append(body)

        first = threading.Thread(target=run)
        first.start()
        self.assertTrue(started.wait(timeout=2))
        second = threading.Thread(target=run)
        second.start()
        first.join(timeout=3)
        second.join(timeout=3)
        self.assertEqual(calls["n"], 1)
        self.assertEqual(bodies, [b"once", b"once"])

    def test_concurrent_http_dedupes_one_miss(self) -> None:
        path = "/api/news?inst=BTC&range=all"
        ready = threading.Barrier(2)
        payloads = []

        def run() -> None:
            ready.wait(timeout=2)
            _, _, data = self._get_json(path)
            payloads.append(data)

        left = threading.Thread(target=run)
        right = threading.Thread(target=run)
        left.start()
        right.start()
        left.join(timeout=5)
        right.join(timeout=5)
        self.assertEqual(len(payloads), 2)
        misses = [item for item in payloads if item["meta"]["cached"] is False]
        self.assertEqual(len(misses), 1)

    def test_bars_spot_cvd_and_coinbase_premium(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=BTC&interval=1m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("spot_delta_usd_binance", payload)
        self.assertIn("spot_cvd_usd_binance", payload)
        self.assertIn("spot_delta_usd_coinbase", payload)
        self.assertIn("spot_cvd_usd_coinbase", payload)
        self.assertIn("spot_cvd_usd", payload)
        self.assertIn("coinbase_premium_bps", payload)
        binance_deltas = [v for v in payload["spot_delta_usd_binance"] if v is not None]
        self.assertTrue(len(binance_deltas) > 0)
        self.assertEqual(binance_deltas[0], 500_000.0)
        coinbase_deltas = [v for v in payload["spot_delta_usd_coinbase"] if v is not None]
        self.assertTrue(len(coinbase_deltas) > 0)
        self.assertEqual(coinbase_deltas[0], -202_000.0)
        premiums = [v for v in payload["coinbase_premium_bps"] if v is not None]
        self.assertTrue(len(premiums) > 0)
        self.assertAlmostEqual(premiums[0], 100.0, places=1)

    def test_bars_no_spot_stream_null_columns(self) -> None:
        status, _, payload = self._get_json("/api/bars?inst=ETH-USDT-SWAP&interval=1m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("spot_cvd_usd", payload)
        self.assertTrue(all(v is None for v in payload["spot_cvd_usd"]))
        self.assertIn("coinbase_premium_bps", payload)
        self.assertTrue(all(v is None for v in payload["coinbase_premium_bps"]))

    def test_positioning_endpoint(self) -> None:
        status, _, payload = self._get_json("/api/positioning?inst=BTC&interval=5m&range=all")
        self.assertEqual(status, 200)
        self.assertIn("time", payload)
        self.assertIn("okx_account_ratio", payload)
        self.assertIn("binance_global_account_ratio", payload)
        self.assertIn("binance_top_trader_position_ratio", payload)
        self.assertIn("bybit_buy_ratio", payload)
        okx_vals = [v for v in payload["okx_account_ratio"] if v is not None]
        self.assertTrue(len(okx_vals) > 0)
        self.assertEqual(okx_vals[-1], 2.2)
        binance_vals = [v for v in payload["binance_global_account_ratio"] if v is not None]
        self.assertTrue(len(binance_vals) > 0)
        self.assertEqual(binance_vals[-1], 2.5)

    def test_positioning_edge_cases(self) -> None:
        status_unk, _, err_payload = self._get_json("/api/positioning?inst=UNKNOWN&interval=5m&range=all")
        self.assertEqual(status_unk, 400)
        self.assertIn("Unknown instrument", err_payload["error"])

        status_spot, _, spot_payload = self._get_json("/api/positioning?inst=BTC-USDC&interval=5m&range=all")
        self.assertEqual(status_spot, 200)
        self.assertIn("okx_account_ratio", spot_payload)

    def test_heatmap_venues(self) -> None:
        status_binance, _, hm_binance = self._get_json("/api/heatmap?inst=BTC&range=all&venue=binance")
        self.assertEqual(status_binance, 200)
        self.assertIn("axes", hm_binance)
        self.assertIn("bids", hm_binance)
        self.assertIn("asks", hm_binance)
        self.assertEqual(len(hm_binance["bids"]["usd"]), 1)

        status_bybit, _, hm_bybit = self._get_json("/api/heatmap?inst=BTC&range=all&venue=bybit")
        self.assertEqual(status_bybit, 200)
        self.assertEqual(len(hm_bybit["bids"]["usd"]), 1)

        status_err, _, err_payload = self._get_json("/api/heatmap?inst=BTC&range=all&venue=kraken")
        self.assertEqual(status_err, 400)
        self.assertIn("Invalid venue", err_payload["error"])


class MultiVenueWallsServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = Path(tempfile.mkdtemp(prefix="analyzer_mv_walls_test_"))
        cls.data_dir = cls.tmp / "data"
        cls.cache_dir = cls.tmp / "cache"
        cls.data_dir.mkdir(parents=True, exist_ok=True)

        (cls.data_dir / "instruments.json").write_text(json.dumps({"BTC-USDT-SWAP": {"ctVal": "0.01"}}))

        trades = [
            _trade(1, 100.0, 1.0, "buy", T0 + 1 * SEC),
            _trade(2, 100.5, 1.0, "buy", T0 + 120 * SEC),
        ]
        _write_parquet(cls.data_dir, "trades", trades, 0)

        x_trades = [
            _x_trade("binance", "BTCUSDT", 1, 99.0, 2.0, "buy", T0 + 5 * SEC),
            _x_trade("binance", "BTCUSDT", 2, 96.0, 10_000.0, "sell", T0 + 25 * SEC),
            _x_trade("binance", "BTCUSDT", 3, 98.5, 2.0, "buy", T0 + 90 * SEC),
            _x_trade("binance", "BTCUSDT", 4, 99.5, 2.0, "buy", T0 + 120 * SEC),
            _x_trade("bybit", "BTCUSDT", 10, 99.5, 2.0, "buy", T0 + 5 * SEC),
            _x_trade("bybit", "BTCUSDT", 11, 100.0, 2.0, "buy", T0 + 90 * SEC),
        ]
        _write_parquet(cls.data_dir, "x_trades", x_trades, 0)

        x_depth_rows = []
        for idx, t_sec in enumerate((10, 20, 30, 40, 60, 80)):
            ts = T0 + t_sec * SEC
            binance_bids = [["99.0", "100.0"], ["96.0", "25000.0"]] if t_sec <= 40 else [["99.0", "100.0"], ["95.0", "100.0"]]
            bybit_bids = [["99.0", "100.0"], ["96.5", "30000.0"]]
            x_depth_rows.append(
                {
                    "exchange": "binance",
                    "symbol": "BTCUSDT",
                    "ts": ts,
                    "local_ts": ts + 5,
                    "update_id": idx + 1,
                    "book_epoch": 1,
                    "best_bid": 99.0,
                    "best_ask": 101.0,
                    "bid_levels": len(binance_bids),
                    "ask_levels": 1,
                    "view_bid_px": float(binance_bids[-1][0]),
                    "view_ask_px": 101.0,
                    "exact_bid_px": float(binance_bids[-1][0]),
                    "exact_ask_px": 101.0,
                    "bids": binance_bids,
                    "asks": [["101.0", "100.0"]],
                }
            )
            x_depth_rows.append(
                {
                    "exchange": "bybit",
                    "symbol": "BTCUSDT",
                    "ts": ts,
                    "local_ts": ts + 5,
                    "update_id": idx + 100,
                    "book_epoch": 1,
                    "best_bid": 99.0,
                    "best_ask": 101.0,
                    "bid_levels": len(bybit_bids),
                    "ask_levels": 1,
                    "view_bid_px": 96.5,
                    "view_ask_px": 101.0,
                    "exact_bid_px": 96.5,
                    "exact_ask_px": 101.0,
                    "bids": bybit_bids,
                    "asks": [["101.0", "100.0"]],
                }
            )
        _write_parquet(cls.data_dir, "x_depth", x_depth_rows, 0)

        cls.loader = MarketDataLoader(data_dir=cls.data_dir, cache_dir=cls.cache_dir)
        cls.server = AnalyzerServer(("127.0.0.1", 8080), loader=cls.loader, bind_and_activate=False)

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _get_json(self, path: str) -> tuple[int, dict, dict]:
        raw_req = f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n".encode("utf-8")
        sock = FakeSocket(raw_req)
        AnalyzerApiHandler(sock, ("127.0.0.1", 54321), self.server)
        header_part, _, body = sock.output.getvalue().partition(b"\r\n\r\n")
        status = int(header_part.split(b"\r\n")[0].decode("latin-1").split()[1])
        return status, {}, json.loads(body.decode("utf-8")) if body else {}

    def test_walls_multi_venue(self) -> None:
        st_bin, _, bin_payload = self._get_json("/api/walls?inst=BTC&range=all&min_usd=1000000&venue=binance")
        self.assertEqual(st_bin, 200)
        self.assertTrue(len(bin_payload["wall_id"]) >= 1)
        self.assertEqual(bin_payload["px"][0], 96.0)
        self.assertEqual(bin_payload["status"][0], "ABSORBED")

        st_byb, _, byb_payload = self._get_json("/api/walls?inst=BTC&range=all&min_usd=1000000&venue=bybit")
        self.assertEqual(st_byb, 200)
        self.assertTrue(len(byb_payload["wall_id"]) >= 1)
        self.assertEqual(byb_payload["px"][0], 96.5)
        self.assertEqual(byb_payload["status"][0], "ACTIVE")

        st_err, _, err_payload = self._get_json("/api/walls?inst=BTC&range=all&venue=kraken")
        self.assertEqual(st_err, 400)
        self.assertIn("Invalid venue", err_payload["error"])


if __name__ == "__main__":
    unittest.main()
