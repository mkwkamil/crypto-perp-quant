"""Deterministic tests of the analyzer data layer on a synthetic collector dataset.

Run: ``./.venv/bin/python -m unittest discover -s tests -v``
"""

import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from analyzer import Market, MarketDataLoader, TimeRange

T0 = 1_794_000_000_000
MIN = 60_000


def _write(root: Path, stream: str, rows: list, seq: int = 0) -> None:
    frame = pl.DataFrame(rows)
    flush = int(frame["ts"].max()) + 1_000
    date = datetime.fromtimestamp(flush / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    folder = root / f"stream={stream}" / f"date={date}"
    folder.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(folder / f"okx_{stream}_{flush}_{seq}.parquet")


def _okx_trade(trade_id, px, sz, side, ts, inst="BTC-USDT-SWAP"):
    return {"instId": inst, "tradeId": str(trade_id), "px": px, "sz": sz, "side": side, "ts": ts, "local_ts": ts + 5}


def _x_trade(exchange, trade_id, px, qty, side, ts, symbol="BTCUSDT"):
    return {"exchange": exchange, "symbol": symbol, "trade_id": str(trade_id), "px": px, "qty": qty, "side": side, "count": 1, "ts": ts, "local_ts": ts + 5}


class SyntheticDataset(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="analyzer_test_"))
        self.data = self.tmp / "data"
        _write(self.data, "trades", [
            {**_okx_trade(1, 100.0, 10.0, "buy", T0), "count": 1},
            {**_okx_trade(2, 101.0, 5.0, "sell", T0 + 30_000), "count": 1},
        ], 0)
        _write(self.data, "trades", [
            _okx_trade(3, 102.0, 1.0, "buy", T0 + 70_000),
            _okx_trade(4, 50.0, 3.0, "buy", T0 + 75_000, inst="BTC-USDC"),
        ], 1)
        _write(self.data, "x_trades", [
            _x_trade("binance", 11, 100.0, 2.0, "buy", T0 + 10_000),
            _x_trade("bybit", "u-1", 100.0, 1.0, "sell", T0 + 20_000),
            _x_trade("bybit", "u-2", 100.0, 9.0, "buy", T0 + 21_000, symbol="ETHUSDT"),
        ])
        _write(self.data, "liquidations", [
            {"instId": "BTC-USDT-SWAP", "side": "sell", "bkPx": 100.0, "sz": 2.0, "ts": T0 + 40_000, "local_ts": T0 + 41_000},
        ])
        _write(self.data, "x_liquidations", [
            {"exchange": "binance", "symbol": "BTCUSDT", "side": "buy", "raw_side": "BUY", "px": 99.0, "avg_px": 100.0, "qty": 1.0, "status": "FILLED", "ts": T0 + 50_000, "local_ts": T0 + 50_100},
        ])
        _write(self.data, "open_interest", [
            {"instId": "BTC-USDT-SWAP", "oiCcy": 1000.0, "oiUsd": 100_000.0, "ts": T0 + 5_000, "local_ts": T0 + 5_100},
        ])
        _write(self.data, "x_open_interest", [
            {"exchange": "binance", "symbol": "BTCUSDT", "oi": 10.0, "oi_usd": 1_000.0, "ts": T0 + 65_000, "local_ts": T0 + 65_100},
        ])
        _write(self.data, "mark_price", [{"instId": "BTC-USDT-SWAP", "markPx": 101.0, "ts": T0 + 1_000, "local_ts": T0 + 1_100}])
        _write(self.data, "index_price", [{"instId": "BTC-USDT", "idxPx": 100.0, "ts": T0 + 1_000, "local_ts": T0 + 1_100}])
        _write(self.data, "funding", [{"instId": "BTC-USDT-SWAP", "fundingRate": 0.0001, "ts": T0 + 2_000, "local_ts": T0 + 2_100}])
        _write(self.data, "x_ticker", [
            {"exchange": "bybit", "symbol": "BTCUSDT", "mark_px": 100.5, "index_px": 100.0, "funding_rate": 0.0003, "next_funding_ts": T0, "ts": T0 + 3_000, "local_ts": T0 + 3_100},
        ])
        _write(self.data, "news", [
            {"ts": T0 + 61_000, "local_ts": T0 + 62_000, "source": "A", "title": "BTC ETF approved", "pub_date": "", "sentiment": "BULLISH", "impact": "HIGH", "related_symbols": "BTC", "link": "x"},
            {"ts": T0 + 61_000, "local_ts": T0 + 90_000, "source": "B", "title": "dup", "pub_date": "", "sentiment": "BULLISH", "impact": "HIGH", "related_symbols": "BTC", "link": "x"},
            {"ts": T0 + 5_000, "local_ts": T0 + 6_000, "source": "C", "title": "Market wide", "pub_date": "", "sentiment": "NEUTRAL", "impact": "MEDIUM", "related_symbols": "CRYPTO", "link": "y"},
            {"ts": T0 + 7_000, "local_ts": T0 + 8_000, "source": "D", "title": "ETH only", "pub_date": "", "sentiment": "BEARISH", "impact": "HIGH", "related_symbols": "ETH", "link": "z"},
        ])
        self.loader = MarketDataLoader(data_dir=self.data, cache_dir=self.tmp / "cache")
        self.tr = TimeRange(T0, T0 + 2 * MIN)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_market_resolution(self):
        self.assertEqual(Market.resolve("btc").legs, {"okx": "BTC-USDT-SWAP", "binance": "BTCUSDT", "bybit": "BTCUSDT"})
        self.assertEqual(Market.resolve("PEPE").symbol("bybit"), "1000PEPEUSDT")
        self.assertEqual(Market.resolve("BTC-USDC").venues, ("okx",))
        self.assertEqual(Market.resolve("BTC").restrict(("binance",)).primary, "binance")

    def test_trade_bars_ohlcv_delta_and_global_cvd(self):
        bars = self.loader.trade_bars("BTC", "1m", self.tr)
        self.assertEqual(bars.height, 2)
        first, second = bars.row(0, named=True), bars.row(1, named=True)
        self.assertEqual((first["open"], first["high"], first["low"], first["close"]), (100.0, 101.0, 100.0, 101.0))
        self.assertAlmostEqual(first["buy_usd_okx"], 10.0)
        self.assertAlmostEqual(first["sell_usd_okx"], 5.05)
        self.assertAlmostEqual(first["delta_usd_okx"], 4.95)
        self.assertAlmostEqual(first["delta_usd_binance"], 200.0)
        self.assertAlmostEqual(first["delta_usd_bybit"], -100.0)
        self.assertAlmostEqual(first["delta_usd"], 104.95)
        self.assertAlmostEqual(first["volume"], 0.1 + 0.05 + 2.0 + 1.0)
        self.assertEqual(first["leader"], "binance")
        self.assertEqual(first["trades"], 4)
        self.assertAlmostEqual(second["cvd_usd"], 104.95 + 1.02)
        self.assertAlmostEqual(second["cvd_usd_binance"], 200.0)
        self.assertEqual(second["trades_binance"], 0)
        self.assertEqual(bars["time"].dtype, pl.Datetime("ms", "UTC"))

    def test_cache_matches_raw_and_invalidates(self):
        cached = self.loader.trade_bars("BTC", "1m", self.tr)
        raw = MarketDataLoader(data_dir=self.data, use_cache=False).trade_bars("BTC", "1m", self.tr)
        self.assertTrue(cached.equals(raw))
        _write(self.data, "trades", [_okx_trade(5, 103.0, 100.0, "sell", T0 + 80_000)], 2)
        updated = self.loader.trade_bars("BTC", "1m", self.tr)
        self.assertAlmostEqual(updated["sell_usd_okx"][1], 103.0)
        self.assertEqual(updated["close"][1], 103.0)

    def test_spot_market_uses_spot_only(self):
        bars = self.loader.trade_bars("BTC-USDC", "1m", self.tr)
        self.assertEqual([c for c in bars.columns if c.startswith("delta_usd_")], ["delta_usd_okx"])
        self.assertAlmostEqual(bars["volume_usd"][1], 150.0)

    def test_liquidation_bars_sides_and_usd(self):
        liq = self.loader.liquidation_bars("BTC", "1m", self.tr).row(0, named=True)
        self.assertAlmostEqual(liq["liq_long_usd_okx"], 2.0)
        self.assertAlmostEqual(liq["liq_short_usd_binance"], 100.0)
        self.assertAlmostEqual(liq["liq_net_usd"], 98.0)
        self.assertEqual(liq["liq_count"], 2)

    def test_oi_forward_fill_without_fake_jump(self):
        oi = self.loader.oi_bars("BTC", "1m", self.tr)
        self.assertEqual(oi["oi_usd_okx"].to_list(), [100_000.0, 100_000.0])
        self.assertEqual(oi["oi_usd"].to_list(), [100_000.0, 101_000.0])
        self.assertEqual(oi["oi_delta_usd"][1], 0.0)
        self.assertEqual(oi["oi_venues"].to_list(), [1, 2])

    def test_ticker_premium_and_funding(self):
        tick = self.loader.ticker_bars("BTC", "1m", self.tr)
        self.assertAlmostEqual(tick["premium_bps_okx"][1], 100.0)
        self.assertAlmostEqual(tick["premium_bps_bybit"][0], 50.0)
        self.assertAlmostEqual(tick["funding_rate"][0], 0.0002)

    def test_news_dedup_scope_and_bars(self):
        news = self.loader.news(self.tr, asset="BTC")
        self.assertEqual(news["title"].to_list(), ["Market wide", "BTC ETF approved"])
        self.assertEqual(news["scope"].to_list(), ["market", "direct"])
        counts = self.loader.news_bars("BTC", "1m", self.tr)
        self.assertEqual(counts["news_count"].to_list(), [1, 1])
        self.assertEqual(counts["news_high"].to_list(), [0, 1])

    def test_unified_frame_and_empty_range(self):
        frame = self.loader.bars("BTC", "1m", self.tr)
        self.assertEqual(frame.height, 2)
        for col in ("cvd_usd", "liq_usd", "oi_usd", "funding_rate", "news_count"):
            self.assertIn(col, frame.columns)
        empty = self.loader.bars("BTC", "1m", TimeRange(T0 - 10 * MIN, T0 - 8 * MIN))
        self.assertEqual(empty.height, 2)
        self.assertEqual(empty["volume_usd"].sum(), 0.0)
        self.assertEqual(empty["open"].null_count(), 2)

    def test_quality_flags_coverage_and_closed(self):
        _write(self.data, "x_ticker", [
            {"exchange": "binance", "symbol": "BTCUSDT", "mark_px": 100.0, "index_px": 100.0, "funding_rate": 0.0001, "next_funding_ts": T0, "ts": T0 + s * 1_000, "local_ts": T0 + s * 1_000 + 50}
            for s in range(85)
        ], 1)
        _write(self.data, "mark_price", [
            {"instId": "BTC-USDT-SWAP", "markPx": 100.0, "ts": T0 + s * 1_000, "local_ts": T0 + s * 1_000 + 50} for s in range(80)
        ], 1)
        _write(self.data, "x_trades", [_x_trade("binance", 13, 100.0, 1.0, "buy", T0 + 90_000)], 1)
        bars = self.loader.trade_bars("BTC", "1m", self.tr)
        self.assertEqual(self.loader.complete_until_ms("BTC"), T0 + 76_000)
        self.assertEqual(bars["closed"].to_list(), [True, False])
        self.assertEqual(bars["coverage_okx"].to_list(), [1.0, 1.0])
        self.assertEqual(bars["coverage_binance"].to_list(), [1.0, 1.0])
        self.assertAlmostEqual(bars["coverage_bybit"][0], 2 / 60)
        self.assertEqual(bars["data_ok_okx"].to_list(), [True, True])
        self.assertEqual(bars["data_ok_bybit"].to_list(), [False, False])
        self.assertEqual(bars["data_ok"].to_list(), [False, False])
        without_bybit = self.loader.trade_bars("BTC", "1m", self.tr, venues=["okx", "binance"])
        self.assertEqual(without_bybit["data_ok"].to_list(), [True, True])
        seconds = self.loader.trade_bars("BTC", "1s", TimeRange(T0, T0 + 60_000))
        self.assertTrue(seconds["data_ok_binance"].all())

    def test_price_falls_back_to_other_venue(self):
        _write(self.data, "x_trades", [_x_trade("binance", 12, 104.0, 1.0, "buy", T0 + 125_000)], 1)
        bars = self.loader.trade_bars("BTC", "1m", TimeRange(T0, T0 + 3 * MIN))
        self.assertEqual(bars["price_venue"].to_list(), ["okx", "okx", "binance"])
        self.assertEqual((bars["open"][2], bars["close"][2]), (104.0, 104.0))
        self.assertIsNone(bars["close_okx"][2])
        empty = self.loader.trade_bars("BTC", "1m", TimeRange(T0 - 2 * MIN, T0))
        self.assertEqual(empty["price_venue"].null_count(), 2)

    def test_whales_aggregate_fills_of_one_print(self):
        _write(self.data, "x_trades", [_x_trade("bybit", f"w-{i}", 100.0, 400.0, "buy", T0 + 25_000) for i in range(3)], 1)
        bars = self.loader.trade_bars("BTC", "1m", self.tr)
        self.assertAlmostEqual(bars["whale_buy_usd"][0], 120_000.0)
        self.assertEqual(bars["whale_sell_usd"][0], 0.0)
        self.assertEqual(bars["trades_bybit"][0], 4)

    def test_funding_weighted_by_open_interest(self):
        frame = self.loader.bars("BTC", "1m", self.tr)
        self.assertAlmostEqual(frame["funding_rate"][0], 0.0002)
        self.assertAlmostEqual(frame["funding_rate_oiw"][0], 0.0001)

    def test_resolve_range(self):
        tr = self.loader.resolve_range("all", interval="1m")
        self.assertLessEqual(tr.start_ms, T0)
        self.assertEqual(tr.start_ms % MIN, 0)
        last = self.loader.resolve_range("1m")
        self.assertEqual(last.duration_ms, MIN)
        with self.assertRaises(ValueError):
            self.loader.bars("BTC", "1500ms", self.tr)


if __name__ == "__main__":
    unittest.main()
