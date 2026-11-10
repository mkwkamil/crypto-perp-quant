"""Collector extensions: Binance/Bybit local books, spot trade parsing, positioning polls, news summaries
and Parquet round trips of the new streams. Run: ``.venv/bin/python -m unittest discover -s tests``."""

import asyncio
import json
import shutil
import sys
import tempfile
import time
import unittest
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "collector"))

from collector_service import _clean_summary
from src.books import BinanceDiffBook, BybitBook, ExternalBookFeeds, LocalBook, sample_book
from src.spot import SpotFeeds, binance_spot_trade, coinbase_trade, iso_to_ms
from src.storage import POLARS_SCHEMAS, ParquetStorageEngine
from src.venues import POSITIONING_PERIOD_MS, PositioningPoller

from analyzer.config import STREAMS


def depth_event(first, last, prev, bids=(), asks=(), ts=1_000):
    return {"e": "depthUpdate", "s": "BTCUSDT", "U": first, "u": last, "pu": prev, "E": ts, "b": [list(b) for b in bids], "a": [list(a) for a in asks]}


SNAPSHOT = {
    "lastUpdateId": 100,
    "E": 900,
    "bids": [["100.0", "1"], ["99.0", "2"], ["98.0", "3"]],
    "asks": [["101.0", "1"], ["102.0", "2"], ["103.0", "3"]],
}


class BinanceDiffBookTest(unittest.TestCase):
    def test_sync_sequence_and_deletions(self):
        book = BinanceDiffBook("BTCUSDT")
        self.assertEqual(book.on_event(depth_event(90, 95, 89, bids=[("100.0", "9")])), "buffered")
        self.assertEqual(book.on_event(depth_event(96, 103, 95, bids=[("100.0", "5")], asks=[("150.0", "4")])), "buffered")
        self.assertEqual(book.on_snapshot(SNAPSHOT), "ok")
        self.assertTrue(book.synced)
        self.assertEqual(book.book.bids[100.0][1], "5")
        self.assertIn(150.0, book.book.asks)
        self.assertEqual((book.exact_bid, book.exact_ask), (98.0, 103.0))
        epoch = book.epoch
        self.assertGreater(epoch, 0)

        self.assertEqual(book.on_event(depth_event(104, 106, 103, bids=[("99.0", "0")], asks=[("150.0", "0")])), "ok")
        self.assertNotIn(99.0, book.book.bids)
        self.assertNotIn(150.0, book.book.asks)
        self.assertEqual(book.book.update_id, 106)

        self.assertEqual(book.on_event(depth_event(110, 112, 109)), "resync")
        book.reset()
        self.assertFalse(book.synced)
        self.assertEqual(len(book.book.bids), 0)
        book.on_event(depth_event(200, 210, 199))
        self.assertEqual(book.on_snapshot({**SNAPSHOT, "lastUpdateId": 205}), "ok")
        self.assertGreater(book.epoch, epoch)

    def test_snapshot_older_than_stream_requires_resync(self):
        book = BinanceDiffBook("BTCUSDT")
        book.on_event(depth_event(120, 125, 119))
        self.assertEqual(book.on_snapshot(SNAPSHOT), "resync")

    def test_snapshot_ahead_of_buffer_waits_for_live_events(self):
        book = BinanceDiffBook("BTCUSDT")
        book.on_event(depth_event(80, 90, 79))
        self.assertEqual(book.on_snapshot(SNAPSHOT), "ok")
        self.assertFalse(book.synced)
        self.assertEqual(book.on_event(depth_event(95, 99, 94)), "skipped")
        self.assertEqual(book.on_event(depth_event(99, 104, 99, asks=[("101.0", "7")])), "ok")
        self.assertTrue(book.synced)
        self.assertEqual(book.book.asks[101.0][1], "7")

    def test_empty_snapshot_is_rejected(self):
        self.assertEqual(BinanceDiffBook("BTCUSDT").on_snapshot({"lastUpdateId": 1, "bids": [], "asks": []}), "resync")


class BybitBookTest(unittest.TestCase):
    def test_snapshot_delta_and_trim(self):
        book = BybitBook("BTCUSDT", depth=2)
        book.on_message({"type": "delta", "ts": 1, "data": {"b": [["99", "1"]], "a": [], "u": 5}})
        self.assertFalse(book.synced)
        book.on_message({"type": "snapshot", "ts": 10, "cts": 9, "data": {"b": [["100", "1"], ["99", "2"]], "a": [["101", "1"], ["102", "2"]], "u": 7}})
        first_epoch = book.epoch
        self.assertTrue(book.synced)
        self.assertEqual(book.book.ts, 9)
        book.on_message({"type": "delta", "ts": 11, "data": {"b": [["99", "0"], ["98", "4"]], "a": [["101", "3"]], "u": 8}})
        self.assertNotIn(99.0, book.book.bids)
        self.assertEqual(book.book.asks[101.0][1], "3")
        self.assertEqual(book.book.update_id, 8)
        book.on_message({"type": "delta", "ts": 12, "data": {"b": [["97", "1"], ["96", "1"]], "a": [], "u": 9}})
        self.assertEqual(sorted(book.book.bids), [98.0, 100.0])
        book.on_message({"type": "delta", "ts": 13, "data": {"b": [], "a": [], "u": 1}})
        self.assertGreater(book.epoch, first_epoch)
        self.assertEqual(len(book.book.bids), 0)


class SampleBookTest(unittest.TestCase):
    def setUp(self):
        self.book = LocalBook()
        self.book.replace(
            [["100", "1"], ["99.5", "1000"], ["99", "0.1"], ["95", "5000"]],
            [["100.5", "2"], ["101", "0.1"], ["101.5", "500"], ["120", "9"]],
        )
        self.book.ts = 5
        self.book.update_id = 42

    def test_top_levels(self):
        row = sample_book("binance", "BTCUSDT", self.book, 7, 1000, levels=2, exact=(95.0, 120.0))
        self.assertEqual(row["bids"], [["100", "1"], ["99.5", "1000"]])
        self.assertEqual((row["view_bid_px"], row["view_ask_px"]), (99.5, 101.0))
        self.assertEqual((row["exact_bid_px"], row["exact_ask_px"]), (95.0, 120.0))
        self.assertEqual((row["book_epoch"], row["update_id"], row["ts"], row["local_ts"]), (7, 42, 5, 1000))

    def test_wall_filter_keeps_best_quotes(self):
        row = sample_book("bybit", "BTCUSDT", self.book, 1, 1000, max_bps=200, min_usd=25_000, cap=3)
        self.assertEqual(row["bids"], [["100", "1"], ["99.5", "1000"]])
        self.assertEqual(row["asks"], [["100.5", "2"], ["101.5", "500"]])
        mid = 100.25
        self.assertAlmostEqual(row["view_bid_px"], max(99.0, mid * 0.98))
        self.assertEqual(row["view_ask_px"], 101.5)
        self.assertEqual(row["exact_bid_px"], row["view_bid_px"])

    def test_crossed_or_empty_book_is_skipped(self):
        crossed = LocalBook()
        crossed.replace([["101", "1"]], [["100", "1"]])
        self.assertIsNone(sample_book("binance", "X", crossed, 1, 1))
        self.assertIsNone(sample_book("binance", "X", LocalBook(), 1, 1))

    def test_prune_far_levels(self):
        self.book.prune(500)
        self.assertNotIn(120.0, self.book.asks)
        self.assertNotIn(95.0, self.book.bids)
        self.assertIn(99.0, self.book.bids)


class ExternalBookFeedsTest(unittest.TestCase):
    def test_samples_only_synced_books(self):
        rows = []
        feeds = ExternalBookFeeds(lambda s, r: rows.append((s, r)), lambda: ["BTC-USDT-SWAP", "BTC-USDC"], asyncio.Event(), ["binance", "bybit", "kraken"])
        self.assertEqual(feeds.symbols(), ["BTCUSDT"])
        self.assertEqual(sorted(feeds.state), ["binance_book", "bybit_book"])
        feeds.binance = {"BTCUSDT": BinanceDiffBook("BTCUSDT")}
        feeds.bybit = {"BTCUSDT": BybitBook("BTCUSDT")}
        feeds.binance["BTCUSDT"].on_event(depth_event(99, 101, 98))
        feeds.binance["BTCUSDT"].on_snapshot(SNAPSHOT)
        self.assertEqual([s for s, _ in feeds._samples(False, 1)], ["x_depth"])
        feeds.bybit["BTCUSDT"].on_message({"type": "snapshot", "ts": 3, "data": {"b": [["100", "500"]], "a": [["101", "500"]], "u": 1}})
        samples = feeds._samples(True, 2)
        self.assertEqual([(s, r["exchange"]) for s, r in samples], [("x_book", "binance"), ("x_book", "bybit")])
        self.assertEqual(feeds.snapshot()["binance_book"]["synced_books"], ["BTCUSDT"])

    def test_disabled_sampling_has_no_feeds(self):
        feeds = ExternalBookFeeds(lambda s, r: None, lambda: ["BTC-USDT-SWAP"], asyncio.Event(), ["binance"], depth_interval_sec=0, book_interval_sec=0)
        self.assertEqual(feeds.tasks(), [])
        self.assertEqual(feeds.snapshot(), {})


class SpotParsingTest(unittest.TestCase):
    def test_binance_spot_taker_side(self):
        row = binance_spot_trade({"e": "aggTrade", "s": "BTCUSDT", "a": 7, "p": "100.5", "q": "0.2", "f": 10, "l": 12, "T": 1700, "m": True}, 1800)
        self.assertEqual((row["side"], row["count"], row["trade_id"], row["ts"]), ("sell", 3, "7", 1700))

    def test_coinbase_maker_side_is_inverted(self):
        msg = {"type": "match", "trade_id": 5, "product_id": "BTC-USD", "price": "100", "size": "0.5", "side": "sell", "time": "2026-11-10T12:00:00.123456789Z"}
        row = coinbase_trade(msg, 9)
        self.assertEqual(row["side"], "buy")
        self.assertEqual(row["ts"], 1_794_312_000_123)
        self.assertEqual(coinbase_trade({**msg, "side": "buy"}, 9)["side"], "sell")

    def test_iso_variants(self):
        self.assertEqual(iso_to_ms("2026-11-10T12:00:00Z"), 1_794_312_000_000)
        self.assertEqual(iso_to_ms("2026-11-10T12:00:00.5+00:00"), 1_794_312_000_500)
        self.assertEqual(iso_to_ms("garbage"), 0)

    def test_spot_symbols_from_instruments(self):
        rows = []
        feeds = SpotFeeds(lambda s, r: rows.append((s, r)), lambda: ["BTC-USDC", "BTC-USDT-SWAP", "PEPE-USDT-SWAP"], asyncio.Event(), ["binance", "coinbase", "x"])
        self.assertEqual(feeds.bases(), ["BTC", "PEPE"])
        self.assertEqual(sorted(feeds.state), ["binance_spot", "coinbase"])
        feeds._on_coinbase({"type": "last_match", "side": "buy"}, 1)
        feeds._on_coinbase({"type": "match", "trade_id": 1, "product_id": "BTC-USD", "price": "1", "size": "1", "side": "buy", "time": ""}, 1)
        feeds._on_coinbase({"type": "error", "message": "Failed to subscribe", "reason": "PEPE-USD is not a valid product"}, 1)
        self.assertEqual([s for s, _ in rows], ["x_spot_trades"])
        self.assertIn("PEPE-USD", feeds.state["coinbase"].errors[-1])


class PositioningTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_completed_periods_dedup_and_state(self):
        now = int(time.time() * 1000)
        done = (now // POSITIONING_PERIOD_MS - 2) * POSITIONING_PERIOD_MS
        current = (now // POSITIONING_PERIOD_MS) * POSITIONING_PERIOD_MS
        calls = []

        def fetch(url):
            calls.append(url)
            if "bybit" in url:
                return {"retCode": 0, "result": {"list": [{"buyRatio": "0.6", "sellRatio": "0.4", "timestamp": str(done)}]}}
            if "openInterestHist" in url:
                raise OSError("boom")
            return [
                {"longShortRatio": "1.5", "longAccount": "0.6", "shortAccount": "0.4", "buySellRatio": "1.1", "buyVol": "10", "sellVol": "9", "timestamp": done},
                {"longShortRatio": "9", "longAccount": "0.9", "shortAccount": "0.1", "buySellRatio": "9", "buyVol": "9", "sellVol": "1", "timestamp": current},
            ]

        state = self.tmp / "pos.json"
        poller = PositioningPoller(["binance", "bybit"], state, pause_sec=0, fetch=fetch)
        rows = poller.poll(["BTCUSDT"])
        self.assertEqual(len(calls), 6)
        self.assertEqual(poller.errors, 1)
        self.assertTrue(all(r["ts"] == done for r in rows))
        self.assertEqual(len(rows), 3 * 3 + 3 + 2)
        ratio = [r for r in rows if r["metric"] == "global_long_short_account_ratio" and r["field"] == "longShortRatio"]
        self.assertEqual(ratio[0]["value"], 1.5)
        self.assertIn("period=5min", [c for c in calls if "bybit" in c][0])

        self.assertEqual(poller.poll(["BTCUSDT"]), [])
        again = PositioningPoller(["binance", "bybit"], state, pause_sec=0, fetch=fetch)
        self.assertEqual(again.poll(["BTCUSDT"]), [])
        self.assertTrue(json.loads(state.read_text()))

    def test_bybit_error_payload(self):
        poller = PositioningPoller(["bybit"], None, pause_sec=0, fetch=lambda url: {"retCode": 10001, "retMsg": "bad"})
        self.assertEqual(poller.poll(["BTCUSDT"]), [])
        self.assertEqual(poller.errors, 1)


class NewsSummaryTest(unittest.TestCase):
    def test_html_cleanup(self):
        raw = "<p>Bitcoin &amp; ETH <b>rally</b></p>\n\n &lt;img src='x'&gt; after   CPI&nbsp;print"
        self.assertEqual(_clean_summary(raw), "Bitcoin & ETH rally after CPI print")
        self.assertEqual(_clean_summary(""), "")
        long = _clean_summary("word " * 1000, limit=50)
        self.assertLessEqual(len(long), 51)
        self.assertTrue(long.endswith("…"))


class StorageRoundTripTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_new_streams_write_and_read(self):
        book = LocalBook()
        book.replace([["100", "1"]], [["101", "2"]])
        rows = {
            "x_depth": [sample_book("binance", "BTCUSDT", book, 3, 10), {"exchange": "bybit", "symbol": "BTCUSDT"}],
            "x_book": [sample_book("bybit", "BTCUSDT", book, 4, 11, max_bps=100)],
            "x_spot_trades": [coinbase_trade({"trade_id": 1, "product_id": "BTC-USD", "price": "1", "size": "2", "side": "buy", "time": ""}, 5)],
            "x_positioning": [{"exchange": "binance", "symbol": "BTCUSDT", "metric": "m", "period": "5m", "ts": 1, "field": "f", "value": float("nan"), "local_ts": 2}],
            "news": [{"ts": 1, "local_ts": 2, "source": "s", "title": "t", "summary": "plain text"}],
        }
        for stream, records in rows.items():
            path = self.tmp / f"{stream}.parquet"
            ParquetStorageEngine._write_sync(stream, records, path)
            frame = pl.read_parquet(path)
            self.assertEqual(frame.schema, POLARS_SCHEMAS[stream], stream)
            self.assertEqual(frame.height, len(records))
            self.assertIn(stream, STREAMS)
        depth = pl.read_parquet(self.tmp / "x_depth.parquet")
        self.assertEqual(depth["bids"].to_list(), [[["100", "1"]], []])
        self.assertEqual(pl.read_parquet(self.tmp / "news.parquet")["summary"].item(), "plain text")


if __name__ == "__main__":
    unittest.main()
